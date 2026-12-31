package extractcache

import (
	"container/list"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/inexcession/tobiten/internal/container"
)

// MBToBytes converts a non-negative MiB limit to bytes with overflow checking.
// A zero limit returns (0, nil), disabling extraction cache admission.
func MBToBytes(mb int) (int64, error) {
	if mb < 0 {
		return 0, fmt.Errorf("%w: negative extract cache budget %d MB", ErrInvalidConfig, mb)
	}
	if int64(mb) > math.MaxInt64/BytesPerMiB {
		return 0, &LimitError{
			Reason:   "budget_overflow",
			Limit:    math.MaxInt64,
			Required: int64(mb),
		}
	}
	return int64(mb) * BytesPerMiB, nil
}

// BudgetUsage reports a snapshot of extraction cache accounting.
type BudgetUsage struct {
	MaxBytes       int64
	CommittedBytes int64
	ReservedBytes  int64
	EntryCount     int
	PinnedCount    int
}

// Budget coordinates extraction cache byte limits, staged reservations,
// committed LRU tracking, reader pinning, and synchronized eviction.
//
// Invariant: committedBytes + reservedBytes <= maxBytes at all times when
// new reservations or commits are admitted. Victim bytes remain counted in
// committedBytes until evictFn succeeds.
type Budget struct {
	maxBytes int64
	evictFn  func(key Key) error

	mu             sync.Mutex
	committedBytes int64
	reservedBytes  int64
	entries        map[Key]*budgetEntry
	evictingKeys   map[Key]bool
	order          *list.List // MRU at Front, LRU at Back
	reservations   map[uint64]*Reservation
	nextResID      uint64
}

type budgetEntry struct {
	key       Key
	diskBytes int64
	pinCount  int
	evicting  bool
	elem      *list.Element
}

// NewBudget creates a Budget capped at maxBytes. Zero disables cache
// admission (every reservation fails with LimitError). evictFn deletes a
// committed generation from disk; it is called without holding Budget.mu.
func NewBudget(maxBytes int64, evictFn func(key Key) error) (*Budget, error) {
	if maxBytes < 0 {
		return nil, fmt.Errorf("%w: negative budget %d bytes", ErrInvalidConfig, maxBytes)
	}
	return &Budget{
		maxBytes:     maxBytes,
		evictFn:      evictFn,
		entries:      make(map[Key]*budgetEntry),
		evictingKeys: make(map[Key]bool),
		order:        list.New(),
		reservations: make(map[uint64]*Reservation),
	}, nil
}

// MaxBytes returns the configured byte cap.
func (b *Budget) MaxBytes() int64 {
	return b.maxBytes
}

// Usage returns a consistent accounting snapshot.
func (b *Budget) Usage() BudgetUsage {
	b.mu.Lock()
	defer b.mu.Unlock()
	pinned := 0
	for _, e := range b.entries {
		if e.pinCount > 0 {
			pinned++
		}
	}
	return BudgetUsage{
		MaxBytes:       b.maxBytes,
		CommittedBytes: b.committedBytes,
		ReservedBytes:  b.reservedBytes,
		EntryCount:     len(b.entries),
		PinnedCount:    pinned,
	}
}

// EvictionOrder returns committed keys ordered from most-recently-used to
// least-recently-used.
func (b *Budget) EvictionOrder() []Key {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]Key, 0, b.order.Len())
	for elem := b.order.Front(); elem != nil; elem = elem.Next() {
		out = append(out, elem.Value.(*budgetEntry).key)
	}
	return out
}

// SeedCommitted registers generations recovered on startup. gens is ordered
// oldest-to-newest (matching Store.Reconcile); SeedCommitted retains the most
// recent entries that fit within maxBytes (keeping them ordered MRU->LRU) and
// returns older overflow entries for cleanup.
func (b *Budget) SeedCommitted(gens []GenerationInfo) []Key {
	b.mu.Lock()
	defer b.mu.Unlock()
	var overflow []Key
	for i := len(gens) - 1; i >= 0; i-- {
		g := gens[i]
		if g.Key.Validate() != nil || g.DiskBytes < 0 {
			overflow = append(overflow, g.Key)
			continue
		}
		if _, exists := b.entries[g.Key]; exists {
			continue
		}
		if b.maxBytes == 0 || g.DiskBytes > b.maxBytes-b.committedBytes-b.reservedBytes {
			overflow = append(overflow, g.Key)
			continue
		}
		entry := &budgetEntry{
			key:       g.Key,
			diskBytes: g.DiskBytes,
		}
		entry.elem = b.order.PushBack(entry)
		b.entries[g.Key] = entry
		b.committedBytes += g.DiskBytes
	}
	return overflow
}

// recordOrphan reserves bytes already present on disk (such as a failed-to-remove
// startup overflow generation) without evicting existing entries or failing on
// an already-exceeded budget. Calling Release decrements reservedBytes once cleanup succeeds.
func (b *Budget) recordOrphan(key Key, diskBytes int64) *Reservation {
	if diskBytes < 0 {
		diskBytes = 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nextResID++
	res := &Reservation{
		budget: b,
		id:     b.nextResID,
		key:    key,
		bytes:  diskBytes,
	}
	b.reservations[res.id] = res
	b.reservedBytes += diskBytes
	return res
}

func (b *Budget) isEvicting(key Key) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.evictingKeys[key]
}

// removeIfUnpinned deletes key from disk and budget accounting only when it is
// not pinned and not already being evicted. If a pin or concurrent eviction blocks
// removal, it returns ErrCapacity. If evictFn returns ErrInvalidRoot, that error
// is preserved and bytes remain accounted.
func (b *Budget) removeIfUnpinned(key Key) error {
	b.mu.Lock()
	if b.evictingKeys[key] {
		b.mu.Unlock()
		return fmt.Errorf("%w: generation %s is currently being evicted", ErrCapacity, key)
	}
	entry, ok := b.entries[key]
	if ok && entry.pinCount > 0 {
		b.mu.Unlock()
		return fmt.Errorf("%w: generation %s is pinned", ErrCapacity, key)
	}
	if ok {
		entry.evicting = true
	}
	b.evictingKeys[key] = true
	evictFn := b.evictFn
	b.mu.Unlock()

	evictErr := b.callEvictSafely(key, evictFn)

	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.evictingKeys, key)
	if cur, stillThere := b.entries[key]; stillThere {
		cur.evicting = false
		if evictErr != nil {
			if errors.Is(evictErr, ErrInvalidRoot) {
				return evictErr
			}
			return fmt.Errorf("%w: remove generation %s: %w", ErrCapacity, key, evictErr)
		}
		b.committedBytes -= cur.diskBytes
		b.order.Remove(cur.elem)
		delete(b.entries, key)
		return nil
	}
	if evictErr != nil {
		if errors.Is(evictErr, ErrInvalidRoot) {
			return evictErr
		}
		return fmt.Errorf("%w: remove generation %s: %w", ErrCapacity, key, evictErr)
	}
	return nil
}

func (b *Budget) callEvictSafely(key Key, evictFn func(Key) error) (evictErr error) {
	if evictFn == nil {
		return nil
	}
	defer func() {
		if rec := recover(); rec != nil {
			evictErr = container.RecoverWorkerPanic("extractcache.budget", rec)
		}
	}()
	return evictFn(key)
}

// TryPin atomically pins a committed generation that is not currently being
// evicted and marks it most-recently-used.
func (b *Budget) TryPin(key Key) (*Pin, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	entry, ok := b.entries[key]
	if !ok || entry.evicting {
		return nil, false
	}
	entry.pinCount++
	b.order.MoveToFront(entry.elem)
	return &Pin{budget: b, key: key}, true
}

// Pin holds a single reference preventing eviction of a committed generation.
// Release is idempotent and must be called exactly once by its owner.
type Pin struct {
	budget   *Budget
	key      Key
	mu       sync.Mutex
	released bool
}

// Dup acquires an independent sibling pin on the same generation while p is
// still held. It panics if called after Release, because callers must hold a
// live pin to prevent eviction races.
func (p *Pin) Dup() *Pin {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.released {
		panic("extractcache: Dup called on released pin")
	}
	b := p.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	entry, ok := b.entries[p.key]
	if !ok {
		panic("extractcache: pinned entry missing from budget")
	}
	entry.pinCount++
	return &Pin{budget: b, key: p.key}
}

// Release releases this pin reference idempotently.
func (p *Pin) Release() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.released {
		p.mu.Unlock()
		return
	}
	p.released = true
	b := p.budget
	key := p.key
	p.mu.Unlock()

	b.mu.Lock()
	defer b.mu.Unlock()
	entry, ok := b.entries[key]
	if !ok {
		return
	}
	if entry.pinCount > 0 {
		entry.pinCount--
	}
}

// Reservation represents byte capacity reserved before writing staged data.
// Call either CommitAndPin (on successful publication) or Release (on any
// abort/error path). Both are idempotent.
type Reservation struct {
	budget   *Budget
	id       uint64
	key      Key
	bytes    int64
	released bool
}

// Bytes returns the bytes currently reserved by r.
func (r *Reservation) Bytes() int64 {
	if r == nil {
		return 0
	}
	r.budget.mu.Lock()
	defer r.budget.mu.Unlock()
	return r.bytes
}

// BeginReservation reserves initialBytes for staging key. It refuses zero
// budgets and oversized requests without evicting existing entries. Under
// pressure, it evicts unpinned LRU committed entries until space is available
// or returns ErrCapacity if pins or active reservations prevent progress.
func (b *Budget) BeginReservation(key Key, initialBytes int64) (*Reservation, error) {
	if err := key.Validate(); err != nil {
		return nil, err
	}
	if initialBytes < 0 {
		return nil, fmt.Errorf("%w: negative reservation %d", ErrInvalidConfig, initialBytes)
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.maxBytes == 0 {
		return nil, &LimitError{Reason: "cache_disabled", Limit: 0, Required: initialBytes}
	}
	if b.evictingKeys[key] {
		return nil, fmt.Errorf("%w: generation %s is currently being evicted", ErrCapacity, key)
	}
	if initialBytes > b.maxBytes {
		return nil, &LimitError{Reason: "oversized_generation", Limit: b.maxBytes, Required: initialBytes}
	}
	if err := b.ensureFreeLocked(initialBytes); err != nil {
		return nil, err
	}
	b.nextResID++
	res := &Reservation{
		budget: b,
		id:     b.nextResID,
		key:    key,
		bytes:  initialBytes,
	}
	b.reservations[res.id] = res
	b.reservedBytes += initialBytes
	return res, nil
}

// Reserve increases r's reserved byte count by additional bytes before writing.
func (r *Reservation) Reserve(additional int64) error {
	if additional == 0 {
		return nil
	}
	if additional < 0 {
		return fmt.Errorf("%w: negative additional reservation %d", ErrInvalidConfig, additional)
	}
	b := r.budget
	b.mu.Lock()
	defer b.mu.Unlock()

	if r.released {
		return errors.New("extractcache: reservation already released")
	}
	if additional > b.maxBytes-r.bytes {
		return &LimitError{
			Reason:   "oversized_generation",
			Limit:    b.maxBytes,
			Required: checkedAddSaturate(r.bytes, additional),
		}
	}
	if err := b.ensureFreeLocked(additional); err != nil {
		return err
	}
	r.bytes += additional
	b.reservedBytes += additional
	return nil
}

// CommitAndPin atomically converts r into committed accounting for diskBytes,
// marks the generation MRU, and returns a live Pin preventing eviction before
// the caller hands off the lease.
func (r *Reservation) CommitAndPin(diskBytes int64) (*Pin, error) {
	if diskBytes < 0 {
		return nil, fmt.Errorf("%w: negative committed size %d", ErrInvalidConfig, diskBytes)
	}
	b := r.budget
	b.mu.Lock()
	defer b.mu.Unlock()

	if r.released {
		return nil, errors.New("extractcache: reservation already released")
	}
	if b.evictingKeys[r.key] {
		return nil, fmt.Errorf("%w: generation %s is currently being evicted", ErrCapacity, r.key)
	}
	if diskBytes > b.maxBytes {
		return nil, &LimitError{Reason: "oversized_generation", Limit: b.maxBytes, Required: diskBytes}
	}

	if existing, ok := b.entries[r.key]; ok {
		if existing.evicting {
			return nil, ErrCapacity
		}
		delta := diskBytes - existing.diskBytes
		if delta > 0 {
			extra := delta - r.bytes
			if extra > 0 {
				if err := b.ensureFreeLocked(extra); err != nil {
					return nil, err
				}
			}
			b.committedBytes += delta
			existing.diskBytes = diskBytes
		}
		b.releaseReservationLocked(r)
		existing.pinCount++
		b.order.MoveToFront(existing.elem)
		return &Pin{budget: b, key: r.key}, nil
	}

	extra := diskBytes - r.bytes
	if extra > 0 {
		if err := b.ensureFreeLocked(extra); err != nil {
			return nil, err
		}
	}
	b.releaseReservationLocked(r)
	entry := &budgetEntry{
		key:       r.key,
		diskBytes: diskBytes,
		pinCount:  1,
	}
	entry.elem = b.order.PushFront(entry)
	b.entries[r.key] = entry
	b.committedBytes += diskBytes
	return &Pin{budget: b, key: r.key}, nil
}

// Release frees all remaining bytes held by r idempotently.
func (r *Reservation) Release() {
	if r == nil {
		return
	}
	b := r.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	b.releaseReservationLocked(r)
}

func (b *Budget) releaseReservationLocked(r *Reservation) {
	if r.released {
		return
	}
	r.released = true
	b.reservedBytes -= r.bytes
	r.bytes = 0
	delete(b.reservations, r.id)
}

// ensureFreeLocked requires b.mu to be held. It may temporarily release b.mu
// while invoking b.evictFn for a selected unpinned victim marked evicting=true.
// If pins or active reservations prevent making room, it returns ErrCapacity.
func (b *Budget) ensureFreeLocked(need int64) error {
	for {
		used := b.committedBytes + b.reservedBytes
		free := b.maxBytes - used
		if free >= need {
			return nil
		}
		victim := b.findEvictableLRULocked()
		if victim == nil {
			return fmt.Errorf("%w: need %d bytes, %d free (committed=%d, reserved=%d, max=%d)",
				ErrCapacity, need, free, b.committedBytes, b.reservedBytes, b.maxBytes)
		}
		victim.evicting = true
		victimKey := victim.key
		b.evictingKeys[victimKey] = true
		evictFn := b.evictFn

		b.mu.Unlock()
		evictErr := b.callEvictSafely(victimKey, evictFn)
		b.mu.Lock()
		delete(b.evictingKeys, victimKey)

		cur, ok := b.entries[victimKey]
		if !ok {
			if evictErr != nil {
				return fmt.Errorf("%w: evict generation %s: %w", ErrCapacity, victimKey, evictErr)
			}
			continue
		}
		cur.evicting = false
		if evictErr != nil {
			// Deletion did not succeed: keep bytes accounted and stop failing on the same victim.
			return fmt.Errorf("%w: evict generation %s: %w", ErrCapacity, victimKey, evictErr)
		}
		b.committedBytes -= cur.diskBytes
		b.order.Remove(cur.elem)
		delete(b.entries, victimKey)
	}
}

func (b *Budget) findEvictableLRULocked() *budgetEntry {
	for elem := b.order.Back(); elem != nil; elem = elem.Prev() {
		entry := elem.Value.(*budgetEntry)
		if entry.pinCount == 0 && !entry.evicting {
			return entry
		}
	}
	return nil
}

func checkedAddSaturate(a, b int64) int64 {
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}
