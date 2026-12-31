package extractcache

import (
	"bytes"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/inexcession/tobiten/internal/container"
)

func testKey(t *testing.T, payload string) Key {
	t.Helper()
	rev, err := ComputeRevision(t.Context(), "cbr", bytes.NewReader([]byte(payload)), int64(len(payload)))
	if err != nil {
		t.Fatalf("ComputeRevision: %v", err)
	}
	key, err := rev.Key()
	if err != nil {
		t.Fatalf("rev.Key: %v", err)
	}
	return key
}

func TestBudget_MBToBytesOverflowAndZero(t *testing.T) {
	if got, err := MBToBytes(0); err != nil || got != 0 {
		t.Fatalf("MBToBytes(0) = (%d, %v), want (0, nil)", got, err)
	}
	if got, err := MBToBytes(4096); err != nil || got != 4096*BytesPerMiB {
		t.Fatalf("MBToBytes(4096) = (%d, %v), want %d", got, err, 4096*BytesPerMiB)
	}
	if _, err := MBToBytes(-1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("MBToBytes(-1) err = %v, want ErrInvalidConfig", err)
	}
	overflowMB := int(math.MaxInt64/BytesPerMiB) + 1
	if _, err := MBToBytes(overflowMB); !errors.Is(err, ErrExtractionLimit) || !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("MBToBytes(overflow) err = %v, want ErrExtractionLimit", err)
	}
}

func TestBudget_ZeroAndOversizedDoNotEvict(t *testing.T) {
	k1 := testKey(t, "a")
	zero, err := NewBudget(0, nil)
	if err != nil {
		t.Fatalf("NewBudget(0): %v", err)
	}
	if _, err := zero.BeginReservation(k1, 1); !errors.Is(err, ErrExtractionLimit) || !errors.Is(err, container.ErrExtractionLimit) {
		t.Fatalf("zero BeginReservation err = %v, want ErrExtractionLimit", err)
	}

	var evicted []Key
	b, err := NewBudget(100, func(k Key) error {
		evicted = append(evicted, k)
		return nil
	})
	if err != nil {
		t.Fatalf("NewBudget(100): %v", err)
	}
	r1, err := b.BeginReservation(k1, 60)
	if err != nil {
		t.Fatalf("BeginReservation k1: %v", err)
	}
	p1, err := r1.CommitAndPin(60)
	if err != nil {
		t.Fatalf("CommitAndPin k1: %v", err)
	}
	p1.Release()

	k2 := testKey(t, "b")
	if _, err := b.BeginReservation(k2, 101); !errors.Is(err, ErrExtractionLimit) {
		t.Fatalf("oversized BeginReservation err = %v, want ErrExtractionLimit", err)
	}
	if len(evicted) != 0 {
		t.Fatalf("oversized request evicted %v", evicted)
	}
	if u := b.Usage(); u.CommittedBytes != 60 || u.ReservedBytes != 0 {
		t.Fatalf("unexpected usage: %+v", u)
	}
}

func TestBudget_EvictionOrderPinnedReadersAndFailedEvict(t *testing.T) {
	k1 := testKey(t, "one")
	k2 := testKey(t, "two")
	k3 := testKey(t, "three")

	var evicted []Key
	var failEvict Key
	b, err := NewBudget(100, func(k Key) error {
		if k == failEvict {
			return errors.New("disk busy")
		}
		evicted = append(evicted, k)
		return nil
	})
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}

	commit := func(k Key, n int64) *Pin {
		res, err := b.BeginReservation(k, n)
		if err != nil {
			t.Fatalf("BeginReservation(%s): %v", k, err)
		}
		pin, err := res.CommitAndPin(n)
		if err != nil {
			t.Fatalf("CommitAndPin(%s): %v", k, err)
		}
		return pin
	}

	p1 := commit(k1, 40)
	p2 := commit(k2, 40)
	p2.Release()

	// Touch k1 so MRU order is [k1, k2].
	p1Touch, ok := b.TryPin(k1)
	if !ok {
		t.Fatal("TryPin k1 failed")
	}
	p1Touch.Release()

	// Release p1 only after checking pinned eviction skips k1 and evicts k2 (LRU).
	r3, err := b.BeginReservation(k3, 50)
	if err != nil {
		t.Fatalf("BeginReservation k3: %v", err)
	}
	if !slices.Equal(evicted, []Key{k2}) {
		t.Fatalf("evicted = %v, want [%s]", evicted, k2)
	}
	// k1 is pinned, so attempting to reserve another 20 bytes (40 committed + 50 reserved + 20 > 100) fails with ErrCapacity.
	if err := r3.Reserve(20); !errors.Is(err, ErrCapacity) {
		t.Fatalf("Reserve while pinned err = %v, want ErrCapacity", err)
	}
	r3.Release()
	if u := b.Usage(); u.ReservedBytes != 0 || u.CommittedBytes != 40 {
		t.Fatalf("after release usage = %+v, want reserved=0 committed=40", u)
	}

	// Failed eviction must NOT reclaim k1's bytes.
	p1.Release()
	failEvict = k1
	if _, err := b.BeginReservation(k3, 80); !errors.Is(err, ErrCapacity) {
		t.Fatalf("failed evict err = %v, want ErrCapacity", err)
	}
	if u := b.Usage(); u.CommittedBytes != 40 || u.EntryCount != 1 {
		t.Fatalf("failed evict wrongly reclaimed bytes: %+v", u)
	}

	// Once eviction succeeds, space is reclaimed and reservation succeeds.
	failEvict = ""
	r3Retry, err := b.BeginReservation(k3, 80)
	if err != nil {
		t.Fatalf("retry BeginReservation k3: %v", err)
	}
	p3, err := r3Retry.CommitAndPin(80)
	if err != nil {
		t.Fatalf("CommitAndPin k3: %v", err)
	}
	p3.Release()
	if !slices.Equal(evicted, []Key{k2, k1}) {
		t.Fatalf("evicted = %v, want [%s %s]", evicted, k2, k1)
	}
	if u := b.Usage(); u.CommittedBytes != 80 || u.ReservedBytes != 0 || u.PinnedCount != 0 {
		t.Fatalf("final usage = %+v", u)
	}
}

func TestReviewReducedBudgetRetainsMostRecent(t *testing.T) {
	oldest := testKey(t, "oldest")
	middle := testKey(t, "middle")
	newest := testKey(t, "newest")

	b, err := NewBudget(100, nil)
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}
	base := time.Now().Add(-10 * time.Minute)
	gens := []GenerationInfo{
		{Key: oldest, DiskBytes: 60, LastAccess: base.Add(1 * time.Minute)},
		{Key: newest, DiskBytes: 60, LastAccess: base.Add(2 * time.Minute)},
	}
	overflow := b.SeedCommitted(gens)
	if !slices.Equal(overflow, []Key{oldest}) {
		t.Fatalf("overflow = %v, want [%s]", overflow, oldest)
	}
	if order := b.EvictionOrder(); !slices.Equal(order, []Key{newest}) {
		t.Fatalf("order = %v, want [%s]", order, newest)
	}
	if u := b.Usage(); u.CommittedBytes != 60 || u.EntryCount != 1 {
		t.Fatalf("usage = %+v, want committed=60 count=1", u)
	}

	// Three entries where two fit: keep [newest, middle] in MRU->LRU order.
	b2, err := NewBudget(120, nil)
	if err != nil {
		t.Fatalf("NewBudget 2: %v", err)
	}
	overflow2 := b2.SeedCommitted([]GenerationInfo{
		{Key: oldest, DiskBytes: 60, LastAccess: base.Add(1 * time.Minute)},
		{Key: middle, DiskBytes: 60, LastAccess: base.Add(2 * time.Minute)},
		{Key: newest, DiskBytes: 60, LastAccess: base.Add(3 * time.Minute)},
	})
	if !slices.Equal(overflow2, []Key{oldest}) {
		t.Fatalf("overflow2 = %v, want [%s]", overflow2, oldest)
	}
	if order := b2.EvictionOrder(); !slices.Equal(order, []Key{newest, middle}) {
		t.Fatalf("order2 = %v, want [%s %s]", order, newest, middle)
	}
}

func TestBudget_EvictionPanicRestoresLockFlagsAndBytes(t *testing.T) {
	k1 := testKey(t, "evict-panic-1")
	k2 := testKey(t, "evict-panic-2")

	var panicEvict bool
	b, err := NewBudget(100, func(Key) error {
		if panicEvict {
			panic("synthetic eviction panic")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("NewBudget: %v", err)
	}

	r1, err := b.BeginReservation(k1, 60)
	if err != nil {
		t.Fatalf("BeginReservation k1: %v", err)
	}
	p1, err := r1.CommitAndPin(60)
	if err != nil {
		t.Fatalf("CommitAndPin k1: %v", err)
	}
	p1.Release()

	// Panic during ensureFreeLocked via BeginReservation.
	panicEvict = true
	if _, err := b.BeginReservation(k2, 60); !errors.Is(err, ErrCapacity) || !errors.Is(err, container.ErrWorkerPanic) {
		t.Fatalf("BeginReservation panic err = %v, want ErrCapacity+ErrWorkerPanic", err)
	}
	if u := b.Usage(); u.CommittedBytes != 60 || u.ReservedBytes != 0 || u.EntryCount != 1 {
		t.Fatalf("usage after BeginReservation eviction panic = %+v", u)
	}
	if b.isEvicting(k1) {
		t.Fatal("k1 stuck in evictingKeys after BeginReservation panic")
	}
	pin, ok := b.TryPin(k1)
	if !ok {
		t.Fatal("k1 stuck with entry.evicting=true after BeginReservation panic")
	}
	pin.Release()

	// Panic during ensureFreeLocked via Reserve.
	r2, err := b.BeginReservation(k2, 20)
	if err != nil {
		t.Fatalf("BeginReservation k2(20): %v", err)
	}
	if err := r2.Reserve(40); !errors.Is(err, ErrCapacity) || !errors.Is(err, container.ErrWorkerPanic) {
		t.Fatalf("Reserve panic err = %v, want ErrCapacity+ErrWorkerPanic", err)
	}
	if b.isEvicting(k1) {
		t.Fatal("k1 stuck in evictingKeys after Reserve panic")
	}
	if u := b.Usage(); u.CommittedBytes != 60 || u.ReservedBytes != 20 {
		t.Fatalf("usage after Reserve eviction panic = %+v", u)
	}

	// Panic during ensureFreeLocked via CommitAndPin.
	if _, err := r2.CommitAndPin(60); !errors.Is(err, ErrCapacity) || !errors.Is(err, container.ErrWorkerPanic) {
		t.Fatalf("CommitAndPin panic err = %v, want ErrCapacity+ErrWorkerPanic", err)
	}
	if b.isEvicting(k1) {
		t.Fatal("k1 stuck in evictingKeys after CommitAndPin panic")
	}
	r2.Release()

	// Panic during removeIfUnpinned.
	if err := b.removeIfUnpinned(k1); !errors.Is(err, ErrCapacity) || !errors.Is(err, container.ErrWorkerPanic) {
		t.Fatalf("removeIfUnpinned panic err = %v, want ErrCapacity+ErrWorkerPanic", err)
	}
	if b.isEvicting(k1) {
		t.Fatal("k1 stuck in evictingKeys after removeIfUnpinned panic")
	}
	if u := b.Usage(); u.CommittedBytes != 60 || u.EntryCount != 1 {
		t.Fatalf("usage after removeIfUnpinned panic = %+v", u)
	}

	// Recovery: once evictFn stops panicking, normal eviction and removal succeed.
	panicEvict = false
	if err := b.removeIfUnpinned(k1); err != nil {
		t.Fatalf("retry removeIfUnpinned: %v", err)
	}
	if u := b.Usage(); u.CommittedBytes != 0 || u.ReservedBytes != 0 || u.EntryCount != 0 {
		t.Fatalf("final usage = %+v, want all zero", u)
	}
}
