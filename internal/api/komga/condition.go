package komga

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

const (
	defaultKomgaPageSize = 20
	maxConditionDepth    = 64
	maxConditionNodes    = 4096
)

type searchRequest struct {
	Condition      json.RawMessage `json:"condition"`
	FullTextSearch *string         `json:"fullTextSearch"`
}

type komgaConditionTarget uint8

const (
	komgaTargetSeries komgaConditionTarget = iota + 1
	komgaTargetBooks
)

type parsedCondition struct {
	filter          *domain.FilterExpr
	hasAvailability bool
	empty           bool
}

type condState uint8

const (
	condIgnored condState = iota
	condTrue
	condFalse
	condExpr
	condUnsupported
)

type condResult struct {
	state           condState
	expr            *domain.FilterExpr
	hasAvailability bool
}

// extractCondition parses a Komga condition tree using series target semantics.
func extractCondition(raw json.RawMessage) (parsedCondition, error) {
	return extractConditionForTarget(raw, komgaTargetSeries)
}

// extractConditionForTarget parses both untagged (Keiyoushi Komga extension, Aidoku, Komelia)
// and tagged condition trees (KOMGA-ADAPTER §2) into the shared typed domain filter AST.
// Truly unknown extensions are ignored per ADR-0020 §4. Any recognized narrowing condition
// that cannot be evaluated on target marks the entire request empty (never broadening).
func extractConditionForTarget(raw json.RawMessage, target komgaConditionTarget) (parsedCondition, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return parsedCondition{}, nil
	}
	node := decodeCondition(raw)
	if node == nil {
		return parsedCondition{}, nil
	}
	budget := maxConditionNodes
	res, ok := walkCondition(node, target, 1, &budget)
	if !ok {
		return parsedCondition{}, fmt.Errorf("%w: condition traversal limit exceeded", app.ErrInvalidInput)
	}
	switch res.state {
	case condUnsupported, condFalse:
		return parsedCondition{hasAvailability: res.hasAvailability, empty: true}, nil
	case condIgnored, condTrue:
		return parsedCondition{hasAvailability: res.hasAvailability}, nil
	case condExpr:
		return parsedCondition{filter: res.expr, hasAvailability: res.hasAvailability}, nil
	default:
		return parsedCondition{empty: true}, nil
	}
}

func decodeCondition(raw json.RawMessage) map[string]json.RawMessage {
	var node map[string]json.RawMessage
	if json.Unmarshal(raw, &node) != nil {
		return nil
	}
	return node
}

func combineAnd(parts []condResult) condResult {
	return combineBool(parts, false)
}

func combineOr(parts []condResult) condResult {
	return combineBool(parts, true)
}

func combineBool(parts []condResult, isOr bool) condResult {
	shortState, neutralState := condFalse, condTrue
	if isOr {
		shortState, neutralState = condTrue, condFalse
	}
	var hasAvail, hasShort, hasNeutral bool
	var exprs []*domain.FilterExpr
	for _, p := range parts {
		if p.hasAvailability {
			hasAvail = true
		}
		switch p.state {
		case condUnsupported:
			return condResult{state: condUnsupported, hasAvailability: hasAvail}
		case shortState:
			hasShort = true
		case neutralState:
			hasNeutral = true
		case condIgnored:
			continue
		case condExpr:
			exprs = append(exprs, p.expr)
		}
	}
	if hasShort {
		return condResult{state: shortState, hasAvailability: hasAvail}
	}
	switch len(exprs) {
	case 0:
		if hasNeutral {
			return condResult{state: neutralState, hasAvailability: hasAvail}
		}
		return condResult{state: condIgnored, hasAvailability: hasAvail}
	case 1:
		return condResult{state: condExpr, expr: exprs[0], hasAvailability: hasAvail}
	default:
		if isOr {
			return condResult{state: condExpr, expr: domain.OrExpr(exprs...), hasAvailability: hasAvail}
		}
		return condResult{state: condExpr, expr: domain.AndExpr(exprs...), hasAvailability: hasAvail}
	}
}

// Each recursive call consumes a node and checks depth before visiting children.
func walkCondition(node map[string]json.RawMessage, target komgaConditionTarget, depth int, budget *int) (condResult, bool) {
	if depth > maxConditionDepth || *budget == 0 {
		return condResult{}, false
	}
	*budget--
	if len(node) == 0 {
		return condResult{state: condIgnored}, true
	}

	var parts []condResult
	taggedRes, ok := walkTaggedCondition(node, target, depth, budget)
	if !ok {
		return condResult{}, false
	}
	parts = append(parts, taggedRes)

	// Untagged form (sent by Keiyoushi Komga extension, Aidoku, Komelia).
	if raw, has := node["allOf"]; has {
		r, ok := walkConditionSlice(raw, target, false, depth, budget)
		if !ok {
			return condResult{}, false
		}
		parts = append(parts, r)
	}
	if raw, has := node["anyOf"]; has {
		r, ok := walkConditionSlice(raw, target, true, depth, budget)
		if !ok {
			return condResult{}, false
		}
		parts = append(parts, r)
	}
	keys := make([]string, 0, len(node))
	for key := range node {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		switch key {
		case "type", "conditions", "condition", "operator", "allOf", "anyOf":
			continue
		default:
			if r, recognized := evalKnownLeaf(key, node[key], target); recognized {
				parts = append(parts, r)
			}
		}
	}
	return combineAnd(parts), true
}

func walkTaggedCondition(node map[string]json.RawMessage, target komgaConditionTarget, depth int, budget *int) (condResult, bool) {
	typeRaw, hasType := node["type"]
	if !hasType {
		return condResult{state: condIgnored}, true
	}
	var kind string
	if err := json.Unmarshal(typeRaw, &kind); err != nil {
		return condResult{state: condIgnored}, true
	}
	switch kind {
	case "allOf":
		return walkConditionSlice(node["conditions"], target, false, depth, budget)
	case "anyOf":
		return walkConditionSlice(node["conditions"], target, true, depth, budget)
	default:
		if r, recognized := evalKnownLeaf(kind, node["operator"], target); recognized {
			return r, true
		}
		return condResult{state: condIgnored}, true
	}
}

func walkConditionSlice(raw json.RawMessage, target komgaConditionTarget, isOr bool, depth int, budget *int) (condResult, bool) {
	if len(raw) == 0 {
		return condResult{state: condIgnored}, true
	}
	var children []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &children); err != nil {
		return condResult{state: condIgnored}, true
	}
	if len(children) == 0 {
		return condResult{state: condIgnored}, true
	}
	parts := make([]condResult, 0, len(children))
	for _, child := range children {
		r, ok := walkCondition(child, target, depth+1, budget)
		if !ok {
			return condResult{}, false
		}
		parts = append(parts, r)
	}
	if isOr {
		return combineOr(parts), true
	}
	return combineAnd(parts), true
}

func evalKnownLeaf(field string, raw json.RawMessage, target komgaConditionTarget) (condResult, bool) {
	switch field {
	case "libraryId":
		return evalLibraryIDLeaf(raw), true
	case "seriesId":
		return evalSeriesIDLeaf(raw, target), true
	case "readStatus":
		return evalReadStatusLeaf(raw), true
	case "deleted":
		return evalDeletedLeaf(raw, target), true
	case "mediaStatus":
		if target != komgaTargetBooks {
			return condResult{state: condUnsupported}, true
		}
		return evalMediaStatusLeaf(raw), true
	case "seriesStatus":
		if target != komgaTargetSeries {
			return condResult{state: condUnsupported}, true
		}
		return evalSeriesStatusLeaf(raw), true
	case "genre":
		if target != komgaTargetSeries {
			return condResult{state: condUnsupported}, true
		}
		return evalArrayTextLeaf(domain.FieldGenre, raw), true
	case "tag":
		if target != komgaTargetSeries {
			return condResult{state: condUnsupported}, true
		}
		return evalArrayTextLeaf(domain.FieldTag, raw), true
	case "ageRating", "author", "collectionId", "complete", "language",
		"mediaProfile", "numberSort", "oneshot", "poster", "publisher",
		"readListId", "releaseDate", "sharingLabel", "title", "titleSort":
		return condResult{state: condUnsupported}, true
	default:
		// Truly unknown extension field: ignore per ADR-0020 §4 / T20.2.
		return condResult{state: condIgnored}, false
	}
}

func parseStringOperator(raw json.RawMessage) (negate bool, val string, ok bool) {
	if len(raw) == 0 {
		return false, "", false
	}
	var op struct {
		Operator string  `json:"operator"`
		Value    *string `json:"value"`
	}
	if err := json.Unmarshal(raw, &op); err == nil && (op.Operator != "" || op.Value != nil) {
		if op.Value == nil {
			return false, "", false
		}
		v := strings.TrimSpace(*op.Value)
		if v == "" {
			return false, "", false
		}
		switch strings.ToLower(strings.TrimSpace(op.Operator)) {
		case "is":
			return false, v, true
		case "isnot":
			return true, v, true
		default:
			return false, "", false
		}
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		v := strings.TrimSpace(s)
		if v == "" {
			return false, "", false
		}
		return false, v, true
	}
	return false, "", false
}

func evalLibraryIDLeaf(raw json.RawMessage) condResult {
	neg, val, ok := parseStringOperator(raw)
	if !ok {
		return condResult{state: condUnsupported}
	}
	expr := domain.LeafExpr(domain.FieldLibraryID, domain.OpEq, domain.IDValue(val))
	if neg {
		expr = domain.NotExpr(expr)
	}
	return condResult{state: condExpr, expr: expr}
}

func evalSeriesIDLeaf(raw json.RawMessage, target komgaConditionTarget) condResult {
	neg, val, ok := parseStringOperator(raw)
	if !ok {
		return condResult{state: condUnsupported}
	}
	var expr *domain.FilterExpr
	if target == komgaTargetSeries {
		expr = domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue(val))
	} else {
		// Komga books seriesId matches authorized primary membership OR a visible standalone's own volume ID.
		expr = domain.OrExpr(
			domain.LeafExpr(domain.FieldPrimarySeriesID, domain.OpEq, domain.IDValue(val)),
			domain.AndExpr(
				domain.LeafExpr(domain.FieldStandalone, domain.OpEq, domain.BoolValue(true)),
				domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue(val)),
			),
		)
	}
	if neg {
		expr = domain.NotExpr(expr)
	}
	return condResult{state: condExpr, expr: expr}
}

func parseKomgaReadStatus(s string) (domain.ReadStatus, bool) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "READ":
		return domain.ReadStatusRead, true
	case "UNREAD":
		return domain.ReadStatusUnread, true
	case "IN_PROGRESS":
		return domain.ReadStatusInProgress, true
	default:
		return "", false
	}
}

func evalReadStatusLeaf(raw json.RawMessage) condResult {
	neg, val, ok := parseStringOperator(raw)
	if !ok {
		return condResult{state: condUnsupported}
	}
	st, ok := parseKomgaReadStatus(val)
	if !ok {
		return condResult{state: condUnsupported}
	}
	expr := domain.LeafExpr(domain.FieldReadStatus, domain.OpEq, domain.ReadStatusValue(st))
	if neg {
		expr = domain.NotExpr(expr)
	}
	return condResult{state: condExpr, expr: expr}
}

func evalSeriesStatusLeaf(raw json.RawMessage) condResult {
	neg, val, ok := parseStringOperator(raw)
	if !ok {
		return condResult{state: condUnsupported}
	}
	var st domain.SeriesStatus
	switch strings.ToUpper(val) {
	case "ONGOING":
		st = domain.SeriesStatusOngoing
	case "ENDED":
		st = domain.SeriesStatusEnded
	case "HIATUS":
		st = domain.SeriesStatusHiatus
	case "ABANDONED":
		st = domain.SeriesStatusAbandoned
	default:
		return condResult{state: condUnsupported}
	}
	expr := domain.LeafExpr(domain.FieldStatus, domain.OpEq, domain.SeriesStatusValue(st))
	if neg {
		expr = domain.NotExpr(expr)
	}
	return condResult{state: condExpr, expr: expr}
}

func evalArrayTextLeaf(field domain.QueryField, raw json.RawMessage) condResult {
	neg, val, ok := parseStringOperator(raw)
	if !ok {
		return condResult{state: condUnsupported}
	}
	expr := domain.LeafExpr(field, domain.OpEq, domain.StringValue(val))
	if neg {
		expr = domain.NotExpr(expr)
	}
	return condResult{state: condExpr, expr: expr}
}

func evalDeletedLeaf(raw json.RawMessage, target komgaConditionTarget) condResult {
	deletedVal, ok := parseDeletedOperator(raw)
	if !ok {
		return condResult{state: condUnsupported}
	}
	if target == komgaTargetSeries {
		// Series and projected one-shots are never soft-deleted.
		if deletedVal {
			return condResult{state: condFalse}
		}
		return condResult{state: condTrue}
	}
	return condResult{
		state:           condExpr,
		expr:            domain.LeafExpr(domain.FieldMissing, domain.OpEq, domain.BoolValue(deletedVal)),
		hasAvailability: true,
	}
}

func evalMediaStatusLeaf(raw json.RawMessage) condResult {
	neg, val, ok := parseStringOperator(raw)
	if !ok {
		return condResult{state: condUnsupported, hasAvailability: true}
	}
	var expr *domain.FilterExpr
	switch strings.ToUpper(val) {
	case "READY":
		expr = domain.LeafExpr(domain.FieldMissing, domain.OpEq, domain.BoolValue(false))
	case "UNKNOWN":
		expr = domain.LeafExpr(domain.FieldMissing, domain.OpEq, domain.BoolValue(true))
	default:
		// Any other recognized/unsupported media status (ERROR, OUTDATED, UNSUPPORTED, etc.)
		// cannot match in M2 and yields an empty compatibility page.
		return condResult{state: condUnsupported, hasAvailability: true}
	}
	if neg {
		expr = domain.NotExpr(expr)
	}
	return condResult{state: condExpr, expr: expr, hasAvailability: true}
}

func parseDeletedOperator(raw json.RawMessage) (bool, bool) {
	var op struct {
		Operator string `json:"operator"`
		Value    *bool  `json:"value"`
	}
	if err := json.Unmarshal(raw, &op); err == nil && op.Operator != "" {
		switch strings.ToLower(strings.TrimSpace(op.Operator)) {
		case "isfalse":
			return false, true
		case "istrue":
			return true, true
		case "is":
			if op.Value != nil {
				return *op.Value, true
			}
		case "isnot":
			if op.Value != nil {
				return !*op.Value, true
			}
		}
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		switch strings.ToLower(strings.TrimSpace(s)) {
		case "isfalse", "false":
			return false, true
		case "istrue", "true":
			return true, true
		}
	}
	return false, false
}

func appendUnique(dst *[]string, val string) {
	if val == "" {
		return
	}
	for _, existing := range *dst {
		if existing == val {
			return
		}
	}
	*dst = append(*dst, val)
}

func readStatusFilterFromValues(vals url.Values) (expr *domain.FilterExpr, empty bool) {
	var statuses []domain.ReadStatus
	seen := make(map[domain.ReadStatus]bool)
	for _, raw := range vals["read_status"] {
		for _, part := range strings.Split(raw, ",") {
			trimmed := strings.TrimSpace(part)
			if trimmed == "" {
				continue
			}
			st, ok := parseKomgaReadStatus(trimmed)
			if !ok {
				return nil, true
			}
			if !seen[st] {
				seen[st] = true
				statuses = append(statuses, st)
			}
		}
	}
	if len(statuses) == 0 {
		return nil, false
	}
	if len(statuses) == 1 {
		return domain.LeafExpr(domain.FieldReadStatus, domain.OpEq, domain.ReadStatusValue(statuses[0])), false
	}
	return domain.LeafExpr(domain.FieldReadStatus, domain.OpIn, domain.ReadStatusListValue(statuses)), false
}

func combineFilters(a, b *domain.FilterExpr) *domain.FilterExpr {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	default:
		return domain.AndExpr(a, b)
	}
}

// unescapeLuceneSearch strips backslash escapes added by Keiyoushi's Komga extension
// (LUCENE_RESERVED) so searches containing hyphens, colons, etc. match literally.
func unescapeLuceneSearch(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !strings.ContainsRune(trimmed, '\\') {
		return trimmed
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] == '\\' && i+1 < len(trimmed) {
			next := trimmed[i+1]
			if strings.ContainsRune(`-+&|!(){}[]^"~*?:\/`, rune(next)) {
				b.WriteByte(next)
				i++
				continue
			}
		}
		b.WriteByte(trimmed[i])
	}
	return b.String()
}

type komgaPaging struct {
	page    int
	size    int
	offset  int
	unpaged bool
	zero    bool
}

func parsePageParam(vals url.Values) (int, error) {
	raw := strings.TrimSpace(vals.Get("page"))
	if raw == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) && !strings.HasPrefix(raw, "-") {
			return 0, fmt.Errorf("%w: page out of range", app.ErrInvalidInput)
		}
		return 0, nil
	}
	if n < 0 {
		return 0, nil
	}
	return n, nil
}

func parseSizeParam(vals url.Values, defaultSize int, allowZero bool) (size int, explicit, zero bool) {
	raw := strings.TrimSpace(vals.Get("size"))
	if raw == "" {
		return defaultSize, false, false
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) && !strings.HasPrefix(raw, "-") {
			return app.MaxLibraryPageLimit, true, false
		}
		return defaultSize, false, false
	}
	if n == 0 && allowZero {
		return 0, true, true
	}
	if n > 0 {
		return min(n, app.MaxLibraryPageLimit), true, false
	}
	return defaultSize, false, false
}

func computePageOffset(page, size int) (int, error) {
	if int64(page) > int64(math.MaxInt32)/int64(size) {
		return 0, fmt.Errorf("%w: page offset out of range", app.ErrInvalidInput)
	}
	return page * size, nil
}

// parseKomgaLibrariesPaging parses optional page/size query parameters for
// GET /komga/api/v1/libraries while defaulting omitted size to MaxLibraryPageLimit
// so no-argument callers preserve existing array behavior and later pages remain reachable.
func parseKomgaLibrariesPaging(vals url.Values) (komgaPaging, error) {
	page, err := parsePageParam(vals)
	if err != nil {
		return komgaPaging{}, err
	}
	size, _, _ := parseSizeParam(vals, app.MaxLibraryPageLimit, false)
	offset, err := computePageOffset(page, size)
	if err != nil {
		return komgaPaging{}, err
	}
	return komgaPaging{
		page:   page,
		size:   size,
		offset: offset,
	}, nil
}

func parseKomgaPaging(vals url.Values) (komgaPaging, error) {
	if raw := strings.TrimSpace(vals.Get("unpaged")); strings.EqualFold(raw, "true") {
		return komgaPaging{
			page:    0,
			size:    app.MaxLibraryPageLimit,
			offset:  0,
			unpaged: true,
		}, nil
	}
	page, err := parsePageParam(vals)
	if err != nil {
		return komgaPaging{}, err
	}
	size, _, zero := parseSizeParam(vals, defaultKomgaPageSize, true)
	if zero {
		return komgaPaging{
			page:   0,
			size:   0,
			offset: 0,
			zero:   true,
		}, nil
	}
	offset, err := computePageOffset(page, size)
	if err != nil {
		return komgaPaging{}, err
	}
	return komgaPaging{
		page:   page,
		size:   size,
		offset: offset,
	}, nil
}

func parseLibraryIDsParam(vals url.Values) []string {
	var out []string
	for _, raw := range vals["library_id"] {
		for _, part := range strings.Split(raw, ",") {
			if id := strings.TrimSpace(part); id != "" {
				appendUnique(&out, id)
			}
		}
	}
	return out
}

func parseDeletedParam(vals url.Values) *bool {
	raw := strings.TrimSpace(vals.Get("deleted"))
	if raw == "" {
		return nil
	}
	if strings.EqualFold(raw, "true") {
		b := true
		return &b
	}
	if strings.EqualFold(raw, "false") {
		b := false
		return &b
	}
	return nil
}

type bookAvailabilityFilter struct {
	excludeMissing        bool
	onlyMissing           bool
	excludeRestrictedOnly bool
}

func parseMediaStatusFilter(vals url.Values) (present, wantsReady, wantsUnknown, hasUnsupported bool) {
	for _, raw := range vals["media_status"] {
		for _, part := range strings.Split(raw, ",") {
			st := strings.ToUpper(strings.TrimSpace(part))
			if st == "" {
				continue
			}
			present = true
			switch st {
			case "READY":
				wantsReady = true
			case "UNKNOWN":
				wantsUnknown = true
			default:
				hasUnsupported = true
			}
		}
	}
	return present, wantsReady, wantsUnknown, hasUnsupported
}

// resolveBookAvailability translates Komga media_status and deleted query parameters
// into repository availability flags consistent with KOMGA-ADAPTER §4.
// It returns empty=true when the requested filter combination cannot match any M1 book.
func resolveBookAvailability(vals url.Values, deleted *bool) (bookAvailabilityFilter, bool) {
	hasMediaStatus, wantsReady, wantsUnknown, hasUnsupported := parseMediaStatusFilter(vals)
	if hasMediaStatus && hasUnsupported && !wantsReady && !wantsUnknown {
		return bookAvailabilityFilter{}, true
	}
	if deleted != nil && *deleted {
		if hasMediaStatus && !wantsUnknown {
			return bookAvailabilityFilter{}, true
		}
		return bookAvailabilityFilter{onlyMissing: true}, false
	}
	if deleted != nil && !*deleted {
		if hasMediaStatus && !wantsReady {
			return bookAvailabilityFilter{}, true
		}
		return bookAvailabilityFilter{excludeMissing: true}, false
	}
	if hasMediaStatus {
		if wantsReady && wantsUnknown {
			return bookAvailabilityFilter{excludeRestrictedOnly: true}, false
		}
		if wantsUnknown {
			return bookAvailabilityFilter{onlyMissing: true}, false
		}
		return bookAvailabilityFilter{excludeMissing: true}, false
	}
	return bookAvailabilityFilter{excludeMissing: true}, false
}

func parseSeriesSort(vals url.Values) ([]app.SortField, bool) {
	var fields []app.SortField
	for _, raw := range vals["sort"] {
		parts := strings.SplitN(strings.TrimSpace(raw), ",", 2)
		if len(parts) == 0 || parts[0] == "" {
			continue
		}
		desc := len(parts) == 2 && strings.EqualFold(strings.TrimSpace(parts[1]), "desc")
		switch strings.ToLower(strings.TrimSpace(parts[0])) {
		case "metadata.titlesort", "titlesort", "name":
			fields = append(fields, app.SortField{Field: "title_sort", Desc: desc})
		case "createddate", "created":
			fields = append(fields, app.SortField{Field: "created_at", Desc: desc})
		case "lastmodifieddate", "lastmodified":
			fields = append(fields, app.SortField{Field: "updated_at", Desc: desc})
		case "random":
			fields = append(fields, app.SortField{Field: "random", Desc: desc})
		case "relevance":
			// Relevance falls back to deterministic title sort in M1.
			fields = append(fields, app.SortField{Field: "title_sort", Desc: false})
		}
	}
	return fields, len(fields) > 0
}

func parseBookSort(vals url.Values) ([]app.SortField, bool) {
	var fields []app.SortField
	for _, raw := range vals["sort"] {
		parts := strings.SplitN(strings.TrimSpace(raw), ",", 2)
		if len(parts) == 0 || parts[0] == "" {
			continue
		}
		desc := len(parts) == 2 && strings.EqualFold(strings.TrimSpace(parts[1]), "desc")
		switch strings.ToLower(strings.TrimSpace(parts[0])) {
		case "metadata.title", "title", "name":
			fields = append(fields, app.SortField{Field: "title", Desc: desc})
		case "metadata.numbersort", "numbersort", "number":
			fields = append(fields, app.SortField{Field: "number_sort", Desc: desc})
		case "createddate", "created":
			fields = append(fields, app.SortField{Field: "created_at", Desc: desc})
		case "lastmodifieddate", "lastmodified":
			fields = append(fields, app.SortField{Field: "updated_at", Desc: desc})
		case "relevance":
			fields = append(fields, app.SortField{Field: "title", Desc: false})
		}
	}
	return fields, len(fields) > 0
}
