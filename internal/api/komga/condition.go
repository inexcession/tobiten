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
	default:
		compacted := compactBoolExprs(exprs, isOr)
		if len(compacted) == 1 {
			return condResult{state: condExpr, expr: compacted[0], hasAvailability: hasAvail}
		}
		if isOr {
			return condResult{state: condExpr, expr: domain.OrExpr(compacted...), hasAvailability: hasAvail}
		}
		return condResult{state: condExpr, expr: domain.AndExpr(compacted...), hasAvailability: hasAvail}
	}
}

func compactBoolExprs(exprs []*domain.FilterExpr, isOr bool) []*domain.FilterExpr {
	flat := flattenBoolExprs(exprs, isOr)
	dedup := make([]*domain.FilterExpr, 0, len(flat))
	seen := make(map[string]struct{}, len(flat))
	for _, e := range flat {
		k := filterExprKey(e)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		dedup = append(dedup, e)
	}
	return mergeSiblingPredicates(dedup, isOr)
}

func flattenBoolExprs(exprs []*domain.FilterExpr, isOr bool) []*domain.FilterExpr {
	wantKind := domain.FilterExprAnd
	if isOr {
		wantKind = domain.FilterExprOr
	}
	out := make([]*domain.FilterExpr, 0, len(exprs))
	for _, e := range exprs {
		if e.Kind == wantKind && (!isOr || !isBooksSeriesIDExpr(e)) {
			out = append(out, flattenBoolExprs(e.Children, isOr)...)
			continue
		}
		out = append(out, e)
	}
	return out
}

func isBooksSeriesIDExpr(expr *domain.FilterExpr) bool {
	_, ok := extractBooksSeriesIDs(expr)
	return ok
}

func extractBooksSeriesIDs(expr *domain.FilterExpr) ([]string, bool) {
	if expr == nil || expr.Kind != domain.FilterExprOr || len(expr.Children) != 2 {
		return nil, false
	}
	left := expr.Children[0]
	right := expr.Children[1]
	if left == nil || left.Kind != domain.FilterExprLeaf || left.Leaf == nil || left.Leaf.Field != domain.FieldPrimarySeriesID {
		return nil, false
	}
	if right == nil || right.Kind != domain.FilterExprAnd || len(right.Children) != 2 {
		return nil, false
	}
	st := right.Children[0]
	id := right.Children[1]
	if st == nil || st.Kind != domain.FilterExprLeaf || st.Leaf == nil || st.Leaf.Field != domain.FieldStandalone || st.Leaf.Op != domain.OpEq || !st.Leaf.Value.Bool {
		return nil, false
	}
	if id == nil || id.Kind != domain.FilterExprLeaf || id.Leaf == nil || id.Leaf.Field != domain.FieldID || id.Leaf.Op != left.Leaf.Op {
		return nil, false
	}
	leftIDs, okL := leafIDList(left.Leaf)
	rightIDs, okR := leafIDList(id.Leaf)
	if !okL || !okR || !slices.Equal(leftIDs, rightIDs) {
		return nil, false
	}
	return leftIDs, true
}

func leafIDList(leaf *domain.FilterLeaf) ([]string, bool) {
	switch leaf.Op {
	case domain.OpEq:
		if leaf.Value.Kind != domain.ValueID {
			return nil, false
		}
		return []string{leaf.Value.ID}, true
	case domain.OpIn:
		if leaf.Value.Kind != domain.ValueIDList {
			return nil, false
		}
		return leaf.Value.IDs, true
	default:
		return nil, false
	}
}

func booksSeriesIDExpr(ids []string) *domain.FilterExpr {
	if len(ids) == 1 {
		id := ids[0]
		return domain.OrExpr(
			domain.LeafExpr(domain.FieldPrimarySeriesID, domain.OpEq, domain.IDValue(id)),
			domain.AndExpr(
				domain.LeafExpr(domain.FieldStandalone, domain.OpEq, domain.BoolValue(true)),
				domain.LeafExpr(domain.FieldID, domain.OpEq, domain.IDValue(id)),
			),
		)
	}
	cloned := slices.Clone(ids)
	return domain.OrExpr(
		domain.LeafExpr(domain.FieldPrimarySeriesID, domain.OpIn, domain.IDListValue(cloned)),
		domain.AndExpr(
			domain.LeafExpr(domain.FieldStandalone, domain.OpEq, domain.BoolValue(true)),
			domain.LeafExpr(domain.FieldID, domain.OpIn, domain.IDListValue(slices.Clone(cloned))),
		),
	)
}

type mergeBucket struct {
	firstIdx int
	values   []string
	seen     map[string]struct{}
	sample   *domain.FilterLeaf
}

func newMergeBucket(firstIdx int, sample *domain.FilterLeaf) *mergeBucket {
	return &mergeBucket{
		firstIdx: firstIdx,
		seen:     make(map[string]struct{}),
		sample:   sample,
	}
}

func (b *mergeBucket) addAll(vals []string) {
	for _, v := range vals {
		if _, dup := b.seen[v]; dup {
			continue
		}
		b.seen[v] = struct{}{}
		b.values = append(b.values, v)
	}
}

func extractBooksSeriesIDsForBool(e *domain.FilterExpr, isOr bool) ([]string, bool) {
	if isOr {
		return extractBooksSeriesIDs(e)
	}
	if e.Kind != domain.FilterExprNot {
		return nil, false
	}
	return extractBooksSeriesIDs(e.Not)
}

func mergeSiblingPredicates(exprs []*domain.FilterExpr, isOr bool) []*domain.FilterExpr {
	if len(exprs) <= 1 {
		return exprs
	}
	targetOp, targetListOp := domain.OpNe, domain.OpNotIn
	if isOr {
		targetOp, targetListOp = domain.OpEq, domain.OpIn
	}

	buckets := make(map[domain.QueryField]*mergeBucket)
	var booksSeriesBucket *mergeBucket
	keep := make([]*domain.FilterExpr, len(exprs))

	for i, e := range exprs {
		if ids, ok := extractBooksSeriesIDsForBool(e, isOr); ok {
			if booksSeriesBucket == nil {
				booksSeriesBucket = newMergeBucket(i, nil)
			}
			booksSeriesBucket.addAll(ids)
			continue
		}
		if e.Kind == domain.FilterExprLeaf && e.Leaf != nil && isMergeableField(e.Leaf.Field) && (e.Leaf.Op == targetOp || e.Leaf.Op == targetListOp) {
			if vals, ok := extractMergeableStrings(e.Leaf); ok {
				b := buckets[e.Leaf.Field]
				if b == nil {
					b = newMergeBucket(i, e.Leaf)
					buckets[e.Leaf.Field] = b
				}
				b.addAll(vals)
				continue
			}
		}
		keep[i] = e
	}

	for _, b := range buckets {
		keep[b.firstIdx] = buildMergedLeaf(b.sample, b.values, targetOp, targetListOp)
	}
	if booksSeriesBucket != nil {
		merged := booksSeriesIDExpr(booksSeriesBucket.values)
		if !isOr {
			merged = domain.NotExpr(merged)
		}
		keep[booksSeriesBucket.firstIdx] = merged
	}

	out := make([]*domain.FilterExpr, 0, len(exprs))
	for _, e := range keep {
		if e != nil {
			out = append(out, e)
		}
	}
	return out
}

func isMergeableField(f domain.QueryField) bool {
	switch f {
	case domain.FieldID, domain.FieldLibraryID, domain.FieldReadStatus, domain.FieldStatus, domain.FieldGenre, domain.FieldTag:
		return true
	default:
		return false
	}
}

func extractMergeableStrings(leaf *domain.FilterLeaf) ([]string, bool) {
	v := leaf.Value
	switch v.Kind {
	case domain.ValueID:
		return []string{v.ID}, true
	case domain.ValueIDList:
		return v.IDs, true
	case domain.ValueString:
		return []string{v.String}, true
	case domain.ValueStringList:
		return v.Strings, true
	case domain.ValueReadStatus:
		return []string{string(v.ReadStatus)}, true
	case domain.ValueReadStatusList:
		out := make([]string, len(v.ReadStatuses))
		for i, st := range v.ReadStatuses {
			out[i] = string(st)
		}
		return out, true
	case domain.ValueSeriesStatus:
		return []string{string(v.SeriesStatus)}, true
	case domain.ValueSeriesStatusList:
		out := make([]string, len(v.SeriesStatuses))
		for i, st := range v.SeriesStatuses {
			out[i] = string(st)
		}
		return out, true
	default:
		return nil, false
	}
}

func buildMergedLeaf(sample *domain.FilterLeaf, vals []string, scalarOp, listOp domain.QueryOp) *domain.FilterExpr {
	if len(vals) == 1 {
		v := vals[0]
		switch sample.Field {
		case domain.FieldID, domain.FieldLibraryID:
			return domain.LeafExpr(sample.Field, scalarOp, domain.IDValue(v))
		case domain.FieldGenre, domain.FieldTag:
			return domain.LeafExpr(sample.Field, scalarOp, domain.StringValue(v))
		case domain.FieldReadStatus:
			return domain.LeafExpr(sample.Field, scalarOp, domain.ReadStatusValue(domain.ReadStatus(v)))
		case domain.FieldStatus:
			return domain.LeafExpr(sample.Field, scalarOp, domain.SeriesStatusValue(domain.SeriesStatus(v)))
		}
	}
	switch sample.Field {
	case domain.FieldID, domain.FieldLibraryID:
		return domain.LeafExpr(sample.Field, listOp, domain.IDListValue(vals))
	case domain.FieldGenre, domain.FieldTag:
		return domain.LeafExpr(sample.Field, listOp, domain.StringListValue(vals))
	case domain.FieldReadStatus:
		out := make([]domain.ReadStatus, len(vals))
		for i, v := range vals {
			out[i] = domain.ReadStatus(v)
		}
		return domain.LeafExpr(sample.Field, listOp, domain.ReadStatusListValue(out))
	case domain.FieldStatus:
		out := make([]domain.SeriesStatus, len(vals))
		for i, v := range vals {
			out[i] = domain.SeriesStatus(v)
		}
		return domain.LeafExpr(sample.Field, listOp, domain.SeriesStatusListValue(out))
	default:
		return domain.LeafExpr(sample.Field, sample.Op, sample.Value)
	}
}

func appendFramedString(b *strings.Builder, s string) {
	b.WriteString(strconv.Itoa(len(s)))
	b.WriteByte(':')
	b.WriteString(s)
	b.WriteByte(';')
}

func appendFramedList(b *strings.Builder, items []string) {
	b.WriteString(strconv.Itoa(len(items)))
	b.WriteByte('[')
	for _, s := range items {
		appendFramedString(b, s)
	}
	b.WriteByte(']')
}

func appendFramedEnumList[T ~string](b *strings.Builder, items []T) {
	b.WriteString(strconv.Itoa(len(items)))
	b.WriteByte('[')
	for _, item := range items {
		appendFramedString(b, string(item))
	}
	b.WriteByte(']')
}

func appendFramedCredit(b *strings.Builder, c domain.FilterCredit) {
	appendFramedString(b, c.PersonID)
	if c.Role == nil {
		b.WriteString("0;")
		return
	}
	b.WriteString("1:")
	appendFramedString(b, string(*c.Role))
}

func filterExprKindTag(k domain.FilterExprKind) string {
	switch k {
	case domain.FilterExprAnd:
		return "A"
	case domain.FilterExprOr:
		return "O"
	case domain.FilterExprNot:
		return "N"
	default:
		return "?"
	}
}

func filterExprKey(root *domain.FilterExpr) string {
	if root == nil {
		return "0;"
	}
	type frame struct {
		node     *domain.FilterExpr
		expanded bool
		count    int
	}
	stack := []frame{{node: root}}
	var parts []string
	for len(stack) > 0 {
		idx := len(stack) - 1
		f := stack[idx]
		if f.expanded {
			stack = stack[:idx]
			start := len(parts) - f.count
			var b strings.Builder
			b.WriteString(filterExprKindTag(f.node.Kind))
			appendFramedList(&b, parts[start:])
			parts = append(parts[:start], b.String())
			continue
		}
		if f.node == nil {
			stack = stack[:idx]
			parts = append(parts, "0;")
			continue
		}
		switch f.node.Kind {
		case domain.FilterExprAnd, domain.FilterExprOr:
			stack[idx].expanded = true
			stack[idx].count = len(f.node.Children)
			for i := len(f.node.Children) - 1; i >= 0; i-- {
				stack = append(stack, frame{node: f.node.Children[i]})
			}
		case domain.FilterExprNot:
			stack[idx].expanded = true
			stack[idx].count = 1
			stack = append(stack, frame{node: f.node.Not})
		case domain.FilterExprLeaf:
			stack = stack[:idx]
			parts = append(parts, filterLeafKey(f.node.Leaf))
		default:
			stack = stack[:idx]
			parts = append(parts, "?")
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return parts[0]
}

func filterLeafKey(l *domain.FilterLeaf) string {
	if l == nil {
		return "L0;"
	}
	var b strings.Builder
	b.WriteByte('L')
	appendFramedString(&b, string(l.Field))
	appendFramedString(&b, string(l.Op))
	b.WriteString(strconv.Itoa(int(l.Value.Kind)))
	b.WriteByte(':')
	appendFramedValue(&b, l.Value)
	return b.String()
}

func appendFramedValue(b *strings.Builder, v domain.FilterValue) {
	switch v.Kind {
	case domain.ValueNone:
		b.WriteString("0;")
	case domain.ValueID:
		appendFramedString(b, v.ID)
	case domain.ValueIDList:
		appendFramedList(b, v.IDs)
	case domain.ValueString:
		appendFramedString(b, v.String)
	case domain.ValueStringList:
		appendFramedList(b, v.Strings)
	case domain.ValueBool:
		if v.Bool {
			b.WriteString("1;")
		} else {
			b.WriteString("0;")
		}
	case domain.ValueInt:
		b.WriteString(strconv.FormatInt(v.Int, 10))
		b.WriteByte(';')
	case domain.ValueFloat:
		b.WriteString(strconv.FormatUint(math.Float64bits(v.Float), 16))
		b.WriteByte(';')
	case domain.ValueTimestamp:
		appendFramedString(b, v.Timestamp)
	case domain.ValueDate:
		appendFramedString(b, v.Date)
	case domain.ValueSeriesStatus:
		appendFramedString(b, string(v.SeriesStatus))
	case domain.ValueSeriesStatusList:
		appendFramedEnumList(b, v.SeriesStatuses)
	case domain.ValueVolumeKind:
		appendFramedString(b, string(v.VolumeKind))
	case domain.ValueVolumeKindList:
		appendFramedEnumList(b, v.VolumeKinds)
	case domain.ValueReadStatus:
		appendFramedString(b, string(v.ReadStatus))
	case domain.ValueReadStatusList:
		appendFramedEnumList(b, v.ReadStatuses)
	case domain.ValueCredit:
		appendFramedCredit(b, v.Credit)
	case domain.ValueCreditList:
		b.WriteString(strconv.Itoa(len(v.Credits)))
		b.WriteByte('[')
		for _, c := range v.Credits {
			appendFramedCredit(b, c)
		}
		b.WriteByte(']')
	default:
		b.WriteString("?;")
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
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return condResult{state: condIgnored}, true
	}
	var rawChildren []json.RawMessage
	if err := json.Unmarshal(raw, &rawChildren); err != nil {
		return condResult{state: condUnsupported}, true
	}
	if len(rawChildren) == 0 {
		return condResult{state: condIgnored}, true
	}
	parts := make([]condResult, 0, len(rawChildren))
	for _, elem := range rawChildren {
		elemTrimmed := strings.TrimSpace(string(elem))
		if elemTrimmed == "null" {
			r, ok := walkCondition(nil, target, depth+1, budget)
			if !ok {
				return condResult{}, false
			}
			parts = append(parts, r)
			continue
		}
		var child map[string]json.RawMessage
		if err := json.Unmarshal(elem, &child); err == nil {
			r, ok := walkCondition(child, target, depth+1, budget)
			if !ok {
				return condResult{}, false
			}
			parts = append(parts, r)
			continue
		}
		if depth+1 > maxConditionDepth || *budget == 0 {
			return condResult{}, false
		}
		*budget--
		parts = append(parts, condResult{state: condIgnored})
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
	op := domain.OpEq
	if neg {
		op = domain.OpNe
	}
	return condResult{state: condExpr, expr: domain.LeafExpr(domain.FieldLibraryID, op, domain.IDValue(val))}
}

func evalSeriesIDLeaf(raw json.RawMessage, target komgaConditionTarget) condResult {
	neg, val, ok := parseStringOperator(raw)
	if !ok {
		return condResult{state: condUnsupported}
	}
	if target == komgaTargetSeries {
		op := domain.OpEq
		if neg {
			op = domain.OpNe
		}
		return condResult{state: condExpr, expr: domain.LeafExpr(domain.FieldID, op, domain.IDValue(val))}
	}
	// Komga books seriesId matches authorized primary membership OR a visible standalone's own volume ID.
	expr := booksSeriesIDExpr([]string{val})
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
	op := domain.OpEq
	if neg {
		op = domain.OpNe
	}
	return condResult{state: condExpr, expr: domain.LeafExpr(domain.FieldReadStatus, op, domain.ReadStatusValue(st))}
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
	op := domain.OpEq
	if neg {
		op = domain.OpNe
	}
	return condResult{state: condExpr, expr: domain.LeafExpr(domain.FieldStatus, op, domain.SeriesStatusValue(st))}
}

func evalArrayTextLeaf(field domain.QueryField, raw json.RawMessage) condResult {
	neg, val, ok := parseStringOperator(raw)
	if !ok {
		return condResult{state: condUnsupported}
	}
	op := domain.OpEq
	if neg {
		op = domain.OpNe
	}
	return condResult{state: condExpr, expr: domain.LeafExpr(field, op, domain.StringValue(val))}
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
	var missing bool
	switch strings.ToUpper(val) {
	case "READY":
		missing = false
	case "UNKNOWN":
		missing = true
	default:
		// Any other recognized/unsupported media status (ERROR, OUTDATED, UNSUPPORTED, etc.)
		// cannot match in M2 and yields an empty compatibility page.
		return condResult{state: condUnsupported, hasAvailability: true}
	}
	if neg {
		missing = !missing
	}
	return condResult{
		state:           condExpr,
		expr:            domain.LeafExpr(domain.FieldMissing, domain.OpEq, domain.BoolValue(missing)),
		hasAvailability: true,
	}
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
