package domain

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// ErrInvalidQuery indicates a typed query specification failed shape, type,
// capability, pagination, or resource-bound validation before SQL compilation.
var ErrInvalidQuery = errors.New("invalid query")

// Resource and pagination bounds for typed queries (T20.2 compatibility, ADR-0020 §7).
const (
	MaxQueryDepth         = 64
	MaxQueryNodes         = 4096
	MaxQueryValueElements = 4096
	MaxQueryValueBytes    = 1 << 20 // 1 MiB total UTF-8 value bytes
	DefaultQueryLimit     = 50
	MaxQueryLimit         = 200
)

// QueryTarget identifies the root entity kind evaluated by a typed query.
type QueryTarget string

const (
	QueryTargetSeries QueryTarget = "series"
	QueryTargetVolume QueryTarget = "volume"
)

// IsValid reports whether t is a supported query target.
func (t QueryTarget) IsValid() bool {
	return t == QueryTargetSeries || t == QueryTargetVolume
}

// SortDirection identifies the ordering direction on a SortOrder entry.
type SortDirection string

const (
	SortAsc  SortDirection = "ASC"
	SortDesc SortDirection = "DESC"
)

// IsValid reports whether d is ASC or DESC.
func (d SortDirection) IsValid() bool {
	return d == SortAsc || d == SortDesc
}

// SortOrder defines one requested sort key and direction for future query consumers.
type SortOrder struct {
	Field string
	Dir   SortDirection
}

// QuerySpec represents a typed, bounded query specification (ARCHITECTURE §7.1).
type QuerySpec struct {
	Filter *FilterExpr
	SortBy []SortOrder
	Limit  int
	Offset int
}

// EffectiveLimit returns the resolved page size, substituting DefaultQueryLimit for zero.
func (q QuerySpec) EffectiveLimit() int {
	if q.Limit == 0 {
		return DefaultQueryLimit
	}
	return q.Limit
}

// Validate checks pagination bounds, sort descriptors, and the optional filter tree for target.
func (q QuerySpec) Validate(target QueryTarget) error {
	if !target.IsValid() {
		return invalidQuery("unsupported query target %q", target)
	}
	if q.Limit < 0 || q.Limit > MaxQueryLimit {
		return invalidQuery("limit %d out of range [0, %d]", q.Limit, MaxQueryLimit)
	}
	if q.Offset < 0 || q.Offset > math.MaxInt32 {
		return invalidQuery("offset %d out of range [0, %d]", q.Offset, math.MaxInt32)
	}
	for i, s := range q.SortBy {
		if strings.TrimSpace(s.Field) == "" {
			return invalidQuery("sort[%d] field must be non-empty", i)
		}
		if !s.Dir.IsValid() {
			return invalidQuery("sort[%d] invalid direction %q", i, s.Dir)
		}
	}
	return ValidateFilterExpr(target, q.Filter)
}

// ReadStatus represents the per-principal reading state filter enum.
type ReadStatus string

const (
	ReadStatusRead       ReadStatus = "READ"
	ReadStatusUnread     ReadStatus = "UNREAD"
	ReadStatusInProgress ReadStatus = "IN_PROGRESS"
)

// ValidReadStatuses returns all recognized ReadStatus values.
func ValidReadStatuses() []ReadStatus {
	return []ReadStatus{
		ReadStatusRead,
		ReadStatusUnread,
		ReadStatusInProgress,
	}
}

// IsValid reports whether s is a recognized ReadStatus value.
func (s ReadStatus) IsValid() bool {
	return slices.Contains(ValidReadStatuses(), s)
}

// ValidSeriesStatuses returns all recognized SeriesStatus values.
func ValidSeriesStatuses() []SeriesStatus {
	return []SeriesStatus{
		SeriesStatusOngoing,
		SeriesStatusEnded,
		SeriesStatusHiatus,
		SeriesStatusAbandoned,
	}
}

func isValidSeriesStatus(s SeriesStatus) bool {
	return slices.Contains(ValidSeriesStatuses(), s)
}

// QueryField identifies a documented snake_case field or alias in the M2 matrix.
type QueryField string

const (
	FieldID              QueryField = "id"
	FieldLibraryID       QueryField = "library_id"
	FieldTitle           QueryField = "title"
	FieldTitleSort       QueryField = "title_sort"
	FieldSummary         QueryField = "summary"
	FieldLanguage        QueryField = "language"
	FieldOriginalTitle   QueryField = "original_title"
	FieldRomajiTitle     QueryField = "romaji_title"
	FieldPublisher       QueryField = "publisher"
	FieldImprint         QueryField = "imprint"
	FieldFranchise       QueryField = "franchise"
	FieldEditionName     QueryField = "edition_name"
	FieldAgeRating       QueryField = "age_rating"
	FieldStatus          QueryField = "status"
	FieldKind            QueryField = "kind"
	FieldCreatedAt       QueryField = "created_at"
	FieldDateAdded       QueryField = "date_added"
	FieldUpdatedAt       QueryField = "updated_at"
	FieldReleaseDate     QueryField = "release_date"
	FieldReleaseYear     QueryField = "release_year"
	FieldTotalVolumes    QueryField = "total_volumes"
	FieldNumber          QueryField = "number"
	FieldPageCount       QueryField = "page_count"
	FieldGenre           QueryField = "genre"
	FieldTag             QueryField = "tag"
	FieldSeriesID        QueryField = "series_id"
	FieldPrimarySeriesID QueryField = "primary_series_id"
	FieldStandalone      QueryField = "standalone"
	FieldMissing         QueryField = "missing"
	FieldPersonID        QueryField = "person_id"
	FieldCredit          QueryField = "credit"
	FieldEntityID        QueryField = "entity_id"
	FieldLabelID         QueryField = "label_id"
	FieldReadStatus      QueryField = "read_status"
)

// QueryOp identifies a supported typed filter operator.
type QueryOp string

const (
	OpEq         QueryOp = "eq"
	OpNe         QueryOp = "ne"
	OpIn         QueryOp = "in"
	OpNotIn      QueryOp = "not_in"
	OpLt         QueryOp = "lt"
	OpLe         QueryOp = "le"
	OpGt         QueryOp = "gt"
	OpGe         QueryOp = "ge"
	OpContains   QueryOp = "contains"
	OpStartsWith QueryOp = "starts_with"
	OpIsNull     QueryOp = "is_null"
	OpIsNotNull  QueryOp = "is_not_null"
)

// FilterExprKind discriminates nodes in the closed Boolean filter tree.
type FilterExprKind string

const (
	FilterExprAnd  FilterExprKind = "and"
	FilterExprOr   FilterExprKind = "or"
	FilterExprNot  FilterExprKind = "not"
	FilterExprLeaf FilterExprKind = "leaf"
)

// FilterExpr is a closed discriminated Boolean tree node (AND, OR, NOT, or leaf).
type FilterExpr struct {
	Kind     FilterExprKind
	Children []*FilterExpr
	Not      *FilterExpr
	Leaf     *FilterLeaf
}

// AndExpr constructs an AND node over children.
func AndExpr(children ...*FilterExpr) *FilterExpr {
	return &FilterExpr{Kind: FilterExprAnd, Children: children}
}

// OrExpr constructs an OR node over children.
func OrExpr(children ...*FilterExpr) *FilterExpr {
	return &FilterExpr{Kind: FilterExprOr, Children: children}
}

// NotExpr constructs a logical NOT node over child.
func NotExpr(child *FilterExpr) *FilterExpr {
	return &FilterExpr{Kind: FilterExprNot, Not: child}
}

// LeafExpr constructs a leaf predicate node.
func LeafExpr(field QueryField, op QueryOp, value FilterValue) *FilterExpr {
	return &FilterExpr{
		Kind: FilterExprLeaf,
		Leaf: &FilterLeaf{
			Field: field,
			Op:    op,
			Value: value,
		},
	}
}

// FilterLeaf represents one typed predicate on a matrix field.
type FilterLeaf struct {
	Field QueryField
	Op    QueryOp
	Value FilterValue
}

// FilterCredit pairs a stable person ID with an optional known CreditRole on the same credit row.
type FilterCredit struct {
	PersonID string
	Role     *CreditRole
}

// FilterValueKind discriminates the strictly typed payload carried by FilterValue.
type FilterValueKind uint8

const (
	ValueNone FilterValueKind = iota
	ValueID
	ValueIDList
	ValueString
	ValueStringList
	ValueBool
	ValueInt
	ValueFloat
	ValueTimestamp
	ValueDate
	ValueSeriesStatus
	ValueSeriesStatusList
	ValueVolumeKind
	ValueVolumeKindList
	ValueReadStatus
	ValueReadStatusList
	ValueCredit
	ValueCreditList
)

// FilterValue holds exactly one typed filter operand matching Kind.
type FilterValue struct {
	Kind           FilterValueKind
	ID             string
	IDs            []string
	String         string
	Strings        []string
	Bool           bool
	Int            int64
	Float          float64
	Timestamp      string
	Date           string
	SeriesStatus   SeriesStatus
	SeriesStatuses []SeriesStatus
	VolumeKind     VolumeKind
	VolumeKinds    []VolumeKind
	ReadStatus     ReadStatus
	ReadStatuses   []ReadStatus
	Credit         FilterCredit
	Credits        []FilterCredit
}

func NoValue() FilterValue                 { return FilterValue{Kind: ValueNone} }
func IDValue(id string) FilterValue        { return FilterValue{Kind: ValueID, ID: id} }
func IDListValue(ids []string) FilterValue { return FilterValue{Kind: ValueIDList, IDs: ids} }
func StringValue(s string) FilterValue     { return FilterValue{Kind: ValueString, String: s} }
func StringListValue(ss []string) FilterValue {
	return FilterValue{Kind: ValueStringList, Strings: ss}
}
func BoolValue(b bool) FilterValue         { return FilterValue{Kind: ValueBool, Bool: b} }
func IntValue(n int64) FilterValue         { return FilterValue{Kind: ValueInt, Int: n} }
func FloatValue(f float64) FilterValue     { return FilterValue{Kind: ValueFloat, Float: f} }
func TimestampValue(ts string) FilterValue { return FilterValue{Kind: ValueTimestamp, Timestamp: ts} }
func DateValue(d string) FilterValue       { return FilterValue{Kind: ValueDate, Date: d} }
func SeriesStatusValue(s SeriesStatus) FilterValue {
	return FilterValue{Kind: ValueSeriesStatus, SeriesStatus: s}
}
func SeriesStatusListValue(ss []SeriesStatus) FilterValue {
	return FilterValue{Kind: ValueSeriesStatusList, SeriesStatuses: ss}
}
func VolumeKindValue(k VolumeKind) FilterValue {
	return FilterValue{Kind: ValueVolumeKind, VolumeKind: k}
}
func VolumeKindListValue(ks []VolumeKind) FilterValue {
	return FilterValue{Kind: ValueVolumeKindList, VolumeKinds: ks}
}
func ReadStatusValue(s ReadStatus) FilterValue {
	return FilterValue{Kind: ValueReadStatus, ReadStatus: s}
}
func ReadStatusListValue(ss []ReadStatus) FilterValue {
	return FilterValue{Kind: ValueReadStatusList, ReadStatuses: ss}
}
func CreditValue(c FilterCredit) FilterValue {
	return FilterValue{Kind: ValueCredit, Credit: c}
}
func CreditListValue(cs []FilterCredit) FilterValue {
	return FilterValue{Kind: ValueCreditList, Credits: cs}
}

// QueryFieldCategory classifies how a field is compiled.
type QueryFieldCategory uint8

const (
	FieldCategoryScalar QueryFieldCategory = iota
	FieldCategoryArray
	FieldCategoryRelation
)

// QueryFieldSpec describes the closed capability matrix entry for one (target, field).
type QueryFieldSpec struct {
	Canonical  QueryField
	Category   QueryFieldCategory
	ScalarKind FilterValueKind
	ListKind   FilterValueKind
	Nullable   bool
	AllowedOps []QueryOp
}

// AllowsOp reports whether op is permitted on this field spec.
func (s QueryFieldSpec) AllowsOp(op QueryOp) bool {
	return slices.Contains(s.AllowedOps, op)
}

var (
	opsID = []QueryOp{OpEq, OpNe, OpIn, OpNotIn}

	opsTextNonNull = []QueryOp{OpEq, OpNe, OpIn, OpNotIn, OpContains, OpStartsWith}
	opsTextNull    = []QueryOp{OpEq, OpNe, OpIn, OpNotIn, OpContains, OpStartsWith, OpIsNull, OpIsNotNull}

	opsOrdNonNull = []QueryOp{OpEq, OpNe, OpLt, OpLe, OpGt, OpGe}
	opsOrdNull    = []QueryOp{OpEq, OpNe, OpLt, OpLe, OpGt, OpGe, OpIsNull, OpIsNotNull}

	opsBool = []QueryOp{OpEq, OpNe}
)

var seriesFieldSpecs = map[QueryField]QueryFieldSpec{
	FieldID:            {Canonical: FieldID, Category: FieldCategoryScalar, ScalarKind: ValueID, ListKind: ValueIDList, AllowedOps: opsID},
	FieldLibraryID:     {Canonical: FieldLibraryID, Category: FieldCategoryScalar, ScalarKind: ValueID, ListKind: ValueIDList, AllowedOps: opsID},
	FieldTitle:         {Canonical: FieldTitle, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, AllowedOps: opsTextNonNull},
	FieldTitleSort:     {Canonical: FieldTitleSort, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, AllowedOps: opsTextNonNull},
	FieldSummary:       {Canonical: FieldSummary, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, Nullable: true, AllowedOps: opsTextNull},
	FieldLanguage:      {Canonical: FieldLanguage, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, Nullable: true, AllowedOps: opsTextNull},
	FieldOriginalTitle: {Canonical: FieldOriginalTitle, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, Nullable: true, AllowedOps: opsTextNull},
	FieldRomajiTitle:   {Canonical: FieldRomajiTitle, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, Nullable: true, AllowedOps: opsTextNull},
	FieldPublisher:     {Canonical: FieldPublisher, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, Nullable: true, AllowedOps: opsTextNull},
	FieldImprint:       {Canonical: FieldImprint, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, Nullable: true, AllowedOps: opsTextNull},
	FieldFranchise:     {Canonical: FieldFranchise, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, Nullable: true, AllowedOps: opsTextNull},
	FieldEditionName:   {Canonical: FieldEditionName, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, Nullable: true, AllowedOps: opsTextNull},
	FieldAgeRating:     {Canonical: FieldAgeRating, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, Nullable: true, AllowedOps: opsTextNull},
	FieldStatus:        {Canonical: FieldStatus, Category: FieldCategoryScalar, ScalarKind: ValueSeriesStatus, ListKind: ValueSeriesStatusList, AllowedOps: opsID},
	FieldCreatedAt:     {Canonical: FieldCreatedAt, Category: FieldCategoryScalar, ScalarKind: ValueTimestamp, AllowedOps: opsOrdNonNull},
	FieldDateAdded:     {Canonical: FieldCreatedAt, Category: FieldCategoryScalar, ScalarKind: ValueTimestamp, AllowedOps: opsOrdNonNull},
	FieldUpdatedAt:     {Canonical: FieldUpdatedAt, Category: FieldCategoryScalar, ScalarKind: ValueTimestamp, AllowedOps: opsOrdNonNull},
	FieldReleaseYear:   {Canonical: FieldReleaseYear, Category: FieldCategoryScalar, ScalarKind: ValueInt, Nullable: true, AllowedOps: opsOrdNull},
	FieldTotalVolumes:  {Canonical: FieldTotalVolumes, Category: FieldCategoryScalar, ScalarKind: ValueInt, Nullable: true, AllowedOps: opsOrdNull},
	FieldGenre:         {Canonical: FieldGenre, Category: FieldCategoryArray, ScalarKind: ValueString, ListKind: ValueStringList, AllowedOps: opsID},
	FieldTag:           {Canonical: FieldTag, Category: FieldCategoryArray, ScalarKind: ValueString, ListKind: ValueStringList, AllowedOps: opsID},
	FieldPersonID:      {Canonical: FieldPersonID, Category: FieldCategoryRelation, ScalarKind: ValueID, ListKind: ValueIDList, AllowedOps: opsID},
	FieldCredit:        {Canonical: FieldCredit, Category: FieldCategoryRelation, ScalarKind: ValueCredit, ListKind: ValueCreditList, AllowedOps: opsID},
	FieldEntityID:      {Canonical: FieldEntityID, Category: FieldCategoryRelation, ScalarKind: ValueID, ListKind: ValueIDList, AllowedOps: opsID},
	FieldLabelID:       {Canonical: FieldLabelID, Category: FieldCategoryRelation, ScalarKind: ValueID, ListKind: ValueIDList, AllowedOps: opsID},
	FieldReadStatus:    {Canonical: FieldReadStatus, Category: FieldCategoryRelation, ScalarKind: ValueReadStatus, ListKind: ValueReadStatusList, AllowedOps: opsID},
}

var volumeFieldSpecs = map[QueryField]QueryFieldSpec{
	FieldID:              {Canonical: FieldID, Category: FieldCategoryScalar, ScalarKind: ValueID, ListKind: ValueIDList, AllowedOps: opsID},
	FieldLibraryID:       {Canonical: FieldLibraryID, Category: FieldCategoryScalar, ScalarKind: ValueID, ListKind: ValueIDList, AllowedOps: opsID},
	FieldTitle:           {Canonical: FieldTitle, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, Nullable: true, AllowedOps: opsTextNull},
	FieldTitleSort:       {Canonical: FieldTitleSort, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, Nullable: true, AllowedOps: opsTextNull},
	FieldSummary:         {Canonical: FieldSummary, Category: FieldCategoryScalar, ScalarKind: ValueString, ListKind: ValueStringList, Nullable: true, AllowedOps: opsTextNull},
	FieldKind:            {Canonical: FieldKind, Category: FieldCategoryScalar, ScalarKind: ValueVolumeKind, ListKind: ValueVolumeKindList, AllowedOps: opsID},
	FieldCreatedAt:       {Canonical: FieldCreatedAt, Category: FieldCategoryScalar, ScalarKind: ValueTimestamp, AllowedOps: opsOrdNonNull},
	FieldDateAdded:       {Canonical: FieldCreatedAt, Category: FieldCategoryScalar, ScalarKind: ValueTimestamp, AllowedOps: opsOrdNonNull},
	FieldUpdatedAt:       {Canonical: FieldUpdatedAt, Category: FieldCategoryScalar, ScalarKind: ValueTimestamp, AllowedOps: opsOrdNonNull},
	FieldReleaseDate:     {Canonical: FieldReleaseDate, Category: FieldCategoryScalar, ScalarKind: ValueDate, Nullable: true, AllowedOps: opsOrdNull},
	FieldNumber:          {Canonical: FieldNumber, Category: FieldCategoryScalar, ScalarKind: ValueFloat, Nullable: true, AllowedOps: opsOrdNull},
	FieldPageCount:       {Canonical: FieldPageCount, Category: FieldCategoryScalar, ScalarKind: ValueInt, AllowedOps: opsOrdNonNull},
	FieldSeriesID:        {Canonical: FieldSeriesID, Category: FieldCategoryRelation, ScalarKind: ValueID, ListKind: ValueIDList, AllowedOps: opsID},
	FieldPrimarySeriesID: {Canonical: FieldPrimarySeriesID, Category: FieldCategoryRelation, ScalarKind: ValueID, ListKind: ValueIDList, AllowedOps: opsID},
	FieldStandalone:      {Canonical: FieldStandalone, Category: FieldCategoryRelation, ScalarKind: ValueBool, AllowedOps: opsBool},
	FieldMissing:         {Canonical: FieldMissing, Category: FieldCategoryRelation, ScalarKind: ValueBool, AllowedOps: opsBool},
	FieldPersonID:        {Canonical: FieldPersonID, Category: FieldCategoryRelation, ScalarKind: ValueID, ListKind: ValueIDList, AllowedOps: opsID},
	FieldCredit:          {Canonical: FieldCredit, Category: FieldCategoryRelation, ScalarKind: ValueCredit, ListKind: ValueCreditList, AllowedOps: opsID},
	FieldEntityID:        {Canonical: FieldEntityID, Category: FieldCategoryRelation, ScalarKind: ValueID, ListKind: ValueIDList, AllowedOps: opsID},
	FieldLabelID:         {Canonical: FieldLabelID, Category: FieldCategoryRelation, ScalarKind: ValueID, ListKind: ValueIDList, AllowedOps: opsID},
	FieldReadStatus:      {Canonical: FieldReadStatus, Category: FieldCategoryRelation, ScalarKind: ValueReadStatus, ListKind: ValueReadStatusList, AllowedOps: opsID},
}

// LookupQueryFieldSpec returns the closed matrix definition for (target, field).
func LookupQueryFieldSpec(target QueryTarget, field QueryField) (QueryFieldSpec, bool) {
	switch target {
	case QueryTargetSeries:
		spec, ok := seriesFieldSpecs[field]
		return spec, ok
	case QueryTargetVolume:
		spec, ok := volumeFieldSpecs[field]
		return spec, ok
	default:
		return QueryFieldSpec{}, false
	}
}

// ParseQueryTimestamp strictly parses a UTC RFC3339 or RFC3339Nano timestamp string.
// Non-UTC offsets (e.g. "+02:00", "-05:00") and invalid/non-UTF-8 strings are rejected.
func ParseQueryTimestamp(s string) (time.Time, error) {
	if s == "" || !utf8.ValidString(s) || strings.ContainsRune(s, '\x00') {
		return time.Time{}, invalidQuery("invalid timestamp")
	}
	if !strings.HasSuffix(s, "Z") && !strings.HasSuffix(s, "+00:00") && !strings.HasSuffix(s, "-00:00") {
		return time.Time{}, invalidQuery("timestamp %q must be UTC RFC3339", s)
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, invalidQuery("invalid UTC RFC3339 timestamp %q", s)
	}
	_, offset := t.Zone()
	if offset != 0 {
		return time.Time{}, invalidQuery("timestamp %q must have UTC offset", s)
	}
	return t.UTC(), nil
}

// ParseQueryDate strictly parses an ISO-8601 calendar date in YYYY-MM-DD format.
func ParseQueryDate(s string) (time.Time, error) {
	if len(s) != 10 || !utf8.ValidString(s) {
		return time.Time{}, invalidQuery("date %q must be YYYY-MM-DD", s)
	}
	if s[4] != '-' || s[7] != '-' {
		return time.Time{}, invalidQuery("date %q must be YYYY-MM-DD", s)
	}
	t, err := time.Parse("2006-01-02", s)
	if err != nil {
		return time.Time{}, invalidQuery("invalid date %q", s)
	}
	if t.Format("2006-01-02") != s {
		return time.Time{}, invalidQuery("invalid date %q", s)
	}
	return t.UTC(), nil
}

// ValidateFilterExpr iteratively validates shape, target capabilities, operand types,
// UTF-8/NUL hygiene, and resource budgets (depth, nodes, value elements, value bytes).
// Nil root represents no extra filter and is valid for any supported target.
func ValidateFilterExpr(target QueryTarget, root *FilterExpr) error {
	if !target.IsValid() {
		return invalidQuery("unsupported query target %q", target)
	}
	if root == nil {
		return nil
	}

	type frame struct {
		node  *FilterExpr
		depth int
	}

	stack := []frame{{node: root, depth: 1}}
	var nodes, valueElems int
	var valueBytes int64

	for len(stack) > 0 {
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if top.node == nil {
			return invalidQuery("filter expression contains nil node")
		}
		if top.depth > MaxQueryDepth {
			return invalidQuery("filter expression exceeds max depth %d", MaxQueryDepth)
		}
		nodes++
		if nodes > MaxQueryNodes {
			return invalidQuery("filter expression exceeds max nodes %d", MaxQueryNodes)
		}

		children, elems, nbytes, err := validateFilterNode(target, top.node, top.depth)
		if err != nil {
			return err
		}
		valueElems += elems
		if valueElems > MaxQueryValueElements {
			return invalidQuery("filter expression exceeds max value elements %d", MaxQueryValueElements)
		}
		valueBytes += nbytes
		if valueBytes > MaxQueryValueBytes {
			return invalidQuery("filter expression exceeds max value bytes %d", MaxQueryValueBytes)
		}
		for _, ch := range children {
			stack = append(stack, frame{node: ch, depth: top.depth + 1})
		}
	}
	return nil
}

func validateFilterNode(target QueryTarget, n *FilterExpr, depth int) (next []*FilterExpr, elems int, nbytes int64, err error) {
	switch n.Kind {
	case FilterExprAnd, FilterExprOr:
		if len(n.Children) == 0 {
			return nil, 0, 0, invalidQuery("%s expression requires at least one child", n.Kind)
		}
		if n.Not != nil || n.Leaf != nil {
			return nil, 0, 0, invalidQuery("%s expression must not set Not or Leaf", n.Kind)
		}
		if depth == MaxQueryDepth {
			return nil, 0, 0, invalidQuery("filter expression exceeds max depth %d", MaxQueryDepth)
		}
		// Return children reversed so stack pops left-to-right.
		rev := make([]*FilterExpr, len(n.Children))
		for i := range n.Children {
			child := n.Children[len(n.Children)-1-i]
			if child == nil {
				return nil, 0, 0, invalidQuery("%s expression contains nil child at index %d", n.Kind, len(n.Children)-1-i)
			}
			rev[i] = child
		}
		return rev, 0, 0, nil
	case FilterExprNot:
		if n.Not == nil {
			return nil, 0, 0, invalidQuery("not expression requires a child")
		}
		if len(n.Children) != 0 || n.Leaf != nil {
			return nil, 0, 0, invalidQuery("not expression must not set Children or Leaf")
		}
		if depth == MaxQueryDepth {
			return nil, 0, 0, invalidQuery("filter expression exceeds max depth %d", MaxQueryDepth)
		}
		return []*FilterExpr{n.Not}, 0, 0, nil
	case FilterExprLeaf:
		if n.Leaf == nil {
			return nil, 0, 0, invalidQuery("leaf expression requires a Leaf payload")
		}
		if len(n.Children) != 0 || n.Not != nil {
			return nil, 0, 0, invalidQuery("leaf expression must not set Children or Not")
		}
		el, nb, leafErr := validateFilterLeaf(target, n.Leaf)
		return nil, el, nb, leafErr
	default:
		return nil, 0, 0, invalidQuery("unknown filter expression kind %q", n.Kind)
	}
}

func validateFilterLeaf(target QueryTarget, leaf *FilterLeaf) (elems int, nbytes int64, err error) {
	spec, ok := LookupQueryFieldSpec(target, leaf.Field)
	if !ok {
		return 0, 0, invalidQuery("field %q is not supported for target %q", leaf.Field, target)
	}
	if !spec.AllowsOp(leaf.Op) {
		return 0, 0, invalidQuery("operator %q is not supported for field %q on target %q", leaf.Op, leaf.Field, target)
	}

	v := leaf.Value
	if err := checkNoExtraFilterValueFields(v); err != nil {
		return 0, 0, err
	}

	switch leaf.Op {
	case OpIsNull, OpIsNotNull:
		if v.Kind != ValueNone {
			return 0, 0, invalidQuery("operator %q for field %q expects no value", leaf.Op, leaf.Field)
		}
		return 0, 0, nil
	case OpIn, OpNotIn:
		if spec.ListKind == ValueNone || v.Kind != spec.ListKind {
			return 0, 0, invalidQuery("operator %q for field %q expects list kind %d, got %d", leaf.Op, leaf.Field, spec.ListKind, v.Kind)
		}
		return validateFilterValue(leaf.Field, v)
	case OpContains, OpStartsWith:
		if v.Kind != ValueString {
			return 0, 0, invalidQuery("operator %q for field %q expects string value", leaf.Op, leaf.Field)
		}
		return validateFilterValue(leaf.Field, v)
	default:
		if v.Kind != spec.ScalarKind {
			return 0, 0, invalidQuery("operator %q for field %q expects value kind %d, got %d", leaf.Op, leaf.Field, spec.ScalarKind, v.Kind)
		}
		return validateFilterValue(leaf.Field, v)
	}
}

func checkNoExtraFilterValueFields(v FilterValue) error {
	populated := []struct {
		kind FilterValueKind
		set  bool
		name string
	}{
		{ValueID, v.ID != "", "ID"},
		{ValueIDList, len(v.IDs) > 0, "IDs"},
		{ValueString, v.String != "", "String"},
		{ValueStringList, len(v.Strings) > 0, "Strings"},
		{ValueBool, v.Bool, "Bool"},
		{ValueInt, v.Int != 0, "Int"},
		{ValueFloat, v.Float != 0, "Float"},
		{ValueTimestamp, v.Timestamp != "", "Timestamp"},
		{ValueDate, v.Date != "", "Date"},
		{ValueSeriesStatus, v.SeriesStatus != "", "SeriesStatus"},
		{ValueSeriesStatusList, len(v.SeriesStatuses) > 0, "SeriesStatuses"},
		{ValueVolumeKind, v.VolumeKind != "", "VolumeKind"},
		{ValueVolumeKindList, len(v.VolumeKinds) > 0, "VolumeKinds"},
		{ValueReadStatus, v.ReadStatus != "", "ReadStatus"},
		{ValueReadStatusList, len(v.ReadStatuses) > 0, "ReadStatuses"},
		{ValueCredit, v.Credit.PersonID != "" || v.Credit.Role != nil, "Credit"},
		{ValueCreditList, len(v.Credits) > 0, "Credits"},
	}
	for _, f := range populated {
		if f.set && v.Kind != f.kind {
			return invalidQuery("unexpected %s payload for value kind %d", f.name, v.Kind)
		}
	}
	return nil
}

func validateFilterValue(field QueryField, v FilterValue) (int, int64, error) {
	switch v.Kind {
	case ValueID:
		return 1, int64(len(v.ID)), validateOpaqueID(field, v.ID)
	case ValueIDList:
		return validateSlice(field, v.IDs, validateOpaqueID)
	case ValueString:
		return 1, int64(len(v.String)), validateQueryString(field, v.String)
	case ValueStringList:
		return validateSlice(field, v.Strings, validateQueryString)
	case ValueBool:
		return 1, 0, nil
	case ValueInt:
		if v.Int < math.MinInt32 || v.Int > math.MaxInt32 {
			return 0, 0, invalidQuery("field %q integer %d out of int32 range", field, v.Int)
		}
		return 1, 0, nil
	case ValueFloat:
		if math.IsNaN(v.Float) || math.IsInf(v.Float, 0) {
			return 0, 0, invalidQuery("field %q float value must be finite", field)
		}
		return 1, 0, nil
	case ValueTimestamp:
		_, err := ParseQueryTimestamp(v.Timestamp)
		return 1, int64(len(v.Timestamp)), wrapFieldQueryErr(field, err)
	case ValueDate:
		_, err := ParseQueryDate(v.Date)
		return 1, int64(len(v.Date)), wrapFieldQueryErr(field, err)
	case ValueSeriesStatus:
		return 1, int64(len(v.SeriesStatus)), validateSeriesStatus(v.SeriesStatus)
	case ValueSeriesStatusList:
		return validateEnumSlice(field, v.SeriesStatuses, validateSeriesStatus)
	case ValueVolumeKind:
		return 1, int64(len(v.VolumeKind)), validateVolumeKind(v.VolumeKind)
	case ValueVolumeKindList:
		return validateEnumSlice(field, v.VolumeKinds, validateVolumeKind)
	case ValueReadStatus:
		return 1, int64(len(v.ReadStatus)), validateReadStatus(v.ReadStatus)
	case ValueReadStatusList:
		return validateEnumSlice(field, v.ReadStatuses, validateReadStatus)
	case ValueCredit:
		nb, err := validateCreditValue(field, v.Credit)
		return 1, nb, err
	case ValueCreditList:
		return validateCreditSlice(field, v.Credits)
	default:
		return 0, 0, invalidQuery("unsupported value kind %d for field %q", v.Kind, field)
	}
}

func wrapFieldQueryErr(field QueryField, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: field %q: %v", ErrInvalidQuery, field, err)
}

func validateSlice(field QueryField, items []string, check func(QueryField, string) error) (int, int64, error) {
	if len(items) == 0 {
		return 0, 0, invalidQuery("field %q list value must not be empty", field)
	}
	var total int64
	for _, s := range items {
		if err := check(field, s); err != nil {
			return 0, 0, err
		}
		total += int64(len(s))
	}
	return len(items), total, nil
}

func validateEnumSlice[T ~string](field QueryField, items []T, check func(T) error) (int, int64, error) {
	if len(items) == 0 {
		return 0, 0, invalidQuery("field %q list value must not be empty", field)
	}
	var total int64
	for _, item := range items {
		if err := check(item); err != nil {
			return 0, 0, err
		}
		total += int64(len(item))
	}
	return len(items), total, nil
}

func validateSeriesStatus(st SeriesStatus) error {
	if !isValidSeriesStatus(st) {
		return invalidQuery("invalid series status %q", st)
	}
	return nil
}

func validateVolumeKind(k VolumeKind) error {
	if !k.IsValid() {
		return invalidQuery("invalid volume kind %q", k)
	}
	return nil
}

func validateReadStatus(st ReadStatus) error {
	if !st.IsValid() {
		return invalidQuery("invalid read status %q", st)
	}
	return nil
}

func validateCreditSlice(field QueryField, items []FilterCredit) (int, int64, error) {
	if len(items) == 0 {
		return 0, 0, invalidQuery("field %q credit list must not be empty", field)
	}
	var total int64
	for _, c := range items {
		nb, err := validateCreditValue(field, c)
		if err != nil {
			return 0, 0, err
		}
		total += nb
	}
	return len(items), total, nil
}

func validateCreditValue(field QueryField, c FilterCredit) (int64, error) {
	if err := validateOpaqueID(field, c.PersonID); err != nil {
		return 0, err
	}
	total := int64(len(c.PersonID))
	if c.Role != nil {
		if !c.Role.IsValid() {
			return 0, invalidQuery("invalid credit role %q", *c.Role)
		}
		total += int64(len(*c.Role))
	}
	return total, nil
}

func validateOpaqueID(field QueryField, id string) error {
	if err := validateQueryString(field, id); err != nil {
		return err
	}
	if strings.TrimSpace(id) == "" {
		return invalidQuery("field %q id must not be blank", field)
	}
	return nil
}

func validateQueryString(field QueryField, s string) error {
	if !utf8.ValidString(s) {
		return invalidQuery("field %q string must be valid UTF-8", field)
	}
	if strings.ContainsRune(s, '\x00') {
		return invalidQuery("field %q string must not contain NUL byte", field)
	}
	return nil
}

func invalidQuery(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalidQuery}, args...)...)
}
