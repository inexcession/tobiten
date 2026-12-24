package komga

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"

	"github.com/inexcession/tobiten/internal/app"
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

type parsedCondition struct {
	libraryIDs []string
	deleted    *bool
}

// extractCondition parses both untagged (Keiyoushi Komga extension) and tagged
// condition trees (KOMGA-ADAPTER §2). Unknown operators and fields are ignored
// per ADR-0020 §4 so future client additions never break browsing.
func extractCondition(raw json.RawMessage) (parsedCondition, error) {
	var out parsedCondition
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return out, nil
	}
	node := decodeCondition(raw)
	if node == nil {
		return out, nil
	}
	budget := maxConditionNodes
	if !walkCondition(node, &out, 1, &budget) {
		return parsedCondition{}, fmt.Errorf("%w: condition traversal limit exceeded", app.ErrInvalidInput)
	}
	return out, nil
}

func decodeCondition(raw json.RawMessage) map[string]json.RawMessage {
	var node map[string]json.RawMessage
	if json.Unmarshal(raw, &node) != nil {
		return nil
	}
	return node
}

// Each recursive call consumes a node and checks depth before visiting children.
func walkCondition(node map[string]json.RawMessage, out *parsedCondition, depth int, budget *int) bool {
	if depth > maxConditionDepth || *budget == 0 {
		return false
	}
	*budget--
	if len(node) == 0 {
		return true
	}

	if !walkTaggedCondition(node, out, depth, budget) {
		return false
	}

	// Untagged form (sent by Keiyoushi Komga extension, Aidoku, Komelia).
	if raw, ok := node["allOf"]; ok {
		if !walkConditionSlice(raw, out, depth, budget) {
			return false
		}
	}
	if raw, ok := node["anyOf"]; ok {
		if !walkConditionSlice(raw, out, depth, budget) {
			return false
		}
	}
	if raw, ok := node["libraryId"]; ok {
		if id := parseLibraryOperator(raw); id != "" {
			appendUnique(&out.libraryIDs, id)
		}
	}
	if raw, ok := node["deleted"]; ok {
		if b, ok := parseDeletedOperator(raw); ok {
			out.deleted = &b
		}
	}
	return true
}

func walkTaggedCondition(node map[string]json.RawMessage, out *parsedCondition, depth int, budget *int) bool {
	// Tagged form: {"type": "allOf"|"anyOf", "conditions": [...]} or {"type": "libraryId"|"deleted", "operator": ...}
	if typeRaw, hasType := node["type"]; hasType {
		var kind string
		if err := json.Unmarshal(typeRaw, &kind); err == nil {
			switch kind {
			case "allOf", "anyOf":
				if !walkConditionSlice(node["conditions"], out, depth, budget) {
					return false
				}
			case "libraryId":
				if id := parseOperatorStringValue(node["operator"]); id != "" {
					appendUnique(&out.libraryIDs, id)
				}
			case "deleted":
				if b, ok := parseDeletedOperator(node["operator"]); ok {
					out.deleted = &b
				}
			}
		}
	}
	return true
}

func walkConditionSlice(raw json.RawMessage, out *parsedCondition, depth int, budget *int) bool {
	if len(raw) == 0 {
		return true
	}
	var children []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &children); err != nil {
		return true
	}
	for _, child := range children {
		if !walkCondition(child, out, depth+1, budget) {
			return false
		}
	}
	return true
}

func parseLibraryOperator(raw json.RawMessage) string {
	var op struct {
		Operator string `json:"operator"`
		Value    string `json:"value"`
	}
	if err := json.Unmarshal(raw, &op); err != nil {
		return ""
	}
	if strings.EqualFold(op.Operator, "is") {
		return strings.TrimSpace(op.Value)
	}
	return ""
}

func parseOperatorStringValue(raw json.RawMessage) string {
	var op struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(raw, &op); err == nil && strings.TrimSpace(op.Value) != "" {
		return strings.TrimSpace(op.Value)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return strings.TrimSpace(s)
	}
	return ""
}

func parseDeletedOperator(raw json.RawMessage) (bool, bool) {
	var op struct {
		Operator string `json:"operator"`
		Value    *bool  `json:"value"`
	}
	if err := json.Unmarshal(raw, &op); err == nil && op.Operator != "" {
		switch strings.ToLower(op.Operator) {
		case "isfalse":
			return false, true
		case "istrue":
			return true, true
		case "is":
			if op.Value != nil {
				return *op.Value, true
			}
		}
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		switch strings.ToLower(s) {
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

func parseMediaStatusFilter(vals url.Values) (present, wantsReady, wantsUnknown bool) {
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
			}
		}
	}
	return present, wantsReady, wantsUnknown
}

// resolveBookAvailability translates Komga media_status and deleted query parameters
// into repository availability flags consistent with KOMGA-ADAPTER §4.
// It returns empty=true when the requested filter combination cannot match any M1 book.
func resolveBookAvailability(vals url.Values, deleted *bool) (bookAvailabilityFilter, bool) {
	hasMediaStatus, wantsReady, wantsUnknown := parseMediaStatusFilter(vals)
	if hasMediaStatus && !wantsReady && !wantsUnknown {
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
