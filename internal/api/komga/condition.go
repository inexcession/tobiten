package komga

import (
	"encoding/json"
	"net/url"
	"strconv"
	"strings"

	"github.com/inexcession/tobiten/internal/app"
)

const (
	defaultKomgaPageSize = 20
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
func extractCondition(raw json.RawMessage) parsedCondition {
	var out parsedCondition
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return out
	}
	var node map[string]json.RawMessage
	if err := json.Unmarshal(raw, &node); err != nil {
		return out
	}
	walkCondition(node, &out)
	return out
}

func walkCondition(node map[string]json.RawMessage, out *parsedCondition) {
	if len(node) == 0 {
		return
	}

	// Tagged form: {"type": "allOf"|"anyOf", "conditions": [...]} or {"type": "libraryId"|"deleted", "operator": ...}
	if typeRaw, hasType := node["type"]; hasType {
		var kind string
		if err := json.Unmarshal(typeRaw, &kind); err == nil {
			switch kind {
			case "allOf", "anyOf":
				walkConditionSlice(node["conditions"], out)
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

	// Untagged form (sent by Keiyoushi Komga extension, Aidoku, Komelia).
	if raw, ok := node["allOf"]; ok {
		walkConditionSlice(raw, out)
	}
	if raw, ok := node["anyOf"]; ok {
		walkConditionSlice(raw, out)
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
}

func walkConditionSlice(raw json.RawMessage, out *parsedCondition) {
	if len(raw) == 0 {
		return
	}
	var children []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &children); err != nil {
		return
	}
	for _, child := range children {
		walkCondition(child, out)
	}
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
	unpaged bool
	zero    bool
}

func parseKomgaPaging(vals url.Values) komgaPaging {
	p := komgaPaging{
		page: 0,
		size: defaultKomgaPageSize,
	}
	if raw := strings.TrimSpace(vals.Get("unpaged")); strings.EqualFold(raw, "true") {
		p.unpaged = true
		p.page = 0
		p.size = app.MaxLibraryPageLimit
		return p
	}
	if raw := strings.TrimSpace(vals.Get("page")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			p.page = n
		}
	}
	if raw := strings.TrimSpace(vals.Get("size")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			if n == 0 {
				p.size = 0
				p.zero = true
			} else {
				p.size = min(n, app.MaxLibraryPageLimit)
			}
		}
	}
	return p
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
