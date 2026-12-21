package komga

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/inexcession/tobiten/internal/api"
	"github.com/inexcession/tobiten/internal/api/middleware"
	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/config"
)

const (
	opdsCatalogPath      = "/komga/opds/v1.2/catalog"
	opdsLibrariesPath    = "/komga/opds/v1.2/libraries"
	opdsSeriesPath       = "/komga/opds/v1.2/series"
	opdsLatestSeriesPath = "/komga/opds/v1.2/series/latest"

	opdsAuthorName = "Komga"
	opdsAuthorURI  = "https://github.com/gotson/komga"

	opdsContentTypeNavigation  = "application/atom+xml; profile=opds-catalog; kind=navigation; charset=utf-8"
	opdsContentTypeAcquisition = "application/atom+xml; profile=opds-catalog; kind=acquisition; charset=utf-8"

	opdsLinkTypeNavigation  = "application/atom+xml;profile=opds-catalog;kind=navigation;type=feed"
	opdsLinkTypeAcquisition = "application/atom+xml;profile=opds-catalog;kind=acquisition;type=feed"

	opdsRelSubsection  = "subsection"
	opdsRelAcquisition = "http://opds-spec.org/acquisition"
	opdsRelImage       = "http://opds-spec.org/image"
	opdsRelThumbnail   = "http://opds-spec.org/image/thumbnail"
)

var defaultURLBuilder = api.MustNewURLBuilder(config.DefaultBaseURL)

type opdsFeed struct {
	XMLName xml.Name    `xml:"http://www.w3.org/2005/Atom feed"`
	ID      string      `xml:"id"`
	Title   string      `xml:"title"`
	Updated string      `xml:"updated"`
	Author  opdsAuthor  `xml:"author"`
	Links   []opdsLink  `xml:"link"`
	Entries []opdsEntry `xml:"entry"`
}

type opdsAuthor struct {
	Name string `xml:"name"`
	URI  string `xml:"uri,omitempty"`
}

type opdsLink struct {
	Rel    string `xml:"rel,attr"`
	Href   string `xml:"href,attr"`
	Type   string `xml:"type,attr,omitempty"`
	Title  string `xml:"title,attr,omitempty"`
	Length int64  `xml:"length,attr,omitempty"`
}

type opdsContent struct {
	Type string `xml:"type,attr"`
	Body string `xml:",chardata"`
}

type opdsEntry struct {
	ID      string       `xml:"id"`
	Title   string       `xml:"title"`
	Updated string       `xml:"updated"`
	Summary string       `xml:"summary,omitempty"`
	Content *opdsContent `xml:"content,omitempty"`
	Links   []opdsLink   `xml:"link"`
}

type opdsPaging struct {
	page         int
	size         int
	offset       int
	explicitSize bool
}

func (m *Module) urlBuilderForRequest(r *http.Request) *api.URLBuilder {
	if ub := api.URLBuilderFromRequest(r); ub != nil {
		return ub
	}
	if m.urlBuilder != nil {
		return m.urlBuilder
	}
	return defaultURLBuilder
}

// sanitizeXMLText strips malformed UTF-8 byte sequences and characters disallowed
// by XML 1.0 §2.2 (controls other than HT/LF/CR, DEL, C1 controls, surrogates, and
// noncharacters U+FFFE/U+FFFF) before encoding/xml marshals and escapes text.
func sanitizeXMLText(s string) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		i += size
		if r == utf8.RuneError && size == 1 {
			continue
		}
		if isValidXMLChar(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func isValidXMLChar(r rune) bool {
	switch {
	case r == 0x09 || r == 0x0A || r == 0x0D:
		return true
	case r >= 0x20 && r <= 0x7E:
		return true
	case r >= 0xA0 && r <= 0xD7FF:
		return true
	case r >= 0xE000 && r <= 0xFFFD:
		return true
	case r >= 0x10000 && r <= 0x10FFFF:
		return true
	default:
		return false
	}
}

func parseOPDSPaging(vals url.Values) (opdsPaging, error) {
	pg := opdsPaging{
		page: 0,
		size: defaultKomgaPageSize,
	}
	if raw := strings.TrimSpace(vals.Get("page")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			if errors.Is(err, strconv.ErrRange) && !strings.HasPrefix(raw, "-") {
				return opdsPaging{}, fmt.Errorf("%w: page out of range", app.ErrInvalidInput)
			}
		} else if n >= 0 {
			pg.page = n
		}
	}
	if raw := strings.TrimSpace(vals.Get("size")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			if errors.Is(err, strconv.ErrRange) && !strings.HasPrefix(raw, "-") {
				pg.size = app.MaxLibraryPageLimit
				pg.explicitSize = true
			}
		} else if n > 0 {
			pg.size = min(n, app.MaxLibraryPageLimit)
			pg.explicitSize = true
		}
	}
	if int64(pg.page) > int64(math.MaxInt32)/int64(pg.size) {
		return opdsPaging{}, fmt.Errorf("%w: page offset out of range", app.ErrInvalidInput)
	}
	pg.offset = pg.page * pg.size
	return pg, nil
}

func opdsPageURL(ub *api.URLBuilder, path string, pg opdsPaging, page int, search string) string {
	q := url.Values{}
	if page > 0 {
		q.Set("page", strconv.Itoa(page))
	}
	if pg.explicitSize {
		q.Set("size", strconv.Itoa(pg.size))
	}
	if search != "" {
		q.Set("search", search)
	}
	return ub.URLWithQuery(path, q)
}

func opdsPagedLinks(ub *api.URLBuilder, path, feedType, upPath string, pg opdsPaging, itemCount int, totalCount int64, search string) []opdsLink {
	links := []opdsLink{
		{
			Rel:  "self",
			Href: opdsPageURL(ub, path, pg, pg.page, search),
			Type: feedType,
		},
		{
			Rel:  "start",
			Href: ub.URL(opdsCatalogPath),
			Type: opdsLinkTypeNavigation,
		},
	}
	if upPath != "" {
		links = append(links, opdsLink{
			Rel:  "up",
			Href: ub.URL(upPath),
			Type: opdsLinkTypeNavigation,
		})
	}
	if pg.page > 0 {
		prevPage := pg.page - 1
		if totalCount == 0 {
			prevPage = 0
		} else if int64(pg.offset) >= totalCount {
			prevPage = int((totalCount - 1) / int64(pg.size))
		}
		links = append(links, opdsLink{
			Rel:  "previous",
			Href: opdsPageURL(ub, path, pg, prevPage, search),
			Type: feedType,
		})
	}
	if int64(pg.offset)+int64(itemCount) < totalCount {
		links = append(links, opdsLink{
			Rel:  "next",
			Href: opdsPageURL(ub, path, pg, pg.page+1, search),
			Type: feedType,
		})
	}
	return links
}

func newOPDSFeed(id, title string, updated time.Time, links []opdsLink, entries []opdsEntry) opdsFeed {
	return opdsFeed{
		ID:      sanitizeXMLText(id),
		Title:   sanitizeXMLText(title),
		Updated: formatTimestamp(updated),
		Author: opdsAuthor{
			Name: opdsAuthorName,
			URI:  opdsAuthorURI,
		},
		Links:   links,
		Entries: entries,
	}
}

func writeOPDSXML(w http.ResponseWriter, r *http.Request, contentType string, feed opdsFeed) {
	var buf bytes.Buffer
	buf.WriteString(xml.Header)
	enc := xml.NewEncoder(&buf)
	if err := enc.Encode(feed); err != nil {
		writeJSON(w, r, http.StatusInternalServerError, map[string]string{"error": "failed to encode opds feed"})
		return
	}
	buf.WriteByte('\n')

	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Length", strconv.Itoa(buf.Len()))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(buf.Bytes())
	}
}

func (m *Module) handleOPDSCatalog(w http.ResponseWriter, r *http.Request) {
	if _, _, ok := m.prepareRead(w, r); !ok {
		return
	}
	ub := m.urlBuilderForRequest(r)
	now := time.Now().UTC()
	catalogURL := ub.URL(opdsCatalogPath)
	links := []opdsLink{
		{Rel: "self", Href: catalogURL, Type: opdsLinkTypeNavigation},
		{Rel: "start", Href: catalogURL, Type: opdsLinkTypeNavigation},
	}
	entries := []opdsEntry{
		opdsNavEntry("allSeries", "All series", "Browse all series", now, ub.URL(opdsSeriesPath)),
		opdsNavEntry("latestSeries", "Latest series", "Browse recently updated series", now, ub.URL(opdsLatestSeriesPath)),
		opdsNavEntry("allLibraries", "All libraries", "Browse libraries", now, ub.URL(opdsLibrariesPath)),
	}
	feed := newOPDSFeed("root", "Komga OPDS catalog", now, links, entries)
	writeOPDSXML(w, r, opdsContentTypeNavigation, feed)
}

func opdsNavEntry(id, title, content string, updated time.Time, href string) opdsEntry {
	return opdsEntry{
		ID:      sanitizeXMLText(id),
		Title:   sanitizeXMLText(title),
		Updated: formatTimestamp(updated),
		Content: &opdsContent{
			Type: "text",
			Body: sanitizeXMLText(content),
		},
		Links: []opdsLink{
			{
				Rel:  opdsRelSubsection,
				Href: href,
				Type: opdsLinkTypeNavigation,
			},
		},
	}
}

func (m *Module) handleOPDSLibraries(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareRead(w, r)
	if !ok {
		return
	}
	pg, err := parseOPDSPaging(parseRawQuery(r))
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	page, err := svc.ListLibraries(r.Context(), p, app.LibraryFilter{
		Limit:  pg.size,
		Offset: pg.offset,
	})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}

	ub := m.urlBuilderForRequest(r)
	updated := time.Now().UTC()
	entries := make([]opdsEntry, 0, len(page.Items))
	for _, lib := range page.Items {
		title := sanitizeXMLText(lib.Name)
		if title == "" {
			title = sanitizeXMLText(lib.ID)
		}
		if lib.CreatedAt.After(updated) || len(entries) == 0 {
			updated = lib.CreatedAt
		}
		href := ub.URL(opdsLibrariesPath + "/" + url.PathEscape(lib.ID))
		entries = append(entries, opdsNavEntry(lib.ID, title, title, lib.CreatedAt, href))
	}
	links := opdsPagedLinks(ub, opdsLibrariesPath, opdsLinkTypeNavigation, opdsCatalogPath, pg, len(page.Items), page.TotalCount, "")
	feed := newOPDSFeed("allLibraries", "All libraries", updated, links, entries)
	writeOPDSXML(w, r, opdsContentTypeNavigation, feed)
}

func (m *Module) handleOPDSLibrarySeries(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareRead(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	pg, err := parseOPDSPaging(parseRawQuery(r))
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	lib, err := svc.GetLibrary(r.Context(), p, id)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	page, err := svc.ListSeries(r.Context(), p, app.SeriesFilter{
		LibraryIDs: []string{lib.ID},
		Sort:       []app.SortField{{Field: "title_sort", Desc: false}},
		Limit:      pg.size,
		Offset:     pg.offset,
	})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}

	ub := m.urlBuilderForRequest(r)
	path := opdsLibrariesPath + "/" + url.PathEscape(lib.ID)
	title := sanitizeXMLText(lib.Name)
	if title == "" {
		title = sanitizeXMLText(lib.ID)
	}
	entries, updated := buildOPDSSeriesEntries(ub, page.Items)
	links := opdsPagedLinks(ub, path, opdsLinkTypeNavigation, opdsLibrariesPath, pg, len(page.Items), page.TotalCount, "")
	feed := newOPDSFeed(lib.ID, title, updated, links, entries)
	writeOPDSXML(w, r, opdsContentTypeNavigation, feed)
}

func (m *Module) handleOPDSSeries(w http.ResponseWriter, r *http.Request) {
	m.serveOPDSSeriesFeed(w, r, opdsSeriesPath, "allSeries", "All series", []app.SortField{{Field: "title_sort", Desc: false}}, true)
}

func (m *Module) handleOPDSLatestSeries(w http.ResponseWriter, r *http.Request) {
	m.serveOPDSSeriesFeed(w, r, opdsLatestSeriesPath, "latestSeries", "Latest series", []app.SortField{{Field: "updated_at", Desc: true}}, false)
}

func (m *Module) serveOPDSSeriesFeed(
	w http.ResponseWriter,
	r *http.Request,
	path, feedID, feedTitle string,
	sortFields []app.SortField,
	allowSearch bool,
) {
	p, svc, ok := m.prepareRead(w, r)
	if !ok {
		return
	}
	vals := parseRawQuery(r)
	pg, err := parseOPDSPaging(vals)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	rawSearch := ""
	filterSearch := ""
	if allowSearch {
		rawSearch = vals.Get("search")
		filterSearch = unescapeLuceneSearch(rawSearch)
	}
	page, err := svc.ListSeries(r.Context(), p, app.SeriesFilter{
		Search: filterSearch,
		Sort:   sortFields,
		Limit:  pg.size,
		Offset: pg.offset,
	})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}

	ub := m.urlBuilderForRequest(r)
	entries, updated := buildOPDSSeriesEntries(ub, page.Items)
	links := opdsPagedLinks(ub, path, opdsLinkTypeNavigation, opdsCatalogPath, pg, len(page.Items), page.TotalCount, rawSearch)
	feed := newOPDSFeed(feedID, feedTitle, updated, links, entries)
	writeOPDSXML(w, r, opdsContentTypeNavigation, feed)
}

func buildOPDSSeriesEntries(ub *api.URLBuilder, items []app.Series) ([]opdsEntry, time.Time) {
	updated := time.Now().UTC()
	entries := make([]opdsEntry, 0, len(items))
	for i, ser := range items {
		if i == 0 || ser.UpdatedAt.After(updated) {
			updated = ser.UpdatedAt
		}
		title := sanitizeXMLText(ser.Title)
		if title == "" {
			title = sanitizeXMLText(ser.ID)
		}
		summary := sanitizeXMLText(derefString(ser.Summary))
		contentBody := summary
		if contentBody == "" {
			contentBody = title
		}
		escapedID := url.PathEscape(ser.ID)
		thumbURL := ub.URL("/komga/api/v1/series/" + escapedID + "/thumbnail")
		entries = append(entries, opdsEntry{
			ID:      sanitizeXMLText(ser.ID),
			Title:   title,
			Updated: formatTimestamp(ser.UpdatedAt),
			Content: &opdsContent{
				Type: "text",
				Body: contentBody,
			},
			Links: []opdsLink{
				{Rel: opdsRelImage, Href: thumbURL, Type: "image/jpeg"},
				{Rel: opdsRelThumbnail, Href: thumbURL, Type: "image/jpeg"},
				{Rel: opdsRelSubsection, Href: ub.URL(opdsSeriesPath + "/" + escapedID), Type: opdsLinkTypeAcquisition},
			},
		})
	}
	return entries, updated
}

func (m *Module) handleOPDSSeriesBooks(w http.ResponseWriter, r *http.Request) {
	p, svc, ok := m.prepareRead(w, r)
	if !ok {
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, r, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	pg, err := parseOPDSPaging(parseRawQuery(r))
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	ser, err := svc.GetSeries(r.Context(), p, id)
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}
	page, err := svc.ListVolumes(r.Context(), p, app.VolumeFilter{
		SeriesID:              ser.ID,
		PrimaryMembershipOnly: true,
		ExcludeMissing:        true,
		ExcludeRestrictedOnly: true,
		Sort:                  []app.SortField{{Field: "number_sort", Desc: false}},
		Limit:                 pg.size,
		Offset:                pg.offset,
	})
	if err != nil {
		middleware.WriteAppError(w, r, err)
		return
	}

	ub := m.urlBuilderForRequest(r)
	seriesTitle := sanitizeXMLText(ser.Title)
	if seriesTitle == "" {
		seriesTitle = sanitizeXMLText(ser.ID)
	}
	entries := make([]opdsEntry, 0, len(page.Items))
	updated := ser.UpdatedAt
	for _, v := range page.Items {
		if v.UpdatedAt.After(updated) {
			updated = v.UpdatedAt
		}
		entries = append(entries, buildOPDSBookEntry(ub, v, seriesTitle))
	}
	path := opdsSeriesPath + "/" + url.PathEscape(ser.ID)
	links := opdsPagedLinks(ub, path, opdsLinkTypeAcquisition, opdsSeriesPath, pg, len(page.Items), page.TotalCount, "")
	feed := newOPDSFeed(ser.ID, seriesTitle, updated, links, entries)
	writeOPDSXML(w, r, opdsContentTypeAcquisition, feed)
}

func buildOPDSBookEntry(ub *api.URLBuilder, v app.Volume, seriesTitle string) opdsEntry {
	title := opdsBookTitle(v, seriesTitle)
	fileName := opdsBookFileName(v, title)
	escapedID := url.PathEscape(v.ID)
	thumbURL := ub.URL("/komga/api/v1/books/" + escapedID + "/thumbnail")
	fileURL := ub.URL("/komga/api/v1/books/" + escapedID + "/file/" + url.PathEscape(fileName))
	acqLink := opdsLink{
		Rel:   opdsRelAcquisition,
		Href:  fileURL,
		Type:  formatMediaType(v.SelectedAssetFormat),
		Title: fileName,
	}
	if v.SelectedAssetFileSize > 0 {
		acqLink.Length = v.SelectedAssetFileSize
	}
	return opdsEntry{
		ID:      sanitizeXMLText(v.ID),
		Title:   title,
		Updated: formatTimestamp(v.UpdatedAt),
		Summary: sanitizeXMLText(derefString(v.Summary)),
		Links: []opdsLink{
			{Rel: opdsRelImage, Href: thumbURL, Type: "image/jpeg"},
			{Rel: opdsRelThumbnail, Href: thumbURL, Type: "image/jpeg"},
			acqLink,
		},
	}
}

func opdsBookTitle(v app.Volume, seriesTitle string) string {
	if title := strings.TrimSpace(sanitizeXMLText(v.Title)); title != "" {
		return title
	}
	if name := sanitizePresentationFileName(sanitizeXMLText(v.SelectedAssetName)); name != "" {
		name = strings.TrimSuffix(name, ".cbz")
		name = strings.TrimSuffix(name, ".CBZ")
		if trimmed := strings.TrimSpace(name); trimmed != "" {
			return trimmed
		}
	}
	numLabel := "1"
	if v.Number != nil {
		numLabel = formatNumberLabel(*v.Number)
	} else if v.NumberSort != 0 {
		numLabel = formatNumberLabel(v.NumberSort)
	}
	if seriesTitle != "" {
		return sanitizeXMLText(fmt.Sprintf("%s %s", seriesTitle, numLabel))
	}
	if id := sanitizeXMLText(v.ID); id != "" {
		return id
	}
	return fmt.Sprintf("Book %s", numLabel)
}

func opdsBookFileName(v app.Volume, title string) string {
	if name := sanitizePresentationFileName(sanitizeXMLText(v.SelectedAssetName)); name != "" {
		return name
	}
	ext := opdsBookFileExt(v.SelectedAssetFormat)
	if fallback := sanitizePresentationFileName(title); fallback != "" {
		if !strings.HasSuffix(strings.ToLower(fallback), ext) {
			return fallback + ext
		}
		return fallback
	}
	return sanitizePresentationFileName(sanitizeXMLText(v.ID)) + ext
}

func opdsBookFileExt(format string) string {
	switch strings.ToUpper(strings.TrimSpace(format)) {
	case "CBR", "RAR":
		return ".cbr"
	case "CB7", "7Z":
		return ".cb7"
	case "EPUB":
		return ".epub"
	case "PDF":
		return ".pdf"
	default:
		return ".cbz"
	}
}
