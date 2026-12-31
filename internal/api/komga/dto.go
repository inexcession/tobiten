package komga

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/inexcession/tobiten/internal/app"
	"github.com/inexcession/tobiten/internal/domain"
)

// LibraryDto matches Komga /api/v1/libraries array elements while omitting host paths.
type LibraryDto struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Unavailable bool   `json:"unavailable"`
}

// SortDto matches Spring Pageable sort metadata.
type SortDto struct {
	Sorted   bool `json:"sorted"`
	Unsorted bool `json:"unsorted"`
	Empty    bool `json:"empty"`
}

// PageableDto matches Spring Pageable metadata.
type PageableDto struct {
	PageNumber int     `json:"pageNumber"`
	PageSize   int     `json:"pageSize"`
	Offset     int64   `json:"offset"`
	Paged      bool    `json:"paged"`
	Unpaged    bool    `json:"unpaged"`
	Sort       SortDto `json:"sort"`
}

// SpringPage matches the full Spring Page JSON envelope required by Komga clients (KOMGA-ADAPTER §3).
type SpringPage[T any] struct {
	Content          []T         `json:"content"`
	Pageable         PageableDto `json:"pageable"`
	TotalElements    int64       `json:"totalElements"`
	TotalPages       int64       `json:"totalPages"`
	Last             bool        `json:"last"`
	First            bool        `json:"first"`
	Number           int         `json:"number"`
	Size             int         `json:"size"`
	NumberOfElements int         `json:"numberOfElements"`
	Sort             SortDto     `json:"sort"`
	Empty            bool        `json:"empty"`
}

// AuthorDto matches Komga author credit entries.
type AuthorDto struct {
	Name string `json:"name"`
	Role string `json:"role"`
}

// SeriesMetadataDto matches Komga series metadata including required non-null strings and *Lock flags.
type SeriesMetadataDto struct {
	Status               string   `json:"status"`
	Created              string   `json:"created"`
	LastModified         string   `json:"lastModified"`
	Title                string   `json:"title"`
	TitleLock            bool     `json:"titleLock"`
	TitleSort            string   `json:"titleSort"`
	TitleSortLock        bool     `json:"titleSortLock"`
	Summary              string   `json:"summary"`
	SummaryLock          bool     `json:"summaryLock"`
	ReadingDirection     string   `json:"readingDirection"`
	ReadingDirectionLock bool     `json:"readingDirectionLock"`
	Publisher            string   `json:"publisher"`
	PublisherLock        bool     `json:"publisherLock"`
	AgeRating            *int     `json:"ageRating"`
	AgeRatingLock        bool     `json:"ageRatingLock"`
	Language             string   `json:"language"`
	LanguageLock         bool     `json:"languageLock"`
	Genres               []string `json:"genres"`
	GenresLock           bool     `json:"genresLock"`
	Tags                 []string `json:"tags"`
	TagsLock             bool     `json:"tagsLock"`
	TotalBookCount       *int     `json:"totalBookCount"`
	TotalBookCountLock   bool     `json:"totalBookCountLock"`
	SharingLabels        []string `json:"sharingLabels"`
	SharingLabelsLock    bool     `json:"sharingLabelsLock"`
	Links                []any    `json:"links"`
	LinksLock            bool     `json:"linksLock"`
	AlternateTitles      []any    `json:"alternateTitles"`
	AlternateTitlesLock  bool     `json:"alternateTitlesLock"`
}

// BookMetadataAggregationDto matches Komga series.booksMetadata.
type BookMetadataAggregationDto struct {
	Authors       []AuthorDto `json:"authors"`
	Tags          []string    `json:"tags"`
	ReleaseDate   *string     `json:"releaseDate"`
	Summary       string      `json:"summary"`
	SummaryNumber string      `json:"summaryNumber"`
	Created       string      `json:"created"`
	LastModified  string      `json:"lastModified"`
}

// SeriesDto matches Komga /api/v1/series DTOs required by Mihon, Aidoku, and Komelia.
type SeriesDto struct {
	ID                   string                     `json:"id"`
	LibraryID            string                     `json:"libraryId"`
	Name                 string                     `json:"name"`
	URL                  string                     `json:"url"`
	Created              string                     `json:"created"`
	LastModified         string                     `json:"lastModified"`
	FileLastModified     string                     `json:"fileLastModified"`
	BooksCount           int64                      `json:"booksCount"`
	BooksReadCount       int64                      `json:"booksReadCount"`
	BooksUnreadCount     int64                      `json:"booksUnreadCount"`
	BooksInProgressCount int64                      `json:"booksInProgressCount"`
	Metadata             SeriesMetadataDto          `json:"metadata"`
	BooksMetadata        BookMetadataAggregationDto `json:"booksMetadata"`
	Deleted              bool                       `json:"deleted"`
	Oneshot              bool                       `json:"oneshot"`
}

// MediaDto matches Komga book.media.
type MediaDto struct {
	Status               string `json:"status"`
	MediaType            string `json:"mediaType"`
	PagesCount           int    `json:"pagesCount"`
	Comment              string `json:"comment"`
	MediaProfile         string `json:"mediaProfile"`
	EpubDivinaCompatible bool   `json:"epubDivinaCompatible"`
}

// BookMetadataDto matches Komga book.metadata with required *Lock flags.
type BookMetadataDto struct {
	Title           string      `json:"title"`
	TitleLock       bool        `json:"titleLock"`
	Summary         string      `json:"summary"`
	SummaryLock     bool        `json:"summaryLock"`
	Number          string      `json:"number"`
	NumberLock      bool        `json:"numberLock"`
	NumberSort      float64     `json:"numberSort"`
	NumberSortLock  bool        `json:"numberSortLock"`
	ReleaseDate     *string     `json:"releaseDate"`
	ReleaseDateLock bool        `json:"releaseDateLock"`
	Authors         []AuthorDto `json:"authors"`
	AuthorsLock     bool        `json:"authorsLock"`
	Tags            []string    `json:"tags"`
	TagsLock        bool        `json:"tagsLock"`
	ISBN            string      `json:"isbn"`
	ISBNLock        bool        `json:"isbnLock"`
	Links           []any       `json:"links"`
	LinksLock       bool        `json:"linksLock"`
}

// ReadProgressDto matches Komga book.readProgress JSON shape (KOMGA-ADAPTER §6).
type ReadProgressDto struct {
	Page         int    `json:"page"`
	Completed    bool   `json:"completed"`
	ReadDate     string `json:"readDate"`
	Created      string `json:"created"`
	LastModified string `json:"lastModified"`
	DeviceID     string `json:"deviceId"`
	DeviceName   string `json:"deviceName"`
}

// ReadProgressUpdateDto matches Komga PATCH /api/v1/books/{id}/read-progress (KOMGA-ADAPTER §6).
type ReadProgressUpdateDto struct {
	Page      *int  `json:"page"`
	Completed *bool `json:"completed"`
}

// BookDto matches Komga /api/v1/books DTOs.
type BookDto struct {
	ID               string           `json:"id"`
	SeriesID         string           `json:"seriesId"`
	SeriesTitle      string           `json:"seriesTitle"`
	LibraryID        string           `json:"libraryId"`
	Name             string           `json:"name"`
	URL              string           `json:"url"`
	Number           float64          `json:"number"`
	Created          string           `json:"created"`
	LastModified     string           `json:"lastModified"`
	FileLastModified string           `json:"fileLastModified"`
	SizeBytes        int64            `json:"sizeBytes"`
	Size             string           `json:"size"`
	Media            MediaDto         `json:"media"`
	Metadata         BookMetadataDto  `json:"metadata"`
	ReadProgress     *ReadProgressDto `json:"readProgress"`
	Deleted          bool             `json:"deleted"`
	Oneshot          bool             `json:"oneshot"`
}

// CollectionDto is the Komga collection DTO (empty pages returned in M1).
type CollectionDto struct {
	ID               string   `json:"id"`
	Name             string   `json:"name"`
	Ordered          bool     `json:"ordered"`
	SeriesIDs        []string `json:"seriesIds"`
	CreatedDate      string   `json:"createdDate"`
	LastModifiedDate string   `json:"lastModifiedDate"`
	Filtered         bool     `json:"filtered"`
}

// ReadListDto is the Komga read-list DTO (empty pages returned in M1).
type ReadListDto struct {
	ID               string   `json:"id"`
	Name             string   `json:"name"`
	Summary          string   `json:"summary"`
	BookIDs          []string `json:"bookIds"`
	CreatedDate      string   `json:"createdDate"`
	LastModifiedDate string   `json:"lastModifiedDate"`
	Filtered         bool     `json:"filtered"`
}

// PageDto matches Komga /api/v1/books/{bookId}/pages array elements (KOMGA-ADAPTER §7).
type PageDto struct {
	Number    int    `json:"number"`
	FileName  string `json:"fileName"`
	MediaType string `json:"mediaType"`
	Width     *int   `json:"width"`
	Height    *int   `json:"height"`
	SizeBytes int64  `json:"sizeBytes"`
	Size      string `json:"size"`
}

// TachiyomiReadProgressV2Dto matches Komga GET /api/v2/series/{id}/read-progress/tachiyomi (KOMGA-ADAPTER §6).
type TachiyomiReadProgressV2Dto struct {
	BooksCount                   int64   `json:"booksCount"`
	BooksReadCount               int64   `json:"booksReadCount"`
	BooksUnreadCount             int64   `json:"booksUnreadCount"`
	BooksInProgressCount         int64   `json:"booksInProgressCount"`
	LastReadContinuousNumberSort float64 `json:"lastReadContinuousNumberSort"`
	MaxNumberSort                float64 `json:"maxNumberSort"`
}

// TachiyomiReadProgressUpdateV2Dto matches Komga PUT /api/v2/series/{id}/read-progress/tachiyomi (KOMGA-ADAPTER §6).
type TachiyomiReadProgressUpdateV2Dto struct {
	LastBookNumberSortRead *float64 `json:"lastBookNumberSortRead"`
}

func seriesProgressToTachiyomiV2DTO(s app.SeriesProgressSummary) TachiyomiReadProgressV2Dto {
	return TachiyomiReadProgressV2Dto{
		BooksCount:                   s.BooksCount,
		BooksReadCount:               s.BooksReadCount,
		BooksUnreadCount:             s.BooksUnreadCount,
		BooksInProgressCount:         s.BooksInProgressCount,
		LastReadContinuousNumberSort: s.LastReadContinuousNumberSort,
		MaxNumberSort:                s.MaxNumberSort,
	}
}

func pageEntryToDTO(p app.PageEntry) PageDto {
	return PageDto{
		Number:    p.Number,
		FileName:  p.FileName,
		MediaType: p.MediaType,
		Width:     p.Width,
		Height:    p.Height,
		SizeBytes: p.SizeBytes,
		Size:      formatByteSize(p.SizeBytes),
	}
}

func newSortDto(sorted bool) SortDto {
	return SortDto{
		Sorted:   sorted,
		Unsorted: !sorted,
		Empty:    !sorted,
	}
}

type springPageMeta struct {
	Pageable         PageableDto `json:"pageable"`
	TotalElements    int64       `json:"totalElements"`
	TotalPages       int64       `json:"totalPages"`
	Last             bool        `json:"last"`
	First            bool        `json:"first"`
	Number           int         `json:"number"`
	Size             int         `json:"size"`
	NumberOfElements int         `json:"numberOfElements"`
	Sort             SortDto     `json:"sort"`
	Empty            bool        `json:"empty"`
}

func newSpringPageMeta(itemCount int, totalElements int64, page, size int, unpaged, sorted bool) springPageMeta {
	sortMeta := newSortDto(sorted)

	var totalPages int64
	var offset int64
	var first, last bool
	var effectiveSize int
	var effectivePage int

	switch {
	case unpaged:
		effectivePage = 0
		effectiveSize = itemCount
		offset = 0
		if totalElements > 0 {
			totalPages = 1
		}
		first = true
		last = int64(itemCount) >= totalElements
	case size == 0:
		effectivePage = 0
		effectiveSize = 0
		offset = 0
		totalPages = 0
		first = true
		last = true
	default:
		effectivePage = page
		effectiveSize = size
		offset = int64(page) * int64(size)
		if totalElements > 0 {
			totalPages = (totalElements + int64(size) - 1) / int64(size)
		}
		first = page == 0
		last = totalPages == 0 || int64(page) >= totalPages-1
	}

	return springPageMeta{
		Pageable: PageableDto{
			PageNumber: effectivePage,
			PageSize:   effectiveSize,
			Offset:     offset,
			Paged:      !unpaged,
			Unpaged:    unpaged,
			Sort:       sortMeta,
		},
		TotalElements:    totalElements,
		TotalPages:       totalPages,
		Last:             last,
		First:            first,
		Number:           effectivePage,
		Size:             effectiveSize,
		NumberOfElements: itemCount,
		Sort:             sortMeta,
		Empty:            itemCount == 0,
	}
}

func newSpringPage[T any](content []T, totalElements int64, page, size int, unpaged, sorted bool) SpringPage[T] {
	if content == nil {
		content = []T{}
	}
	m := newSpringPageMeta(len(content), totalElements, page, size, unpaged, sorted)
	return SpringPage[T]{
		Content:          content,
		Pageable:         m.Pageable,
		TotalElements:    m.TotalElements,
		TotalPages:       m.TotalPages,
		Last:             m.Last,
		First:            m.First,
		Number:           m.Number,
		Size:             m.Size,
		NumberOfElements: m.NumberOfElements,
		Sort:             m.Sort,
		Empty:            m.Empty,
	}
}

func emptySpringPage[T any](page, size int, unpaged bool) SpringPage[T] {
	return newSpringPage([]T{}, 0, page, size, unpaged, false)
}

func formatTimestamp(t time.Time) string {
	if t.IsZero() {
		return time.Unix(0, 0).UTC().Format(time.RFC3339)
	}
	return t.UTC().Format(time.RFC3339)
}

func nonNilStrings(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	return in
}

func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func parseOptionalInt(p *string) *int {
	if p == nil {
		return nil
	}
	v, err := strconv.Atoi(strings.TrimSpace(*p))
	if err != nil {
		return nil
	}
	return &v
}

func mapKomgaSeriesStatus(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "ONGOING":
		return "ONGOING"
	case "ENDED", "COMPLETED":
		return "ENDED"
	case "ABANDONED", "CANCELLED":
		return "ABANDONED"
	case "HIATUS":
		return "HIATUS"
	default:
		return "ONGOING"
	}
}

func seriesToDTO(s app.Series, counts app.SeriesBookCounts) SeriesDto {
	created := formatTimestamp(s.CreatedAt)
	updated := formatTimestamp(s.UpdatedAt)
	titleSort := s.TitleSort
	if titleSort == "" {
		titleSort = s.Title
	}
	var releaseDate *string
	if s.ReleaseYear != nil && *s.ReleaseYear > 0 {
		rd := fmt.Sprintf("%04d-01-01", *s.ReleaseYear)
		releaseDate = &rd
	}
	return SeriesDto{
		ID:                   s.ID,
		LibraryID:            s.LibraryID,
		Name:                 s.Title,
		URL:                  "",
		Created:              created,
		LastModified:         updated,
		FileLastModified:     updated,
		BooksCount:           counts.Total,
		BooksReadCount:       counts.Read,
		BooksUnreadCount:     counts.Unread,
		BooksInProgressCount: counts.InProgress,
		Metadata: SeriesMetadataDto{
			Status:               mapKomgaSeriesStatus(s.Status),
			Created:              created,
			LastModified:         updated,
			Title:                s.Title,
			TitleLock:            false,
			TitleSort:            titleSort,
			TitleSortLock:        false,
			Summary:              derefString(s.Summary),
			SummaryLock:          false,
			ReadingDirection:     "",
			ReadingDirectionLock: false,
			Publisher:            derefString(s.Publisher),
			PublisherLock:        false,
			AgeRating:            parseOptionalInt(s.AgeRating),
			AgeRatingLock:        false,
			Language:             derefString(s.Language),
			LanguageLock:         false,
			Genres:               nonNilStrings(s.Genres),
			GenresLock:           false,
			Tags:                 nonNilStrings(s.Tags),
			TagsLock:             false,
			TotalBookCount:       s.TotalVolumes,
			TotalBookCountLock:   false,
			SharingLabels:        []string{},
			SharingLabelsLock:    false,
			Links:                []any{},
			LinksLock:            false,
			AlternateTitles:      []any{},
			AlternateTitlesLock:  false,
		},
		BooksMetadata: BookMetadataAggregationDto{
			Authors:       []AuthorDto{},
			Tags:          []string{},
			ReleaseDate:   releaseDate,
			Summary:       "",
			SummaryNumber: "",
			Created:       created,
			LastModified:  updated,
		},
		Deleted: false,
		Oneshot: s.Oneshot,
	}
}

func oneshotSeriesCounts(read, inProgress bool) app.SeriesBookCounts {
	if read {
		return app.SeriesBookCounts{Total: 1, Read: 1}
	}
	if inProgress {
		return app.SeriesBookCounts{Total: 1, InProgress: 1}
	}
	return app.SeriesBookCounts{Total: 1, Unread: 1}
}

func isStandaloneVolume(v app.Volume) bool {
	return (v.SeriesID == nil || *v.SeriesID == "") && len(v.SeriesMemberships) == 0
}

func trimArchiveSuffix(name string) string {
	for _, suffix := range []string{".cbz", ".cbr", ".rar", ".cb7", ".7z", ".epub", ".pdf"} {
		if len(name) >= len(suffix) && strings.EqualFold(name[len(name)-len(suffix):], suffix) {
			return name[:len(name)-len(suffix)]
		}
	}
	return name
}

func standaloneDisplayTitle(v app.Volume) string {
	if title := strings.TrimSpace(v.Title); title != "" {
		return title
	}
	if name := trimArchiveSuffix(v.SelectedAssetName); name != "" {
		return name
	}
	numLabel := "1"
	if v.Number != nil {
		numLabel = formatNumberLabel(*v.Number)
	}
	return fmt.Sprintf("Book %s", numLabel)
}

func standaloneVolumeToSeries(v app.Volume) app.Series {
	title := standaloneDisplayTitle(v)
	titleSort := strings.ToLower(strings.Join(strings.Fields(title), " "))
	var releaseYear *int
	if v.ReleaseDate != nil {
		yr := v.ReleaseDate.UTC().Year()
		releaseYear = &yr
	}
	var read, inProgress bool
	if v.ReadProgress != nil {
		if v.ReadProgress.Completed {
			read = true
		} else {
			inProgress = true
		}
	}
	return app.Series{
		ID:                v.ID,
		LibraryID:         v.LibraryID,
		Title:             title,
		TitleSort:         titleSort,
		Status:            "ENDED",
		Summary:           v.Summary,
		Genres:            []string{},
		Tags:              []string{},
		ReleaseYear:       releaseYear,
		CreatedAt:         v.CreatedAt,
		UpdatedAt:         v.UpdatedAt,
		Oneshot:           true,
		OneshotRead:       read,
		OneshotInProgress: inProgress,
	}
}

func formatNumberLabel(n float64) string {
	if math.Trunc(n) == n {
		return strconv.FormatInt(int64(n), 10)
	}
	return strconv.FormatFloat(n, 'f', -1, 64)
}

func formatMediaType(format string) string {
	switch strings.ToUpper(strings.TrimSpace(format)) {
	case "CBZ", "ZIP":
		return "application/zip"
	case "CBR", "RAR":
		return "application/x-rar-compressed"
	case "CB7", "7Z":
		return "application/x-7z-compressed"
	case "EPUB":
		return "application/epub+zip"
	case "PDF":
		return "application/pdf"
	default:
		return "application/zip"
	}
}

func formatByteSize(bytes int64) string {
	if bytes < 1024 {
		return fmt.Sprintf("%d B", max(bytes, 0))
	}
	const unit = 1024.0
	f := float64(bytes)
	units := []string{"KiB", "MiB", "GiB", "TiB"}
	idx := -1
	for f >= unit && idx < len(units)-1 {
		f /= unit
		idx++
	}
	return fmt.Sprintf("%.1f %s", f, units[idx])
}

func bookToDTO(v app.Volume, seriesTitle string) BookDto {
	created := formatTimestamp(v.CreatedAt)
	updated := formatTimestamp(v.UpdatedAt)

	oneshot := v.SeriesID == nil || *v.SeriesID == ""
	seriesID := v.ID
	if !oneshot {
		seriesID = *v.SeriesID
	}

	numLabel := "1"
	numFloat := v.NumberSort
	switch {
	case v.Number != nil:
		numLabel = formatNumberLabel(*v.Number)
	case v.NumberSortBand != nil && (*v.NumberSortBand == domain.NumberSortBandUnknownRange || *v.NumberSortBand == domain.NumberSortBandUnknownRangeUnrepresentable) && v.PrimaryPosition != nil:
		numLabel = formatNumberLabel(*v.PrimaryPosition)
	case v.NumberSort != 0:
		numLabel = formatNumberLabel(v.NumberSort)
	}

	name := trimArchiveSuffix(v.SelectedAssetName)
	if name == "" {
		if oneshot {
			name = standaloneDisplayTitle(v)
		} else {
			name = v.Title
		}
	}
	if name == "" {
		if seriesTitle != "" {
			name = fmt.Sprintf("%s %s", seriesTitle, numLabel)
		} else {
			name = fmt.Sprintf("Book %s", numLabel)
		}
	}

	title := strings.TrimSpace(v.Title)
	if title == "" {
		if !oneshot && seriesTitle != "" {
			title = fmt.Sprintf("%s %s", seriesTitle, numLabel)
		} else {
			title = name
		}
	}
	if seriesTitle == "" {
		seriesTitle = title
	}

	var releaseDate *string
	if v.ReleaseDate != nil {
		rd := v.ReleaseDate.UTC().Format("2006-01-02")
		releaseDate = &rd
	}

	mediaStatus := "READY"
	mediaType := formatMediaType(v.SelectedAssetFormat)
	mediaProfile := "DIVINA"
	switch strings.ToUpper(strings.TrimSpace(v.SelectedAssetFormat)) {
	case "EPUB":
		mediaProfile = "EPUB"
	case "PDF":
		mediaProfile = "PDF"
	}
	pagesCount := v.PageCount
	sizeBytes := v.SelectedAssetFileSize
	if v.IsMissing {
		mediaStatus = "UNKNOWN"
		mediaType = ""
		mediaProfile = ""
		pagesCount = 0
		sizeBytes = 0
	}

	return BookDto{
		ID:               v.ID,
		SeriesID:         seriesID,
		SeriesTitle:      seriesTitle,
		LibraryID:        v.LibraryID,
		Name:             name,
		URL:              "",
		Number:           numFloat,
		Created:          created,
		LastModified:     updated,
		FileLastModified: updated,
		SizeBytes:        sizeBytes,
		Size:             formatByteSize(sizeBytes),
		Media: MediaDto{
			Status:               mediaStatus,
			MediaType:            mediaType,
			PagesCount:           pagesCount,
			Comment:              "",
			MediaProfile:         mediaProfile,
			EpubDivinaCompatible: false,
		},
		Metadata: BookMetadataDto{
			Title:           title,
			TitleLock:       false,
			Summary:         derefString(v.Summary),
			SummaryLock:     false,
			Number:          numLabel,
			NumberLock:      false,
			NumberSort:      v.NumberSort,
			NumberSortLock:  false,
			ReleaseDate:     releaseDate,
			ReleaseDateLock: false,
			Authors:         []AuthorDto{},
			AuthorsLock:     false,
			Tags:            []string{},
			TagsLock:        false,
			ISBN:            "",
			ISBNLock:        false,
			Links:           []any{},
			LinksLock:       false,
		},
		ReadProgress: volumeProgressToDTO(v.ReadProgress),
		Deleted:      v.IsMissing,
		Oneshot:      oneshot,
	}
}

func volumeProgressToDTO(rp *app.ReadingProgress) *ReadProgressDto {
	if rp == nil {
		return nil
	}
	page := 1
	if rp.Locator.Type != string(domain.LocatorTypeText) {
		page = max(rp.Locator.Page+1, 1)
	}
	ts := formatTimestamp(rp.UpdatedAt)
	return &ReadProgressDto{
		Page:         page,
		Completed:    rp.Completed,
		ReadDate:     ts,
		Created:      ts,
		LastModified: ts,
		DeviceID:     "",
		DeviceName:   rp.Device,
	}
}
