package review

import (
	"sort"
	"strconv"
	"strings"

	"sheffield-live/internal/domain"
)

type Field string

const (
	FieldName        Field = "name"
	FieldVenueSlug   Field = "venue_slug"
	FieldRoomSlugs   Field = "room_slugs"
	FieldStartAt     Field = "start_at"
	FieldEndAt       Field = "end_at"
	FieldGenre       Field = "genre"
	FieldStatus      Field = "status"
	FieldDescription Field = "description"
	FieldImageURL    Field = "image_url"
	FieldSourceName  Field = "source_name"
	FieldSourceURL   Field = "source_url"
)

const (
	StatusOpen     = "open"
	StatusResolved = "resolved"
)

var CanonicalFields = []Field{
	FieldName,
	FieldVenueSlug,
	FieldRoomSlugs,
	FieldStartAt,
	FieldEndAt,
	FieldGenre,
	FieldStatus,
	FieldDescription,
	FieldImageURL,
	FieldSourceName,
	FieldSourceURL,
}

type Candidate struct {
	ID                                int64
	CanonicalEventID                  int64
	ExistingEventID                   int64
	ExternalID                        string
	ExternalIDSourceIdentityDisabled  bool
	Name                              string
	VenueSlug                         string
	VenueText                         string `json:"-"`
	VenueLocationRaw                  string `json:"-"`
	RoomText                          string `json:"-"`
	Rooms                             []domain.VenueRoom
	StartAt                           string
	EndAt                             string
	Genre                             string
	Status                            string
	Description                       string
	StartAtInferred                   bool
	StartAtBasis                      string
	ImageURL                          string
	ImageSourceURL                    string
	ImageAlt                          string
	ImageWidth                        int
	ImageHeight                       int
	ImageFocusX                       int
	ImageFocusY                       int
	SourceName                        string
	SourceURL                         string
	SourceURLSourceIdentityDisabled   bool
	CalendarURL                       string
	CalendarURLSourceIdentityDisabled bool
	Provenance                        string
}

type CandidateInput struct {
	CanonicalEventID                  int64
	ExistingEventID                   int64
	ExternalID                        string
	ExternalIDSourceIdentityDisabled  bool
	Name                              string
	VenueSlug                         string
	VenueText                         string `json:"-"`
	VenueLocationRaw                  string `json:"-"`
	RoomText                          string `json:"-"`
	Rooms                             []domain.VenueRoom
	StartAt                           string
	EndAt                             string
	Genre                             string
	Status                            string
	Description                       string
	StartAtInferred                   bool
	StartAtBasis                      string
	ImageURL                          string
	ImageSourceURL                    string
	ImageAlt                          string
	ImageWidth                        int
	ImageHeight                       int
	ImageFocusX                       int
	ImageFocusY                       int
	SourceName                        string
	SourceURL                         string
	SourceURLSourceIdentityDisabled   bool
	CalendarURL                       string
	CalendarURLSourceIdentityDisabled bool
	Provenance                        string
}

func ParseOriginImportRunID(notes string) (int64, bool) {
	for _, phrase := range []string{"manual ingest run ", "import run "} {
		if id, ok := parsePositiveIDAfterPhrase(notes, phrase); ok {
			return id, true
		}
	}
	return 0, false
}

func parsePositiveIDAfterPhrase(text, phrase string) (int64, bool) {
	searchFrom := 0
	for {
		idx := strings.Index(text[searchFrom:], phrase)
		if idx < 0 {
			return 0, false
		}
		start := searchFrom + idx + len(phrase)
		end := start
		for end < len(text) && text[end] >= '0' && text[end] <= '9' {
			end++
		}
		if end > start && (end == len(text) || !asciiLetterOrDigit(text[end])) {
			id, err := strconv.ParseInt(text[start:end], 10, 64)
			if err == nil && id > 0 {
				return id, true
			}
		}
		searchFrom = start
	}
}

func asciiLetterOrDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
}

func CandidateValue(candidate Candidate, field Field) string {
	switch field {
	case FieldName:
		return candidate.Name
	case FieldVenueSlug:
		return candidate.VenueSlug
	case FieldRoomSlugs:
		return CandidateRoomValue(candidate)
	case FieldStartAt:
		return candidate.StartAt
	case FieldEndAt:
		return candidate.EndAt
	case FieldGenre:
		return candidate.Genre
	case FieldStatus:
		return candidate.Status
	case FieldDescription:
		return candidate.Description
	case FieldImageURL:
		return candidate.ImageURL
	case FieldSourceName:
		return candidate.SourceName
	case FieldSourceURL:
		return candidate.SourceURL
	default:
		return ""
	}
}

func CandidateRoomValue(candidate Candidate) string {
	if value := RoomSlugsValue(candidate.Rooms); value != "" {
		return value
	}
	return strings.Join(strings.Fields(strings.TrimSpace(candidate.RoomText)), " ")
}

func RoomSlugsValue(rooms []domain.VenueRoom) string {
	values := make([]string, 0, len(rooms))
	seen := make(map[string]struct{}, len(rooms))
	for _, room := range rooms {
		slug := strings.TrimSpace(room.Slug)
		if slug == "" {
			continue
		}
		if _, ok := seen[slug]; ok {
			continue
		}
		seen[slug] = struct{}{}
		values = append(values, slug)
	}
	sort.Strings(values)
	return strings.Join(values, ", ")
}
