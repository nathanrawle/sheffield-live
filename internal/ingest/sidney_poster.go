package ingest

import (
	"context"
	"errors"
	"html"
	"net/url"
	"regexp"
	"strings"
)

const sidneyTicketSource = "Sidney & Matilda ticket artwork"

var sidneyShortTicketPath = regexp.MustCompile(`^/[a-zA-Z0-9]+/?$`)

func validateSidneyTicketURL(raw string) error {
	u, err := url.Parse(raw)
	if err == nil && u.Scheme == "https" && u.User == nil && u.RawPath == "" {
		switch u.Host {
		case "fatso.ma":
			if sidneyShortTicketPath.MatchString(u.Path) {
				return nil
			}
		case "www.fatsoma.com", "fatsoma.com":
			if fatsomaEventPathPattern.MatchString(u.Path) {
				return nil
			}
		}
	}
	return errors.New("expected a Fatsoma event link")
}

// Only the event's own ticket button can supply a missing poster.
func sidneyTicketLink(detail eventDetailDescription, raw []byte) string {
	if detail.ImageSourceURL != "" || detail.StartAt == "" {
		return ""
	}
	page, err := url.Parse(detail.URL)
	if err != nil || page.Scheme != "https" || sameHostKey(page.Host) != "sidneyandmatilda.com" || !strings.HasPrefix(page.Path, "/events/") {
		return ""
	}
	for _, a := range anchorPattern.FindAllSubmatch(sidneyDetailContent(raw), -1) {
		href := html.UnescapeString(strings.Trim(string(a[1]), `"'`))
		if strings.EqualFold(anchorLabel(a[2]), "Buy tickets") && validateSidneyTicketURL(href) == nil {
			return href
		}
	}
	return ""
}

func sidneyTicketPoster(final string, raw []byte, detail eventDetailDescription) string {
	if validateSidneyTicketURL(final) != nil {
		return ""
	}
	page, _ := url.Parse(final)
	if page.Host == "fatso.ma" {
		return ""
	}
	node, err := ticketJSONLDEventForPage(page, raw)
	if err != nil || node == nil {
		return ""
	}
	// Tickets may include support acts after the venue's advertised headliner.
	title := strings.TrimSpace(strings.TrimPrefix(ticketNormalizedText(detail.Summary), "S&M Presents:"))
	name := ticketJSONString(node["name"])
	headliner, _, _ := strings.Cut(name, " + ")
	if title == "" || (!strings.EqualFold(title, name) && !strings.EqualFold(title, headliner)) {
		return ""
	}
	place, _ := node["location"].(map[string]any)
	if !strings.EqualFold(ticketJSONString(place["name"]), "Sidney & Matilda") {
		return ""
	}
	at, err := parseTicketDateTime(ticketJSONString(node["startDate"]))
	if err != nil || formatTime(at) != detail.StartAt {
		return ""
	}
	poster := jsonLDImageURL(node["image"])
	if !strings.HasPrefix(poster, "https://cdn2.fatsoma.com/media/") {
		return ""
	}
	return poster
}

func addSidneyTicketPosters(ctx context.Context, st Store, fetcher Fetcher, runID int64, candidates []EventCandidate, result *liveDetailDescriptionResult) {
	missing := make(map[string]bool)
	for _, c := range candidates {
		if sidneyEventImage(c.ImageSourceURL) == "" {
			missing[detailSummaryStartKey(c.Summary, c.StartAt)] = true
		}
	}
	seen := make(map[string]struct{})
	for i, detail := range result.Descriptions {
		if detail.SidneyTicketURL == "" || !missing[detailSummaryStartKey(detail.Summary, detail.StartAt)] {
			continue
		}
		if poster := fetchSidneyPoster(ctx, st, fetcher, runID, detail, seen); poster != "" {
			result.Descriptions[i].ImageSourceURL = poster
			result.Snapshots++
		}
	}
}

func fetchSidneyPoster(ctx context.Context, st Store, fetcher Fetcher, runID int64, detail eventDetailDescription, seen map[string]struct{}) string {
	link := detail.SidneyTicketURL
	f, ok := fetcher.(URLValidatingFetcher)
	if !ok {
		return ""
	}
	if _, ok := seen[link]; ok {
		return ""
	}
	seen[link] = struct{}{}
	result, err := f.FetchWithURLValidator(ctx, link, validateSidneyTicketURL)
	if err != nil || result.Truncated || !statusIsOK(result.StatusCode) {
		return ""
	}
	final := firstNonEmpty(result.FinalURL, result.URL)
	if final != link {
		if _, ok := seen[final]; ok {
			return ""
		}
	}
	poster := sidneyTicketPoster(final, result.Body, detail)
	if poster == "" {
		return ""
	}
	sourceID, err := st.EnsureSource(ctx, sidneyTicketSource, link)
	if err != nil {
		return ""
	}
	if _, err := createSnapshot(ctx, st, runID, sourceID, result); err != nil {
		return ""
	}
	seen[final] = struct{}{}
	return poster
}
