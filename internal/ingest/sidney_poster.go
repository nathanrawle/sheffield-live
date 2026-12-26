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

var (
	sidneyShortTicketPath = regexp.MustCompile(`^/[a-zA-Z0-9]+/?$`)
	sidneySkiddlePath     = regexp.MustCompile(`(?i)^/whats-on/Sheffield/S[iy]dney-And-Matilda/[^/]+/\d+/?$`)
)

func validateSidneyTicketURL(raw string) error {
	if sidneyTicketPage(raw) == nil {
		return errors.New("expected a Fatsoma or Sidney & Matilda Skiddle event link")
	}
	return nil
}

func sidneyTicketPage(raw string) *url.URL {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil {
		return nil
	}
	// Fatsoma uses lowercase escapes for accented names. Keep encoded path separators out.
	if !strings.EqualFold(u.EscapedPath(), (&url.URL{Path: u.Path}).EscapedPath()) {
		return nil
	}
	switch u.Host {
	case "fatso.ma":
		if sidneyShortTicketPath.MatchString(u.Path) {
			return u
		}
	case "www.fatsoma.com", "fatsoma.com":
		if fatsomaEventPathPattern.MatchString(u.Path) {
			return u
		}
	case "www.skiddle.com":
		if sidneySkiddlePath.MatchString(u.Path) {
			return u
		}
	}
	return nil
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
		if strings.EqualFold(anchorLabel(a[2]), "Buy tickets") && sidneyTicketPage(href) != nil {
			return href
		}
	}
	return ""
}

func sidneyTicketPoster(final string, raw []byte, detail eventDetailDescription) string {
	page := sidneyTicketPage(final)
	if page == nil || page.Host == "fatso.ma" {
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
	at, err := parseTicketDateTime(ticketJSONString(node["startDate"]))
	if err != nil || formatTime(at) != detail.StartAt {
		return ""
	}
	poster := jsonLDImageURL(node["image"])
	place, _ := node["location"].(map[string]any)
	venue := ticketJSONString(place["name"])
	if page.Host == "www.skiddle.com" {
		// Skiddle lists Rivelin Works under both Sidney and Sydney.
		address, _ := place["address"].(map[string]any)
		if (strings.EqualFold(venue, "Sidney And Matilda") || strings.EqualFold(venue, "Sydney And Matilda")) &&
			strings.EqualFold(ticketJSONString(address["postalCode"]), "S1 4RH") &&
			strings.HasPrefix(poster, "https://d31fr2pwly4c4s.cloudfront.net/") {
			return poster
		}
	} else if strings.EqualFold(venue, "Sidney & Matilda") && strings.HasPrefix(poster, "https://cdn2.fatsoma.com/media/") {
		return poster
	}
	return ""
}

func addSidneyTicketPosters(ctx context.Context, st Store, fetcher Fetcher, runID int64, candidates []EventCandidate, result *liveDetailDescriptionResult) {
	missing := make(map[string]bool)
	for _, c := range candidates {
		if sidneyEventImage(c.ImageSourceURL) == "" {
			missing[detailSummaryStartKey(c.Summary, c.StartAt)] = true
		}
	}
	seen := make(map[string]struct{})
	applySidneyPosters(result, func(detail eventDetailDescription) string {
		if !missing[detailSummaryStartKey(detail.Summary, detail.StartAt)] {
			return ""
		}
		return fetchSidneyPoster(ctx, st, fetcher, runID, detail, seen)
	})
}

func applySidneyPosters(result *liveDetailDescriptionResult, lookup func(eventDetailDescription) string) {
	// Duplicate venue pages share a ticket only when the show and start also agree.
	type match struct{ show, poster string }
	matches := make(map[string]match)
	for i, detail := range result.Descriptions {
		link := detail.SidneyTicketURL
		if link == "" {
			continue
		}
		show := detailSummaryStartKey(detail.Summary, detail.StartAt)
		m, found := matches[link]
		if !found {
			m = match{show: show, poster: lookup(detail)}
			if m.poster == "" {
				continue
			}
			matches[link] = m
			result.Snapshots++
		}
		if m.show == show {
			result.Descriptions[i].ImageSourceURL = m.poster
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
