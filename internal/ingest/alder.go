package ingest

import (
	"encoding/json"
	"fmt"
	"html"
	"net/url"
	"regexp"
	"strings"
)

const alderVenueName = "Alder"

var (
	alderAnchorPattern          = regexp.MustCompile(`(?is)<a\b[^>]*>`)
	alderFastbootShoeboxPattern = regexp.MustCompile(`(?is)<script\b[^>]*type\s*=\s*["']fastboot/shoebox["'][^>]*>(.*?)</script>`)
	alderTicketpassPagePattern  = regexp.MustCompile(`(?is)<div\b[^>]*id\s*=\s*["']app["'][^>]*data-page\s*=\s*["']([^"']+)["']`)
	alderMusicPositivePattern   = regexp.MustCompile(`(?i)\b(?:live music|gig|gigs|band|bands|festival|festivals|banger|bangers|playing alder|concert|concerts|dj|djs|club night|club nights|album launch|tour|touring)\b`)
	alderMusicNegativePattern   = regexp.MustCompile(`(?i)\b(?:spoken word|folktale|folktales|myth|myths|legend|legends|comedy|film|screening|theatre|theater|workshop|market|markets|quiz|talk|lecture|community|private hire|poetry|storytelling)\b`)
	alderNonAlnumPattern        = regexp.MustCompile(`[^a-z0-9]+`)
)

func alder_listing_links(baseURL string, body []byte, limit int) ([]string, error) {
	if limit <= 0 {
		return nil, nil
	}

	parsedBase, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil {
		return nil, err
	}

	seen := make(map[string]struct{})
	links := make([]string, 0, limit)
	for _, match := range alderAnchorPattern.FindAll(body, -1) {
		attrs := parseHTMLAttributes(string(match))
		resolved, ok := alderListingLinkURL(parsedBase, attrs["href"])
		if !ok {
			continue
		}
		key := strings.TrimSuffix(resolved, "/")
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		links = append(links, resolved)
		if len(links) >= limit {
			break
		}
	}

	return links, nil
}

func ParseAlderEventDetailPage(pageURL string, raw []byte) ParseResult {
	candidate, skip, err := alderEventCandidate(pageURL, raw)
	if err != nil {
		return ParseResult{Errors: []string{err.Error()}}
	}
	if skip.Reason != "" {
		return ParseResult{Skips: []ParseSkip{skip}}
	}
	return ParseResult{Candidates: []EventCandidate{candidate}}
}

func alderEventCandidate(pageURL string, raw []byte) (EventCandidate, ParseSkip, error) {
	parsed, err := url.Parse(strings.TrimSpace(pageURL))
	if err != nil {
		return EventCandidate{}, ParseSkip{}, err
	}

	switch sameHostKey(parsed.Hostname()) {
	case "eventbrite.com", "eventbrite.co.uk":
		return alderJSONLDCandidate(parsed, raw)
	case "skiddle.com":
		if !alderSkiddlePathPattern.MatchString(parsed.EscapedPath()) {
			return EventCandidate{}, ParseSkip{}, fmt.Errorf("unsupported Alder Skiddle event URL %q", pageURL)
		}
		return alderJSONLDCandidate(parsed, raw)
	case "fatsoma.com":
		return alderFatsomaCandidate(pageURL, raw)
	case "ticketpass.org":
		return alderTicketpassCandidate(pageURL, raw)
	default:
		return EventCandidate{}, ParseSkip{}, fmt.Errorf("unsupported Alder detail page host %q", parsed.Hostname())
	}
}

func alderListingLinkURL(base *url.URL, raw string) (string, bool) {
	raw = strings.TrimSpace(html.UnescapeString(raw))
	if raw == "" {
		return "", false
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		return "", false
	}
	resolved := base.ResolveReference(parsed)
	resolved.RawQuery = ""
	resolved.Fragment = ""
	resolved.RawFragment = ""

	if (resolved.Scheme != "https" && resolved.Scheme != "http") || resolved.User != nil {
		return "", false
	}
	host := sameHostKey(resolved.Host)
	path := strings.TrimSuffix(strings.TrimSpace(resolved.EscapedPath()), "/")
	switch host {
	case "eventbrite.com", "eventbrite.co.uk":
		if !alderEventbritePathPattern.MatchString(path) {
			return "", false
		}
	case "skiddle.com":
		if !alderSkiddlePathPattern.MatchString(path) {
			return "", false
		}
	case "fatsoma.com":
		if !fatsomaEventPathPattern.MatchString(path) {
			return "", false
		}
	case "ticketpass.org":
		if !alderTicketpassPathPattern.MatchString(path) {
			return "", false
		}
	default:
		return "", false
	}

	return resolved.String(), true
}

var (
	alderSkiddlePathPattern    = regexp.MustCompile(`(?i)^/whats-on/Sheffield/Alder/[^/]+/\d+/?$`)
	alderEventbritePathPattern = regexp.MustCompile(`^/e/[^/?#]+/?$`)
	alderTicketpassPathPattern = regexp.MustCompile(`^/event/[^/?#]+/[^/?#]+/?$`)
)

func alderJSONLDCandidate(page *url.URL, raw []byte) (EventCandidate, ParseSkip, error) {
	isEventType := func(value any) bool {
		return ticketJSONLDNodeHasEventType(value) || alderEventbriteNonMusicType(page, value)
	}
	node, err := ticketJSONLDEventForPageWithTypes(page, raw, isEventType)
	if err != nil {
		return EventCandidate{}, ParseSkip{}, err
	}

	if node == nil {
		return EventCandidate{}, ParseSkip{}, fmt.Errorf("no schema.org event data found")
	}
	candidate, skip, err := ticketJSONLDCandidate(page, raw, node, alderVenueEvidence)
	if err != nil || skip.Reason != "" {
		return candidate, skip, err
	}
	performers := alderJSONLDText(node["performer"])
	organizer := alderJSONLDOrganizerText(node["organizer"])
	musicText := strings.Join([]string{candidate.Summary, candidate.Description, performers, organizer}, "\n")
	music := yellowArchNodeHasType(node["@type"], "MusicEvent") || alderHasMusicSignal(musicText)
	if alderEventbriteNonMusicType(page, node["@type"]) || !music || alderHasNonMusicSignal(musicText) {
		skip = ParseSkip{UID: candidate.UID, Summary: candidate.Summary, Reason: "non-music event", Filtered: true}
		return EventCandidate{}, skip, nil
	}

	return candidate, ParseSkip{}, nil
}

func alderEventbriteNonMusicType(page *url.URL, value any) bool {
	host := sameHostKey(page.Hostname())
	if host != "eventbrite.com" && host != "eventbrite.co.uk" {
		return false
	}
	for _, kind := range []string{
		"TheaterEvent", "ComedyEvent", "VisualArtsEvent", "FoodEvent", "BusinessEvent",
		"LiteraryEvent", "DanceEvent", "ScreeningEvent", "SaleEvent",
	} {
		if yellowArchNodeHasType(value, kind) {
			return true
		}
	}
	return false
}

func alderFatsomaCandidate(pageURL string, raw []byte) (EventCandidate, ParseSkip, error) {
	payloads, found, err := alderDecodeFastbootShoeboxPayloads(raw)
	if err != nil {
		return EventCandidate{}, ParseSkip{}, err
	}
	if !found {
		return EventCandidate{}, ParseSkip{}, fmt.Errorf("no Alder Fatsoma payload found")
	}

	for _, payload := range payloads {
		event, included := alderFatsomaEventAndIncluded(payload)
		if event == nil {
			continue
		}

		attrs, _ := event["attributes"].(map[string]any)
		title := ticketJSONString(attrs["name"])
		skip := ParseSkip{UID: pageURL, Summary: title}
		if title == "" {
			skip.Reason = "missing event title"
			return EventCandidate{}, skip, nil
		}

		startText := ticketJSONString(attrs["starts-at"])
		if startText == "" {
			skip.Reason = "missing event start time"
			return EventCandidate{}, skip, nil
		}
		endText := ticketJSONString(attrs["ends-at"])

		locationName, locationAddress := alderFatsomaLocation(included, event)
		location, locationRaw, ok := alderVenueEvidence(locationName, locationAddress)
		if !ok {
			skip.Reason = "unsupported venue"
			return EventCandidate{}, skip, nil
		}

		startAt, err := parseTicketDateTime(startText)
		if err != nil {
			return EventCandidate{}, ParseSkip{}, fmt.Errorf("parse Alder start time for %q: %w", title, err)
		}
		endAt, err := ticketOptionalEndAt(title, endText)
		if err != nil {
			return EventCandidate{}, ParseSkip{}, err
		}

		description := alderNormalizedDescription(ticketJSONString(attrs["description"]))
		announcement := ticketNormalizedText(ticketJSONString(attrs["announcement-message"]))
		category := alderFatsomaCategoryName(included, event)
		musicText := strings.Join([]string{title, description, announcement, category}, "\n")
		if !alderHasMusicSignal(musicText) || alderHasNonMusicSignal(musicText) {
			skip.Filtered = true
			skip.Reason = "non-music event"
			return EventCandidate{}, skip, nil
		}

		return EventCandidate{
			UID:         pageURL,
			Summary:     title,
			Description: description,
			Location:    location,
			LocationRaw: locationRaw,
			URL:         pageURL,
			Status:      "Listed",
			StartAt:     formatTime(startAt),
			EndAt:       endAt,
		}, ParseSkip{}, nil
	}

	return EventCandidate{}, ParseSkip{}, fmt.Errorf("no Alder Fatsoma event data found")
}

func alderTicketpassCandidate(pageURL string, raw []byte) (EventCandidate, ParseSkip, error) {
	payload, found, err := alderDecodeTicketpassPayload(raw)
	if err != nil {
		return EventCandidate{}, ParseSkip{}, err
	}
	if !found {
		return EventCandidate{}, ParseSkip{}, fmt.Errorf("no Alder Ticketpass payload found")
	}

	props, _ := payload["props"].(map[string]any)
	event, _ := props["event"].(map[string]any)
	if event == nil {
		return EventCandidate{}, ParseSkip{}, fmt.Errorf("no Alder Ticketpass event data found")
	}

	title := ticketJSONString(event["name"])
	skip := ParseSkip{UID: pageURL, Summary: title}
	if title == "" {
		skip.Reason = "missing event title"
		return EventCandidate{}, skip, nil
	}

	dates, _ := event["eventDates"].([]any)
	if len(dates) == 0 {
		skip.Reason = "missing event start time"
		return EventCandidate{}, skip, nil
	}
	firstDate, _ := dates[0].(map[string]any)
	startText := ticketJSONString(firstDate["startTime"])
	if startText == "" {
		skip.Reason = "missing event start time"
		return EventCandidate{}, skip, nil
	}
	endText := ticketJSONString(firstDate["endTime"])

	venue, _ := event["venue"].(map[string]any)
	locationName := ticketJSONString(venue["name"])
	locationAddress := ticketJSONString(venue["address"])
	location, locationRaw, ok := alderVenueEvidence(locationName, locationAddress)
	if !ok {
		skip.Reason = "unsupported venue"
		return EventCandidate{}, skip, nil
	}

	startAt, err := parseTicketDateTime(startText)
	if err != nil {
		return EventCandidate{}, ParseSkip{}, fmt.Errorf("parse Alder start time for %q: %w", title, err)
	}
	endAt, err := ticketOptionalEndAt(title, endText)
	if err != nil {
		return EventCandidate{}, ParseSkip{}, err
	}

	description := alderNormalizedDescription(ticketJSONString(event["description"]))
	musicText := strings.Join([]string{title, description, ticketNormalizedText(locationName)}, "\n")
	if !alderHasMusicSignal(musicText) || alderHasNonMusicSignal(musicText) {
		skip.Filtered = true
		skip.Reason = "non-music event"
		return EventCandidate{}, skip, nil
	}

	return EventCandidate{
		UID:         pageURL,
		Summary:     title,
		Description: description,
		Location:    location,
		LocationRaw: locationRaw,
		URL:         pageURL,
		Status:      "Listed",
		StartAt:     formatTime(startAt),
		EndAt:       endAt,
	}, ParseSkip{}, nil
}

func alderNormalizedDescription(value string) string {
	return semanticDescriptionText(value)
}

func alderVenueEvidence(name, address string) (string, string, bool) {
	name = ticketNormalizedText(name)
	if name == "" {
		return "", "", false
	}

	if !alderVenueNameEvidence(name) {
		return "", "", false
	}

	address = ticketNormalizedText(address)
	if !alderVenueAddressEvidence(address) {
		return "", "", false
	}

	return alderVenueName, alderVenueName + ", " + address, true
}

func alderVenueNameEvidence(name string) bool {
	lower := strings.ToLower(name)
	if strings.ContainsAny(lower, "/|") || strings.Contains(lower, " and ") {
		return false
	}

	switch alderTokenText(name) {
	case "alder", "alder bar", "alder sheffield", "alder bar sheffield":
		return true
	default:
		return false
	}
}

func alderVenueAddressEvidence(address string) bool {
	if address == "" {
		return false
	}

	tokens := alderTokenText(address)
	compact := strings.ReplaceAll(tokens, " ", "")
	hasPercyStreet := strings.Contains(tokens, "percy street") || strings.Contains(tokens, "percy st")
	hasPostcode := strings.Contains(compact, "s38bt")
	hasVenueMarker := strings.Contains(compact, "unit111") ||
		strings.Contains(compact, "unit112") ||
		strings.Contains(compact, "111112") ||
		strings.Contains(compact, "jcalbyn") ||
		strings.Contains(tokens, "neepsend")
	return hasPercyStreet && hasPostcode && hasVenueMarker
}

func alderTokenText(value string) string {
	lower := strings.ToLower(ticketNormalizedText(value))
	return strings.Join(strings.Fields(alderNonAlnumPattern.ReplaceAllString(lower, " ")), " ")
}

func alderHasMusicSignal(value string) bool {
	return alderMusicPositivePattern.MatchString(strings.ToLower(strings.TrimSpace(value)))
}

func alderHasNonMusicSignal(value string) bool {
	return alderMusicNegativePattern.MatchString(strings.ToLower(strings.TrimSpace(value)))
}

func alderDecodeFastbootShoeboxPayloads(raw []byte) ([]map[string]any, bool, error) {
	matches := alderFastbootShoeboxPattern.FindAllSubmatch(raw, -1)
	if len(matches) == 0 {
		return nil, false, nil
	}

	payloads := make([]map[string]any, 0, len(matches))
	found := false
	for _, match := range matches {
		text := strings.TrimSpace(html.UnescapeString(string(match[1])))
		if text == "" {
			continue
		}

		var encoded string
		if err := json.Unmarshal([]byte(text), &encoded); err == nil {
			text = encoded
		}

		var payload any
		if err := json.Unmarshal([]byte(text), &payload); err != nil {
			continue
		}

		if data, ok := payload.(map[string]any); ok {
			payloads = append(payloads, data)
			found = true
		}
	}

	return payloads, found, nil
}

func alderFatsomaEventAndIncluded(payload map[string]any) (map[string]any, map[string]map[string]any) {
	included := make(map[string]map[string]any)
	if rawIncluded, ok := payload["included"].([]any); ok {
		for _, item := range rawIncluded {
			obj, ok := item.(map[string]any)
			if !ok {
				continue
			}
			typ := ticketJSONString(obj["type"])
			id := ticketJSONString(obj["id"])
			if typ == "" || id == "" {
				continue
			}
			included[typ+"\x00"+id] = obj
		}
	}

	var event map[string]any
	if data, ok := payload["data"].([]any); ok {
		for _, item := range data {
			obj, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if ticketJSONString(obj["type"]) == "events" {
				event = obj
				break
			}
		}
	}
	return event, included
}

func alderFatsomaCategoryName(included map[string]map[string]any, event map[string]any) string {
	relationships, _ := event["relationships"].(map[string]any)
	categories, _ := relationships["categories"].(map[string]any)
	data, _ := categories["data"].([]any)
	for _, item := range data {
		obj, ok := item.(map[string]any)
		if !ok {
			continue
		}
		key := ticketJSONString(obj["type"]) + "\x00" + ticketJSONString(obj["id"])
		if category := included[key]; category != nil {
			if attrs, ok := category["attributes"].(map[string]any); ok {
				if name := ticketJSONString(attrs["name"]); name != "" {
					return name
				}
			}
		}
	}
	return ""
}

func alderFatsomaLocation(included map[string]map[string]any, event map[string]any) (string, string) {
	relationships, _ := event["relationships"].(map[string]any)
	location, _ := relationships["location"].(map[string]any)
	data, _ := location["data"].(map[string]any)
	key := ticketJSONString(data["type"]) + "\x00" + ticketJSONString(data["id"])
	if raw := included[key]; raw != nil {
		if attrs, ok := raw["attributes"].(map[string]any); ok {
			return ticketJSONString(attrs["name"]), ticketJSONString(attrs["address"])
		}
	}
	return "", ""
}

func alderJSONLDText(value any) string {
	switch typed := value.(type) {
	case string:
		return ticketJSONString(typed)
	case []any:
		parts := make([]string, 0, len(typed))
		for _, item := range typed {
			if text := alderJSONLDText(item); text != "" {
				parts = append(parts, text)
			}
		}
		return strings.Join(parts, "\n")
	case map[string]any:
		parts := make([]string, 0, 2)
		for _, key := range []string{"name", "description"} {
			if text := ticketJSONString(typed[key]); text != "" {
				parts = append(parts, text)
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}

func alderJSONLDOrganizerText(value any) string {
	switch typed := value.(type) {
	case map[string]any:
		parts := make([]string, 0, 2)
		for _, key := range []string{"name", "description"} {
			if text := ticketJSONString(typed[key]); text != "" {
				parts = append(parts, text)
			}
		}
		return strings.Join(parts, "\n")
	default:
		return alderJSONLDText(value)
	}
}

func alderDecodeTicketpassPayload(raw []byte) (map[string]any, bool, error) {
	match := alderTicketpassPagePattern.FindStringSubmatch(string(raw))
	if len(match) < 2 {
		return nil, false, nil
	}

	text := strings.TrimSpace(html.UnescapeString(match[1]))
	if text == "" {
		return nil, false, nil
	}

	var payload map[string]any
	if err := json.Unmarshal([]byte(text), &payload); err != nil {
		return nil, true, fmt.Errorf("decode Alder Ticketpass page: %w", err)
	}
	return payload, true, nil
}
