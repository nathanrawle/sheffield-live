package ingest

import (
	"encoding/json"
	"fmt"
	"html"
	"net/url"
	"regexp"
	"strings"
	"time"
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
		if !alderFatsomaPathPattern.MatchString(path) {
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
	alderSkiddlePathPattern        = regexp.MustCompile(`(?i)^/whats-on/Sheffield/Alder/[^/]+/\d+/?$`)
	alderSkiddlePerformancePattern = regexp.MustCompile(`(?i)>\s*[^<>]*?\(Performance starts\s+([^)<>]+)\)\s*<`)
	alderEventbritePathPattern     = regexp.MustCompile(`^/e/[^/?#]+/?$`)
	alderFatsomaPathPattern        = regexp.MustCompile(`^/e/[^/?#]+/[^/?#]+/?$`)
	alderTicketpassPathPattern     = regexp.MustCompile(`^/event/[^/?#]+/[^/?#]+/?$`)
)

func alderJSONLDCandidate(page *url.URL, raw []byte) (EventCandidate, ParseSkip, error) {
	node, err := alderJSONLDEventForPage(page, raw)
	if err != nil {
		return EventCandidate{}, ParseSkip{}, err
	}

	pageURL := page.String()
	title := alderJSONString(node["name"])
	skip := ParseSkip{UID: pageURL, Summary: title}
	if title == "" {
		skip.Reason = "missing event title"
		return EventCandidate{}, skip, nil
	}

	place, _ := node["location"].(map[string]any)
	location, locationRaw, ok := alderVenueEvidence(alderJSONString(place["name"]), alderJSONLDAddress(place["address"]))
	if !ok {
		skip.Reason = "unsupported venue"
		return EventCandidate{}, skip, nil
	}

	startText := alderJSONString(node["startDate"])
	if startText == "" {
		skip.Reason = "missing event start time"
		return EventCandidate{}, skip, nil
	}
	startAt, err := alderParseDateTime(startText)
	if err != nil {
		return EventCandidate{}, ParseSkip{}, fmt.Errorf("parse Alder start time for %q: %w", title, err)
	}
	endAt, err := alderOptionalEndAt(title, alderJSONString(node["endDate"]))
	if err != nil {
		return EventCandidate{}, ParseSkip{}, err
	}

	description := alderNormalizedDescription(alderJSONString(node["description"]))
	performers := alderJSONLDText(node["performer"])
	organizer := alderJSONLDOrganizerText(node["organizer"])
	musicText := strings.Join([]string{title, description, performers, organizer}, "\n")
	music := yellowArchNodeHasType(node["@type"], "MusicEvent") || alderHasMusicSignal(musicText)
	if !music || alderHasNonMusicSignal(musicText) || alderJSONLDNonMusicType(node["@type"]) {
		skip.Reason = "non-music event"
		skip.Filtered = true
		return EventCandidate{}, skip, nil
	}

	if sameHostKey(page.Hostname()) == "skiddle.com" {
		startAt, err = alderSkiddleStart(raw, startAt, endAt)
		if err != nil {
			return EventCandidate{}, ParseSkip{}, fmt.Errorf("parse Alder performance time for %q: %w", title, err)
		}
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

func alderSkiddleStart(raw []byte, doors time.Time, endAt string) (time.Time, error) {
	// Skiddle's JSON-LD gives doors even when the ticket page lists a later performance.
	match := alderSkiddlePerformancePattern.FindSubmatch(raw)
	if match == nil {
		return doors, nil
	}
	clockText := strings.ToLower(strings.Join(strings.Fields(string(match[1])), ""))
	clock, err := parseWithLayouts(clockText, time.UTC, "3:04pm", "3pm", "15:04")
	if err != nil {
		return time.Time{}, err
	}
	loc, err := time.LoadLocation("Europe/London")
	if err != nil {
		return time.Time{}, err
	}
	year, month, day := doors.In(loc).Date()
	start := time.Date(year, month, day, clock.Hour(), clock.Minute(), 0, 0, loc)
	if start.Before(doors) && endAt != "" {
		start = start.AddDate(0, 0, 1)
	}
	if start.Before(doors) || (endAt != "" && formatTime(start) >= endAt) {
		return time.Time{}, fmt.Errorf("performance falls outside event hours")
	}
	return start, nil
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
		title := alderJSONString(attrs["name"])
		skip := ParseSkip{UID: pageURL, Summary: title}
		if title == "" {
			skip.Reason = "missing event title"
			return EventCandidate{}, skip, nil
		}

		startText := alderJSONString(attrs["starts-at"])
		if startText == "" {
			skip.Reason = "missing event start time"
			return EventCandidate{}, skip, nil
		}
		endText := alderJSONString(attrs["ends-at"])

		locationName, locationAddress := alderFatsomaLocation(included, event)
		location, locationRaw, ok := alderVenueEvidence(locationName, locationAddress)
		if !ok {
			skip.Reason = "unsupported venue"
			return EventCandidate{}, skip, nil
		}

		startAt, err := alderParseDateTime(startText)
		if err != nil {
			return EventCandidate{}, ParseSkip{}, fmt.Errorf("parse Alder start time for %q: %w", title, err)
		}
		endAt, err := alderOptionalEndAt(title, endText)
		if err != nil {
			return EventCandidate{}, ParseSkip{}, err
		}

		description := alderNormalizedDescription(alderJSONString(attrs["description"]))
		announcement := alderNormalizedText(alderJSONString(attrs["announcement-message"]))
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

	title := alderJSONString(event["name"])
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
	startText := alderJSONString(firstDate["startTime"])
	if startText == "" {
		skip.Reason = "missing event start time"
		return EventCandidate{}, skip, nil
	}
	endText := alderJSONString(firstDate["endTime"])

	venue, _ := event["venue"].(map[string]any)
	locationName := alderJSONString(venue["name"])
	locationAddress := alderJSONString(venue["address"])
	location, locationRaw, ok := alderVenueEvidence(locationName, locationAddress)
	if !ok {
		skip.Reason = "unsupported venue"
		return EventCandidate{}, skip, nil
	}

	startAt, err := alderParseDateTime(startText)
	if err != nil {
		return EventCandidate{}, ParseSkip{}, fmt.Errorf("parse Alder start time for %q: %w", title, err)
	}
	endAt, err := alderOptionalEndAt(title, endText)
	if err != nil {
		return EventCandidate{}, ParseSkip{}, err
	}

	description := alderNormalizedDescription(alderJSONString(event["description"]))
	musicText := strings.Join([]string{title, description, alderNormalizedText(locationName)}, "\n")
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

func alderJSONLDEventForPage(page *url.URL, raw []byte) (map[string]any, error) {
	var nodes []map[string]any
	for _, match := range yellowArchJSONLDPattern.FindAllSubmatch(raw, -1) {
		text := strings.TrimSpace(string(match[1]))
		if text == "" {
			continue
		}
		var payload any
		if err := json.Unmarshal([]byte(text), &payload); err != nil {
			if err := json.Unmarshal([]byte(html.UnescapeString(text)), &payload); err != nil {
				return nil, fmt.Errorf("decode Alder JSON-LD: %w", err)
			}
		}
		alderCollectJSONLDEventNodes(payload, &nodes)
	}
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no schema.org event data found")
	}

	// A ticket page can also describe other events. Only accept an unlinked event on its own.
	for _, node := range nodes {
		link := alderJSONString(node["url"])
		if link == "" {
			if len(nodes) == 1 {
				return node, nil
			}
			continue
		}
		target, err := page.Parse(link)
		if err == nil && sameHostKey(target.Host) == sameHostKey(page.Host) &&
			strings.TrimRight(target.Path, "/") == strings.TrimRight(page.Path, "/") {
			return node, nil
		}
	}
	return nil, fmt.Errorf("no schema.org event matches %q", page.String())
}

func alderCollectJSONLDEventNodes(value any, nodes *[]map[string]any) {
	switch typed := value.(type) {
	case []any:
		for _, item := range typed {
			alderCollectJSONLDEventNodes(item, nodes)
		}
	case map[string]any:
		if graph, ok := typed["@graph"]; ok {
			alderCollectJSONLDEventNodes(graph, nodes)
		}
		if alderJSONLDNodeHasEventType(typed["@type"]) {
			*nodes = append(*nodes, typed)
		}
	}
}

func alderJSONLDNodeHasEventType(value any) bool {
	return yellowArchNodeHasType(value, "Event") || yellowArchNodeHasType(value, "Festival") ||
		yellowArchNodeHasType(value, "MusicEvent") || alderJSONLDNonMusicType(value)
}

func alderJSONLDNonMusicType(value any) bool {
	return yellowArchNodeHasType(value, "EducationEvent") || yellowArchNodeHasType(value, "SocialEvent")
}

func alderJSONString(value any) string {
	return alderNormalizedText(yellowArchJSONString(value))
}

func alderNormalizedText(value string) string {
	value = html.UnescapeString(strings.TrimSpace(value))
	return strings.Join(strings.Fields(value), " ")
}

func alderNormalizedDescription(value string) string {
	return semanticDescriptionText(value)
}

func alderVenueEvidence(name, address string) (string, string, bool) {
	name = alderNormalizedText(name)
	if name == "" {
		return "", "", false
	}

	if !alderVenueNameEvidence(name) {
		return "", "", false
	}

	address = alderNormalizedText(address)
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
	lower := strings.ToLower(alderNormalizedText(value))
	return strings.Join(strings.Fields(alderNonAlnumPattern.ReplaceAllString(lower, " ")), " ")
}

func alderParseDateTime(value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, fmt.Errorf("empty datetime")
	}

	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05",
		"2006-01-02T15:04",
	} {
		parsed, err := time.Parse(layout, value)
		if err == nil {
			return parsed.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported datetime %q", value)
}

func alderOptionalEndAt(title, value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", nil
	}
	endAt, err := alderParseDateTime(value)
	if err != nil {
		return "", fmt.Errorf("parse Alder end time for %q: %w", title, err)
	}
	return formatTime(endAt), nil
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
			typ := alderJSONString(obj["type"])
			id := alderJSONString(obj["id"])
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
			if alderJSONString(obj["type"]) == "events" {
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
		key := alderJSONString(obj["type"]) + "\x00" + alderJSONString(obj["id"])
		if category := included[key]; category != nil {
			if attrs, ok := category["attributes"].(map[string]any); ok {
				if name := alderJSONString(attrs["name"]); name != "" {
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
	key := alderJSONString(data["type"]) + "\x00" + alderJSONString(data["id"])
	if raw := included[key]; raw != nil {
		if attrs, ok := raw["attributes"].(map[string]any); ok {
			return alderJSONString(attrs["name"]), alderJSONString(attrs["address"])
		}
	}
	return "", ""
}

func alderJSONLDAddress(value any) string {
	switch typed := value.(type) {
	case string:
		return alderJSONString(typed)
	case map[string]any:
		parts := make([]string, 0, 5)
		for _, key := range []string{"streetAddress", "addressLocality", "addressRegion", "postalCode", "addressCountry"} {
			if part := alderJSONString(typed[key]); part != "" {
				parts = append(parts, part)
			}
		}
		return strings.Join(parts, ", ")
	default:
		return ""
	}
}

func alderJSONLDText(value any) string {
	switch typed := value.(type) {
	case string:
		return alderJSONString(typed)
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
			if text := alderJSONString(typed[key]); text != "" {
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
			if text := alderJSONString(typed[key]); text != "" {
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
