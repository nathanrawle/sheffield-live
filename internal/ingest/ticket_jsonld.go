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

var skiddlePerformancePattern = regexp.MustCompile(`(?i)>\s*[^<>]*?\(Performance starts\s+([^)<>]+)\)\s*<`)

func ticketJSONLDCandidate(page *url.URL, raw []byte, node map[string]any, venueEvidence func(string, string) (string, string, bool)) (EventCandidate, ParseSkip, error) {
	pageURL := page.String()
	title := ticketJSONString(node["name"])
	skip := ParseSkip{UID: pageURL, Summary: title}
	if title == "" {
		skip.Reason = "missing event title"
		return EventCandidate{}, skip, nil
	}

	place, _ := node["location"].(map[string]any)
	location, locationRaw, ok := venueEvidence(ticketJSONString(place["name"]), ticketJSONLDAddress(place["address"]))
	if !ok {
		skip.Reason = "unsupported venue"
		return EventCandidate{}, skip, nil
	}

	startText := ticketJSONString(node["startDate"])
	if startText == "" {
		skip.Reason = "missing event start time"
		return EventCandidate{}, skip, nil
	}
	startAt, err := parseTicketDateTime(startText)
	if err != nil {
		return EventCandidate{}, ParseSkip{}, fmt.Errorf("parse ticket start time for %q: %w", title, err)
	}
	endAt, err := ticketOptionalEndAt(title, ticketJSONString(node["endDate"]))
	if err != nil {
		return EventCandidate{}, ParseSkip{}, err
	}

	if endAt != "" && endAt <= formatTime(startAt) {
		return EventCandidate{}, ParseSkip{}, fmt.Errorf("ticket end time precedes or equals the start for %q", title)
	}
	status := strings.TrimRight(ticketJSONString(node["eventStatus"]), "/")
	if strings.EqualFold(status, "EventCancelled") || strings.HasSuffix(status, "/EventCancelled") {
		skip.Reason = "cancelled"
		skip.Filtered = true
		return EventCandidate{}, skip, nil
	}
	if ticketJSONLDNonMusicType(node["@type"]) {
		skip.Reason = "non-music event"
		skip.Filtered = true
		return EventCandidate{}, skip, nil
	}
	description := semanticDescriptionText(yellowArchJSONString(node["description"]))
	if sameHostKey(page.Hostname()) == "skiddle.com" {
		startAt, err = skiddlePerformanceStart(raw, startAt, endAt)
		if err != nil {
			return EventCandidate{}, ParseSkip{}, fmt.Errorf("parse ticket performance time for %q: %w", title, err)
		}
	}

	candidate := EventCandidate{
		UID:         pageURL,
		Summary:     title,
		Description: description,
		Location:    location,
		LocationRaw: locationRaw,
		URL:         pageURL,
		Status:      "Listed",
		StartAt:     formatTime(startAt),
		EndAt:       endAt,
	}
	// Page-wide artwork can belong to the ticket provider or a related event.
	if poster := jsonLDImageURL(node["image"]); poster != "" {
		candidate.ImageSourceURL = resolveImageSourceURL(pageURL, poster)
		candidate.ImageAlt = title
	}
	return candidate, ParseSkip{}, nil
}

func skiddlePerformanceStart(raw []byte, doors time.Time, endAt string) (time.Time, error) {
	// Skiddle's JSON-LD gives doors even when the ticket page lists a later performance.
	match := skiddlePerformancePattern.FindSubmatch(raw)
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

func ticketJSONLDEventForPage(page *url.URL, raw []byte) (map[string]any, error) {
	return ticketJSONLDEventForPageWithTypes(page, raw, ticketJSONLDNodeHasEventType)
}

func ticketJSONLDEventForPageWithTypes(page *url.URL, raw []byte, isEventType func(any) bool) (map[string]any, error) {
	var nodes []map[string]any
	var decodeErr error
	for _, match := range yellowArchJSONLDPattern.FindAllSubmatch(raw, -1) {
		text := strings.TrimSpace(string(match[1]))
		if text == "" {
			continue
		}
		var payload any
		if err := json.Unmarshal([]byte(text), &payload); err != nil {
			if err := json.Unmarshal([]byte(html.UnescapeString(text)), &payload); err != nil {
				// Ticket providers publish navigation and event data in separate blocks.
				decodeErr = fmt.Errorf("decode ticket JSON-LD: %w", err)
				continue
			}
		}
		ticketCollectJSONLDEventNodes(payload, &nodes, isEventType)
	}
	if len(nodes) == 0 {
		return nil, decodeErr
	}

	// A ticket page can also describe other events. Only accept an unlinked event on its own.
	for _, node := range nodes {
		link := ticketJSONString(node["url"])
		if link == "" {
			if len(nodes) == 1 && decodeErr == nil {
				return node, nil
			}
			continue
		}
		target, err := page.Parse(link)
		if err == nil && target.User == nil && (target.Scheme == "https" || target.Scheme == "http") &&
			sameHostKey(target.Host) == sameHostKey(page.Host) &&
			strings.TrimRight(target.Path, "/") == strings.TrimRight(page.Path, "/") {
			return node, nil
		}
	}
	return nil, fmt.Errorf("no schema.org event matches the ticket page")
}

func ticketCollectJSONLDEventNodes(value any, nodes *[]map[string]any, isEventType func(any) bool) {
	switch typed := value.(type) {
	case []any:
		for _, item := range typed {
			ticketCollectJSONLDEventNodes(item, nodes, isEventType)
		}
	case map[string]any:
		if graph, ok := typed["@graph"]; ok {
			ticketCollectJSONLDEventNodes(graph, nodes, isEventType)
		}
		if isEventType(typed["@type"]) {
			*nodes = append(*nodes, typed)
		}
	}
}

func ticketJSONLDNodeHasEventType(value any) bool {
	return yellowArchNodeHasType(value, "Event") || yellowArchNodeHasType(value, "Festival") ||
		yellowArchNodeHasType(value, "MusicEvent") || ticketJSONLDNonMusicType(value)
}

func ticketJSONLDNonMusicType(value any) bool {
	return yellowArchNodeHasType(value, "EducationEvent") || yellowArchNodeHasType(value, "SocialEvent")
}

func ticketJSONLDAddress(value any) string {
	switch typed := value.(type) {
	case string:
		return ticketJSONString(typed)
	case map[string]any:
		parts := make([]string, 0, 5)
		for _, key := range []string{"streetAddress", "addressLocality", "addressRegion", "postalCode", "addressCountry"} {
			if part := ticketJSONString(typed[key]); part != "" {
				parts = append(parts, part)
			}
		}
		return strings.Join(parts, ", ")
	default:
		return ""
	}
}

func parseTicketDateTime(value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, fmt.Errorf("empty datetime")
	}
	if parsed, err := time.Parse(time.RFC3339, value); err == nil {
		return parsed.UTC(), nil
	}
	if parsed, err := time.Parse("2006-01-02T15:04Z07:00", value); err == nil {
		return parsed.UTC(), nil
	}
	loc, err := time.LoadLocation("Europe/London")
	if err != nil {
		return time.Time{}, err
	}
	for _, layout := range []string{
		"2006-01-02T15:04:05",
		"2006-01-02T15:04",
	} {
		parsed, err := time.ParseInLocation(layout, value, loc)
		if err == nil {
			return parsed.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported ticket datetime %q", value)
}

func ticketOptionalEndAt(title, value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", nil
	}
	endAt, err := parseTicketDateTime(value)
	if err != nil {
		return "", fmt.Errorf("parse ticket end time for %q: %w", title, err)
	}
	return formatTime(endAt), nil
}

func ticketJSONString(value any) string {
	return ticketNormalizedText(yellowArchJSONString(value))
}

func ticketNormalizedText(value string) string {
	value = html.UnescapeString(strings.TrimSpace(value))
	return strings.Join(strings.Fields(value), " ")
}
