package ingest

import (
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const deliciousClamVenueName = "Delicious Clam"
const deliciousClamVenueSlug = "delicious-clam"

var (
	deliciousClamLegacySeparatorPattern = regexp.MustCompile(`(?is)\* \* \*`)
	// A bare ticket URL can follow the date in the same paragraph. Never cross another tag.
	deliciousClamListingPattern            = regexp.MustCompile(`(?is)(?:<p\b[^>]*>([^<]*))?(<a\b[^>]*>.*?</a>)`)
	deliciousClamHeadPattern               = regexp.MustCompile(`(?is)<head\b[^>]*>.*?</head>`)
	deliciousClamBodyPattern               = regexp.MustCompile(`(?is)<body\b[^>]*>(.*?)</body>`)
	deliciousClamSkiddleEventPathPattern   = regexp.MustCompile(`(?i)^/e/\d+/?$`)
	deliciousClamSkiddleWhatsOnPathPattern = regexp.MustCompile(`(?i)^/whats-on/Sheffield/Delicious-Clam/[^/]+/\d+/?$`)
	deliciousClamLongDatePattern           = regexp.MustCompile(`(?i)(?:\b(?:mon|tues|wednes|thurs|fri|sat|sun)(?:day)?\s+)?(\d{1,2})(?:st|nd|rd|th)?\s+([A-Za-z]+)\s+(20\d{2})`)
	deliciousClamSlashDatePattern          = regexp.MustCompile(`(?i)\b(\d{1,2})/(\d{1,2})/(\d{2,4})\b`)
	deliciousClamPerformanceStartsPattern  = regexp.MustCompile(`(?i)performance starts\s*(\d{1,2}(?::\d{2})?\s*(?:am|pm)|\d{2}:\d{2})`)
	deliciousClamFromPattern               = regexp.MustCompile(`(?i)\bfrom\s*(\d{1,2}(?::\d{2})?\s*(?:am|pm)|\d{2}:\d{2})`)
	deliciousClamTimePattern               = regexp.MustCompile(`(?i)\b(\d{1,2}(?::\d{2})?\s*(?:am|pm)|\d{2}:\d{2})\b`)
	deliciousClamNonMusicPattern           = regexp.MustCompile(`(?i)\b(?:comedy|films?|workshops?|markets?|talks?|quiz|quizzes|theatre|poetry)\b`)
	deliciousClamVenueFieldPattern         = regexp.MustCompile(`(?i)\b(?:venue|location)\b\s*:?\s*delicious clam\b`)
	deliciousClamVenueInSheffieldPattern   = regexp.MustCompile(`(?i)\bdelicious clam\s+in\s+sheffield\b`)
)

func ExtractDeliciousClamTicketLinks(pageURL string, body []byte, limit int) ([]string, error) {
	return extractDeliciousClamTicketLinksAt(pageURL, body, limit, time.Now())
}

func extractDeliciousClamTicketLinksAt(pageURL string, body []byte, limit int, capturedAt time.Time) ([]string, error) {
	if limit <= 0 {
		return nil, nil
	}
	if !deliciousClamOfficialEventsPage(pageURL) {
		return nil, nil
	}

	scanBody := descriptionScriptStylePattern.ReplaceAll(body, nil)
	if cut := deliciousClamLegacySeparatorPattern.FindIndex(scanBody); cut != nil {
		scanBody = scanBody[:cut[0]]
	}

	baseURL, err := url.Parse(strings.TrimSpace(pageURL))
	if err != nil {
		return nil, err
	}

	matches := deliciousClamListingPattern.FindAllSubmatch(scanBody, -1)
	seen := make(map[string]struct{}, len(matches))
	links := make([]string, 0, min(limit, len(matches)))
	for _, match := range matches {
		prefix, anchor := match[1], match[2]
		attrs := parseHTMLAttributes(string(anchor))
		resolved, ok := deliciousClamResolvedTicketURL(baseURL, attrs["href"])
		if !ok {
			continue
		}
		if !deliciousClamListingDateIsCurrentOrFuture(anchor, prefix, attrs, capturedAt) {
			continue
		}
		if _, exists := seen[resolved]; exists {
			continue
		}
		seen[resolved] = struct{}{}
		links = append(links, resolved)
		if len(links) >= limit {
			break
		}
	}
	return links, nil
}

func ParseDeliciousClamTicketPage(pageURL string, raw []byte) ParseResult {
	return parseDeliciousClamTicketPageAt(pageURL, raw, time.Now())
}

func parseDeliciousClamTicketPageAt(pageURL string, raw []byte, capturedAt time.Time) ParseResult {
	candidate, skip, err := deliciousClamTicketPageCandidate(pageURL, raw, capturedAt)
	if err != nil {
		return ParseResult{Errors: []string{err.Error()}}
	}
	if skip.Reason != "" {
		return ParseResult{Skips: []ParseSkip{skip}}
	}
	return ParseResult{Candidates: []EventCandidate{candidate}}
}

func deliciousClamOfficialEventsPage(pageURL string) bool {
	parsed, err := url.Parse(strings.TrimSpace(pageURL))
	if err != nil {
		return false
	}
	host := strings.ToLower(strings.TrimSpace(parsed.Hostname()))
	if host != "deliciousclam.co.uk" && host != "www.deliciousclam.co.uk" {
		return false
	}
	return strings.Trim(strings.ToLower(strings.TrimSpace(parsed.EscapedPath())), "/") == "events"
}

func deliciousClamResolvedTicketURL(base *url.URL, raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		return "", false
	}
	resolved := parsed
	if base != nil {
		resolved = base.ResolveReference(parsed)
	}
	if resolved.User != nil || (resolved.Scheme != "https" && resolved.Scheme != "http") {
		return "", false
	}
	path := strings.TrimSuffix(resolved.EscapedPath(), "/")
	switch strings.ToLower(strings.TrimSpace(resolved.Hostname())) {
	case "skiddle.com", "www.skiddle.com":
		if !deliciousClamSkiddleEventPathPattern.MatchString(path) && !deliciousClamSkiddleWhatsOnPathPattern.MatchString(path) {
			return "", false
		}
		resolved.Host = "www.skiddle.com"
	case "fatsoma.com", "www.fatsoma.com":
		if !fatsomaEventPathPattern.MatchString(path) {
			return "", false
		}
		resolved.Host = "www.fatsoma.com"
	default:
		return "", false
	}

	resolved.Fragment = ""
	resolved.RawFragment = ""
	resolved.RawQuery = ""
	if strings.HasSuffix(resolved.Path, "/") && resolved.Path != "/" {
		resolved.Path = strings.TrimSuffix(resolved.Path, "/")
	}
	return resolved.String(), true
}

func deliciousClamTicketPageCandidate(pageURL string, raw []byte, capturedAt time.Time) (EventCandidate, ParseSkip, error) {
	if _, ok := deliciousClamResolvedTicketURL(nil, pageURL); !ok {
		return EventCandidate{}, ParseSkip{}, fmt.Errorf("unsupported Delicious Clam ticket page URL")
	}
	page, err := url.Parse(strings.TrimSpace(pageURL))
	if err != nil {
		return EventCandidate{}, ParseSkip{}, err
	}
	node, err := ticketJSONLDEventForPage(page, raw)
	if err != nil {
		return EventCandidate{}, ParseSkip{}, err
	}
	if node != nil {
		return deliciousClamStructuredTicket(page, raw, node, capturedAt)
	}
	lines := deliciousClamEventLines(raw)
	if len(lines) == 0 {
		return EventCandidate{}, ParseSkip{}, fmt.Errorf("Delicious Clam ticket page has no event heading")
	}
	title := strings.TrimPrefix(lines[0], "# ")
	skip := ParseSkip{UID: strings.TrimSpace(pageURL), Summary: title}
	venueText, venueRaw := deliciousClamVenueEvidence(lines[1:])
	if venueText == "" {
		skip.Reason = "unsupported venue"
		return EventCandidate{}, skip, nil
	}

	// The venue panel can prove the address, but its ads and cookie prompts aren't event copy.
	for i, line := range lines {
		if strings.EqualFold(line, "## Nearby Accommodation") || strings.EqualFold(line, "## Venue") {
			lines = lines[:i]
			break
		}
	}
	if deliciousClamHasNonMusicSignal(lines) {
		skip.Reason = "non-music event"
		skip.Filtered = true
		return EventCandidate{}, skip, nil
	}
	startAt, _, multiDay, ok := deliciousClamStartAt(lines)
	if !ok {
		skip.Reason = "missing event start time"
		return EventCandidate{}, skip, nil
	}
	if multiDay {
		skip.Reason = "multi-day event"
		skip.Filtered = true
		return EventCandidate{}, skip, nil
	}
	if !deliciousClamDateIsCurrentOrFuture(startAt, capturedAt) {
		skip.Reason = "past event"
		return EventCandidate{}, skip, nil
	}

	return EventCandidate{
		UID:         strings.TrimSpace(pageURL),
		Summary:     title,
		Location:    deliciousClamVenueName,
		LocationRaw: venueRaw,
		URL:         strings.TrimSpace(pageURL),
		Status:      "Listed",
		StartAt:     formatTime(startAt),
	}, ParseSkip{}, nil
}

func deliciousClamStructuredTicket(page *url.URL, raw []byte, node map[string]any, capturedAt time.Time) (EventCandidate, ParseSkip, error) {
	candidate, skip, err := ticketJSONLDCandidate(page, raw, node, deliciousClamStructuredVenue)
	if err != nil || skip.Reason != "" {
		return candidate, skip, err
	}
	start, _ := time.Parse(time.RFC3339, candidate.StartAt)
	end, _ := time.Parse(time.RFC3339, candidate.EndAt)
	skip = ParseSkip{UID: candidate.UID, Summary: candidate.Summary}
	switch {
	case deliciousClamHasNonMusicSignal([]string{candidate.Summary, candidate.Description}):
		skip.Reason = "non-music event"
		skip.Filtered = true
	case !end.IsZero() && end.Sub(start) >= 24*time.Hour:
		skip.Reason = "multi-day event"
		skip.Filtered = true
	case !deliciousClamDateIsCurrentOrFuture(start, capturedAt):
		skip.Reason = "past event"
	default:
		return candidate, ParseSkip{}, nil
	}
	return EventCandidate{}, skip, nil
}

func deliciousClamStructuredVenue(name, address string) (string, string, bool) {
	if !strings.EqualFold(name, deliciousClamVenueName) || !deliciousClamAddress(address) {
		return "", "", false
	}
	return deliciousClamVenueName, name + ", " + address, true
}

func deliciousClamAddress(value string) bool {
	lower := strings.ToLower(value)
	return strings.Contains(lower, "12 exchange street") || strings.Contains(lower, "s2 5ts")
}

func deliciousClamCleanLines(text string) []string {
	lines := strings.Split(text, "\n")
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		line = strings.Join(strings.Fields(strings.TrimSpace(line)), " ")
		if line == "" {
			continue
		}
		out = append(out, line)
	}
	return out
}

func deliciousClamEventLines(raw []byte) []string {
	body := string(raw)
	if match := deliciousClamBodyPattern.FindStringSubmatch(body); len(match) == 2 {
		body = match[1]
	} else {
		body = deliciousClamHeadPattern.ReplaceAllString(body, " ")
	}
	lines := deliciousClamCleanLines(semanticDescriptionText(body))
	// Both providers put category navigation (including comedy and film) before the event H1.
	for i, line := range lines {
		if strings.HasPrefix(line, "# ") {
			return lines[i:]
		}
	}
	return nil
}

func deliciousClamHasNonMusicSignal(lines []string) bool {
	return deliciousClamNonMusicPattern.MatchString(strings.Join(lines, "\n"))
}

func deliciousClamVenueEvidence(lines []string) (string, string) {
	for i, line := range lines {
		switch {
		case deliciousClamAddress(line):
			if strings.EqualFold(VenueLocationEvidenceHead(line), deliciousClamVenueName) {
				return deliciousClamVenueName, line
			}
			return deliciousClamVenueName, deliciousClamVenueName + ", " + line
		case deliciousClamVenueFieldPattern.MatchString(line), deliciousClamVenueInSheffieldPattern.MatchString(line):
			return deliciousClamVenueName, deliciousClamVenueName
		case strings.EqualFold(strings.TrimSpace(line), deliciousClamVenueName) && deliciousClamNearbyAddress(lines, i):
			return deliciousClamVenueName, line
		}
	}
	return "", ""
}

func deliciousClamNearbyAddress(lines []string, index int) bool {
	for i := index + 1; i < len(lines) && i <= index+4; i++ {
		if deliciousClamAddress(lines[i]) {
			return true
		}
	}
	return false
}

func deliciousClamStartAt(lines []string) (time.Time, int, bool, bool) {
	var (
		firstDate     time.Time
		firstDateText string
		firstIndex    = -1
		multiDay      bool
	)
	seenDates := make(map[string]struct{})

	for i, line := range lines {
		dateText, ok := deliciousClamDateText(line)
		if !ok {
			continue
		}
		date, err := deliciousClamParseDate(dateText)
		if err != nil {
			return time.Time{}, 0, false, false
		}
		key := date.Format("2006-01-02")
		if firstIndex < 0 {
			firstDate = date
			firstDateText = dateText
			firstIndex = i
		} else if key != firstDate.Format("2006-01-02") {
			multiDay = true
		}
		seenDates[key] = struct{}{}
	}

	if len(seenDates) == 0 || firstIndex < 0 {
		return time.Time{}, 0, false, false
	}
	if multiDay || len(seenDates) > 1 {
		return time.Time{}, firstIndex, true, true
	}

	timeText := deliciousClamTimeText(lines, firstIndex)
	if timeText == "" {
		return time.Time{}, firstIndex, false, false
	}

	startAt, err := deliciousClamParseDateTime(firstDateText, timeText)
	if err != nil {
		return time.Time{}, 0, false, false
	}
	return startAt, firstIndex, false, true
}

func deliciousClamDateText(line string) (string, bool) {
	if match := deliciousClamLongDatePattern.FindStringSubmatch(line); len(match) == 4 {
		return strings.Join([]string{match[1], match[2], match[3]}, " "), true
	}
	if match := deliciousClamSlashDatePattern.FindStringSubmatch(line); len(match) == 4 {
		day := strings.TrimLeft(match[1], "0")
		if day == "" {
			day = "0"
		}
		month := strings.TrimLeft(match[2], "0")
		if month == "" {
			month = "0"
		}
		year := match[3]
		if len(year) == 2 {
			year = "20" + year
		}
		return strings.Join([]string{day, month, year}, "/"), true
	}
	return "", false
}

func deliciousClamListingDateIsCurrentOrFuture(anchor, prefix []byte, attrs map[string]string, now time.Time) bool {
	fields := []string{
		semanticDescriptionText(string(anchor)),
		attrs["aria-label"],
		attrs["title"],
		semanticInlineText(string(prefix)),
	}
	for _, field := range fields {
		dateText, ok := deliciousClamDateText(field)
		if !ok {
			continue
		}
		date, err := deliciousClamParseDate(dateText)
		if err != nil {
			continue
		}
		return deliciousClamDateIsCurrentOrFuture(date, now)
	}
	return false
}

func deliciousClamDateIsCurrentOrFuture(value time.Time, now time.Time) bool {
	loc := deliciousClamLondonLocation()
	localValue := value.In(loc)
	localNow := now.In(loc)
	eventDate := time.Date(localValue.Year(), localValue.Month(), localValue.Day(), 0, 0, 0, 0, loc)
	today := time.Date(localNow.Year(), localNow.Month(), localNow.Day(), 0, 0, 0, 0, loc)
	return !eventDate.Before(today)
}

func deliciousClamTimeText(lines []string, dateIndex int) string {
	for i := dateIndex; i < len(lines) && i < dateIndex+5; i++ {
		if timeText := deliciousClamPreferredTimeText(lines[i]); timeText != "" {
			return timeText
		}
	}
	return ""
}

func deliciousClamPreferredTimeText(line string) string {
	for _, pattern := range []*regexp.Regexp{
		deliciousClamPerformanceStartsPattern,
		deliciousClamFromPattern,
		deliciousClamTimePattern,
	} {
		match := pattern.FindStringSubmatch(line)
		if len(match) < 2 {
			continue
		}
		return deliciousClamNormalizeClockText(match[1])
	}
	return ""
}

func deliciousClamNormalizeClockText(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	value = strings.ReplaceAll(value, " ", "")
	value = strings.ReplaceAll(value, ".", ":")
	return value
}

func deliciousClamParseDateTime(dateText, timeText string) (time.Time, error) {
	date, err := deliciousClamParseDate(dateText)
	if err != nil {
		return time.Time{}, err
	}
	hour, minute, err := deliciousClamParseClock(timeText)
	if err != nil {
		return time.Time{}, err
	}
	loc := deliciousClamLondonLocation()
	return time.Date(date.Year(), date.Month(), date.Day(), hour, minute, 0, 0, loc), nil
}

func deliciousClamParseDate(value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	value = strings.TrimSuffix(value, ".")
	if strings.HasPrefix(strings.ToLower(value), "on ") {
		value = strings.TrimSpace(value[3:])
	}
	value = strings.TrimSpace(value)

	loc := deliciousClamLondonLocation()

	if match := deliciousClamSlashDatePattern.FindStringSubmatch(value); len(match) == 4 {
		day, err := strconv.Atoi(strings.TrimLeft(match[1], "0"))
		if err != nil {
			return time.Time{}, err
		}
		month, err := strconv.Atoi(strings.TrimLeft(match[2], "0"))
		if err != nil {
			return time.Time{}, err
		}
		year, err := strconv.Atoi(match[3])
		if err != nil {
			return time.Time{}, err
		}
		if year < 100 {
			year += 2000
		}
		return time.Date(year, time.Month(month), day, 0, 0, 0, 0, loc), nil
	}

	normalized := value
	if match := deliciousClamLongDatePattern.FindStringSubmatch(value); len(match) == 4 {
		normalized = strings.Join([]string{match[1], match[2], match[3]}, " ")
	}
	normalized = strings.TrimSpace(normalized)
	for _, layout := range []string{"2 January 2006", "2 Jan 2006"} {
		parsed, err := time.ParseInLocation(layout, normalized, loc)
		if err == nil {
			return parsed, nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported Delicious Clam date %q", value)
}

func deliciousClamLondonLocation() *time.Location {
	loc, err := time.LoadLocation("Europe/London")
	if err != nil {
		return time.UTC
	}
	return loc
}

func deliciousClamParseClock(value string) (int, int, error) {
	value = deliciousClamNormalizeClockText(value)
	if value == "" {
		return 0, 0, fmt.Errorf("empty time")
	}

	if strings.HasSuffix(value, "am") || strings.HasSuffix(value, "pm") {
		trimmed := strings.TrimSuffix(strings.TrimSuffix(value, "am"), "pm")
		if trimmed == "" {
			return 0, 0, fmt.Errorf("invalid time %q", value)
		}
		hour, minute, err := deliciousClamParseClockHMM(trimmed)
		if err != nil {
			return 0, 0, err
		}
		if strings.HasSuffix(value, "pm") && hour != 12 {
			hour += 12
		}
		if strings.HasSuffix(value, "am") && hour == 12 {
			hour = 0
		}
		return hour, minute, nil
	}

	return deliciousClamParseClockHMM(value)
}

func deliciousClamParseClockHMM(value string) (int, int, error) {
	parts := strings.Split(value, ":")
	switch len(parts) {
	case 1:
		hour, err := strconv.Atoi(parts[0])
		if err != nil {
			return 0, 0, err
		}
		return hour, 0, nil
	case 2:
		hour, err := strconv.Atoi(parts[0])
		if err != nil {
			return 0, 0, err
		}
		minute, err := strconv.Atoi(parts[1])
		if err != nil {
			return 0, 0, err
		}
		return hour, minute, nil
	default:
		return 0, 0, fmt.Errorf("unsupported time %q", value)
	}
}
