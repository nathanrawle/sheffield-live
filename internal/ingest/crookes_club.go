package ingest

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const crookesClubVenueName = "Crookes Club"
const crookesClubConcertRoomName = "Concert Room"
const crookesClubLoungeRoomName = "Lounge"

var (
	crookesClubTicketPath        = regexp.MustCompile(`^/f/[0-9]+/?$`)
	crookesClubTicketInfo        = regexp.MustCompile(`(?is)<h2\b[^>]*>\s*Event information\s*</h2>\s*<main\b[^>]*>(.*?)</main>`)
	crookesClubTicketSubtitle    = regexp.MustCompile(`(?is)<p\b[^>]*\sclass=["']subtitle["'][^>]*>(.*?)</p>`)
	crookesClubTicketBreak       = regexp.MustCompile(`(?i)<br\s*/?>[ \t]*\r?\n`)
	crookesClubHeadingPattern    = regexp.MustCompile(`(?is)<h[1-6]\b[^>]*>(.*?)</h[1-6]>`)
	crookesClubHiddenTextPattern = regexp.MustCompile(`(?is)<div\b[^>]*\saria-hidden\s*=\s*["']true["'][^>]*>[^<]*</div>`)
	crookesClubDatePattern       = regexp.MustCompile(`(?i)\b(?:(?:mon|tues|wednes|thurs|fri|satur|sun)day\s*)?(\d{1,2})(?:st|nd|rd|th)?\s+([A-Za-z]+)(?:\s+(20\d{2}))?\b`)
	crookesClubTimePattern       = regexp.MustCompile(`(?i)\b(\d{1,2}(?::\d{2})?\s*[ap]m|\d{2}:\d{2})\b`)
	crookesClubYearPattern       = regexp.MustCompile(`\b(20\d{2})\b`)
	crookesClubLoungeTimeSupport = regexp.MustCompile(`(?i)live music starts at\s*8:45\s*pm`)
)

// The first matching rule determines the skip reason, regardless of text order.
var crookesClubHomepageFilters = []struct {
	pattern *regexp.Regexp
	reason  string
}{
	{regexp.MustCompile(`(?i)\b(?:england vs|panama)\b`), "non-music social event"},
	{regexp.MustCompile(`(?i)\bcomedy\b`), "comedy"},
	{regexp.MustCompile(`(?i)\b(?:quiz|bingo|snooker|pool|bowls|football)\b`), "non-music social event"},
}

func ParseCrookesClubSourcePage(pageURL string, raw []byte, limit int) ParseResult {
	page, err := url.Parse(strings.TrimSpace(pageURL))
	if err != nil {
		return ParseResult{Errors: []string{err.Error()}}
	}
	var result ParseResult
	switch {
	case crookesClubTicketPage(page):
		return parseCrookesClubTicket(page, raw)
	case sameHostKey(page.Host) != "crookesclub.co.uk":
		return ParseResult{Errors: []string{"unsupported Crookes Club page"}}
	case strings.TrimSuffix(page.EscapedPath(), "/") == "/events":
		// The index gives dates only. Each linked provider page supplies the actual start.
		_, err := crookesClubEventsSection(raw)
		if err != nil {
			return ParseResult{Errors: []string{err.Error()}}
		}
		return ParseResult{DiscoveryOnly: true}
	case strings.TrimSuffix(page.EscapedPath(), "/") == "/lounge-live-music":
		result = parseCrookesClubLoungePage(pageURL, raw)
	default:
		result = parseCrookesClubHomepagePage(pageURL, raw)
	}
	if len(result.Candidates) == 0 && len(result.Skips) == 0 && len(result.Errors) == 0 {
		result.Errors = append(result.Errors, "no recognizable Crookes Club listings found")
	}
	return limitParseResult(result, limit)
}

func ExtractCrookesClubSecondaryPages(pageURL string, raw []byte, limit int) ([]string, error) {
	if limit <= 0 {
		return nil, nil
	}

	base, err := url.Parse(strings.TrimSpace(pageURL))
	if err != nil {
		return nil, err
	}
	if sameHostKey(base.Host) != "crookesclub.co.uk" || base.User != nil || base.Scheme != "https" {
		return nil, nil
	}
	switch strings.TrimSuffix(base.EscapedPath(), "/") {
	case "":
		links := []string{base.ResolveReference(&url.URL{Path: "/lounge-live-music"}).String()}
		// Reserve room for a ticket after the two venue pages.
		if limit < 3 {
			return links, nil
		}
		events, err := ExtractSameHostLinks(pageURL, raw, 1, func(u *url.URL) bool {
			return u.Scheme == "https" && u.User == nil && strings.TrimSuffix(u.EscapedPath(), "/") == "/events"
		})
		if err != nil {
			return nil, err
		}
		if len(events) > 0 {
			links = append(links, base.ResolveReference(&url.URL{Path: "/events"}).String())
		}
		return links, nil
	case "/events":
		section, err := crookesClubEventsSection(raw)
		if err != nil {
			return nil, err
		}
		var links []string
		for _, match := range htmlAnchorTagPattern.FindAll(section, -1) {
			attrs := parseHTMLAttributes(string(match))
			ticket, err := url.Parse(attrs["href"])
			if err != nil || !crookesClubTicketPage(ticket) {
				continue
			}
			link := "https://wegottickets.com" + strings.TrimSuffix(ticket.Path, "/")
			links = appendUniqueStringsWithLimit(links, limit, link)
			if len(links) == limit {
				break
			}
		}
		return links, nil
	}
	return nil, nil
}

func crookesClubEventsSection(raw []byte) ([]byte, error) {
	section, err := crookesClubSection(raw, "Events", "Copyright")
	if err != nil {
		return nil, err
	}
	if !crookesClubHeadingPattern.Match(section) || !crookesClubDatePattern.Match(section) {
		return nil, fmt.Errorf("no dated Crookes Club events found")
	}
	return section, nil
}

func crookesClubTicketPage(page *url.URL) bool {
	return page.Scheme == "https" && page.User == nil && sameHostKey(page.Host) == "wegottickets.com" && crookesClubTicketPath.MatchString(page.EscapedPath())
}

func parseCrookesClubTicket(page *url.URL, raw []byte) ParseResult {
	node, err := ticketJSONLDEventForPage(page, raw)
	if err != nil {
		return ParseResult{Errors: []string{err.Error()}}
	}
	if node == nil {
		return ParseResult{Errors: []string{"no Crookes Club ticket event data found"}}
	}
	candidate, skip, err := ticketJSONLDCandidate(page, raw, node, crookesClubTicketVenue)
	if err != nil {
		return ParseResult{Errors: []string{err.Error()}}
	}
	if skip.Reason != "" {
		return ParseResult{Skips: []ParseSkip{skip}}
	}
	if !yellowArchNodeHasType(node["@type"], "MusicEvent") {
		return ParseResult{Skips: []ParseSkip{{UID: candidate.UID, Summary: candidate.Summary, Reason: "missing music signal", Filtered: true}}}
	}
	if description := crookesClubTicketDescription(raw); description != "" {
		candidate.Description = description
	}
	return ParseResult{Candidates: []EventCandidate{candidate}}
}

func crookesClubTicketDescription(raw []byte) string {
	// WeGotTickets strips line breaks from JSON-LD and emits both <br> and a newline in HTML.
	info := crookesClubTicketInfo.FindSubmatch(raw)
	if info == nil {
		return ""
	}
	body := semanticDescriptionText(crookesClubTicketBreak.ReplaceAllString(string(info[1]), "<br>"))
	if subtitle := crookesClubTicketSubtitle.FindSubmatch(raw); subtitle != nil && body != "" {
		return strings.TrimSpace(semanticDescriptionText(string(subtitle[1])) + "\n\n" + body)
	}
	return body
}

func crookesClubTicketVenue(name, address string) (string, string, bool) {
	if !strings.EqualFold(name, "Sheffield Crookes Social Club") && !strings.EqualFold(name, "Crookes Social Club") {
		return "", "", false
	}
	if !strings.Contains(strings.ToUpper(address), "S10 1TD") {
		return "", "", false
	}
	// Provisional venues also take their slug from the first part of the address.
	return crookesClubVenueName, crookesClubVenueName + ", " + address, true
}

func parseCrookesClubHomepagePage(pageURL string, raw []byte) ParseResult {
	section, err := crookesClubSection(raw, "UPCOMING DATES FOR YOUR DIARY", "What We Offer")
	if err != nil {
		return ParseResult{Errors: []string{err.Error()}}
	}

	matches := crookesClubHeadingPattern.FindAllSubmatchIndex(section, -1)
	if len(matches) == 0 {
		return ParseResult{Errors: []string{"no Crookes Club homepage event headings found"}}
	}

	var result ParseResult
	seen := make(map[string]struct{}, len(matches))
	for i, match := range matches {
		// Historical UIDs include HTML entities. Display titles are decoded after parsing.
		heading := string(section[match[2]:match[3]])
		title := crookesClubCleanText(labeledFieldTagPattern.ReplaceAllString(heading, ""))
		if title == "" {
			continue
		}
		bodyEnd := len(section)
		if i+1 < len(matches) {
			bodyEnd = matches[i+1][0]
		}
		body := section[match[1]:bodyEnd]
		// The layout includes hidden copies of headings, sometimes from a different card.
		lines := crookesClubCleanLines(crookesClubHiddenTextPattern.ReplaceAll(body, nil))
		if len(lines) == 0 {
			continue
		}

		candidate, skip, ok, err := crookesClubHomepageCandidate(pageURL, title, lines)
		if err != nil {
			result.Errors = append(result.Errors, err.Error())
			continue
		}
		if !ok {
			continue
		}
		if skip.Reason != "" {
			result.Skips = append(result.Skips, skip)
			continue
		}
		if _, exists := seen[candidate.UID]; exists {
			continue
		}
		seen[candidate.UID] = struct{}{}
		result.Candidates = append(result.Candidates, candidate)
	}
	return result
}

func parseCrookesClubLoungePage(pageURL string, raw []byte) ParseResult {
	section, err := crookesClubSection(raw, "Upcoming Artistes", "Copyright")
	if err != nil {
		return ParseResult{Errors: []string{err.Error()}}
	}

	lines := crookesClubCleanLines(section)
	if len(lines) == 0 {
		return ParseResult{Errors: []string{"no Crookes Club lounge rows found"}}
	}
	defaultTime, hasDefaultTime := crookesClubLoungeDefaultTime(raw)

	var result ParseResult
	seen := make(map[string]struct{}, len(lines))
	for i := 0; i < len(lines); i++ {
		dateLine := crookesClubCleanText(lines[i])
		if !crookesClubIsLoungeDateLine(dateLine) {
			continue
		}

		artistLine, nextIndex := crookesClubNextNonEmptyLine(lines, i+1)
		if artistLine == "" || crookesClubDateOnly(artistLine) {
			result.Skips = append(result.Skips, ParseSkip{Reason: "missing artist"})
			continue
		}

		candidate, skip, ok, err := crookesClubLoungeCandidate(pageURL, dateLine, artistLine, defaultTime, hasDefaultTime, lines[i:nextIndex])
		if err != nil {
			result.Errors = append(result.Errors, err.Error())
			continue
		}
		if !ok {
			continue
		}
		if skip.Reason != "" {
			result.Skips = append(result.Skips, skip)
			continue
		}
		if _, exists := seen[candidate.UID]; exists {
			continue
		}
		seen[candidate.UID] = struct{}{}
		result.Candidates = append(result.Candidates, candidate)
		i = nextIndex - 1
	}
	return result
}

func crookesClubHomepageCandidate(pageURL, title string, lines []string) (EventCandidate, ParseSkip, bool, error) {
	skip := ParseSkip{Summary: title}
	combined := title + "\n" + strings.Join(lines, "\n")
	for _, filter := range crookesClubHomepageFilters {
		if filter.pattern.MatchString(combined) {
			skip.Filtered = true
			skip.Reason = filter.reason
			return EventCandidate{}, skip, true, nil
		}
	}

	dateLine, dateIndex := crookesClubFindDateLine(lines)
	if dateLine == "" {
		skip.Reason = "missing event date"
		return EventCandidate{}, skip, true, nil
	}

	yearText := crookesClubFindYear(lines[dateIndex:])
	if yearText == "" {
		yearText = crookesClubFindYear(lines)
	}
	if yearText == "" {
		skip.Reason = "missing deterministic year"
		skip.Filtered = crookesClubDateOnly(dateLine)
		return EventCandidate{}, skip, true, nil
	}

	timeText := crookesClubFindTime(lines[dateIndex:])
	if timeText == "" {
		timeText = crookesClubFindTime(lines)
	}
	if timeText == "" {
		skip.Reason = "missing event start time"
		skip.Filtered = crookesClubDateOnlyCard(lines, dateIndex)
		return EventCandidate{}, skip, true, nil
	}

	startAt, err := crookesClubStartAt(dateLine, yearText, timeText)
	if err != nil {
		return EventCandidate{}, ParseSkip{}, false, fmt.Errorf("parse Crookes Club homepage date for %q: %w", title, err)
	}

	candidate := crookesClubBaseCandidate(pageURL, title, crookesClubConcertRoomName, "concert-room", startAt)
	return candidate, ParseSkip{}, true, nil
}

func crookesClubLoungeCandidate(pageURL, dateLine, artistLine, defaultTime string, hasDefaultTime bool, lines []string) (EventCandidate, ParseSkip, bool, error) {
	title := crookesClubCleanText(artistLine)
	skip := ParseSkip{Summary: title}
	if title == "" {
		skip.Reason = "missing artist"
		return EventCandidate{}, skip, true, nil
	}

	yearText := crookesClubFindYear([]string{dateLine})
	if yearText == "" {
		skip.Reason = "missing deterministic year"
		skip.Filtered = crookesClubDateOnly(dateLine)
		return EventCandidate{}, skip, true, nil
	}

	timeText := crookesClubFindTime(lines)
	if timeText == "" && hasDefaultTime {
		timeText = defaultTime
	}
	if timeText == "" {
		skip.Reason = "missing event start time"
		return EventCandidate{}, skip, true, nil
	}

	startAt, err := crookesClubStartAt(dateLine, yearText, timeText)
	if err != nil {
		return EventCandidate{}, ParseSkip{}, false, fmt.Errorf("parse Crookes Club lounge date for %q: %w", title, err)
	}

	candidate := crookesClubBaseCandidate(pageURL, title, crookesClubLoungeRoomName, "lounge", startAt)
	return candidate, ParseSkip{}, true, nil
}

func crookesClubBaseCandidate(pageURL, title, roomName, roomSlug string, startAt time.Time) EventCandidate {
	return EventCandidate{
		UID:         crookesClubEventUID(roomSlug, title, startAt),
		Summary:     crookesClubCleanText(title),
		Location:    crookesClubVenueName,
		LocationRaw: crookesClubVenueName,
		RoomText:    roomName,
		Rooms: []RoomCandidate{{
			Slug: roomSlug,
			Name: roomName,
		}},
		URL:     strings.TrimSpace(pageURL),
		Status:  "Listed",
		StartAt: formatTime(startAt),
	}
}

func crookesClubSection(raw []byte, startMarker, endMarker string) ([]byte, error) {
	start, err := crookesClubHeadingBoundary(raw, startMarker, true)
	if err != nil {
		return nil, err
	}
	end, err := crookesClubHeadingBoundary(raw[start:], endMarker, false)
	if err != nil {
		fallbackEnd := crookesClubTextBoundary(raw[start:], endMarker)
		if fallbackEnd < 0 {
			return nil, err
		}
		end = fallbackEnd
	}
	return raw[start : start+end], nil
}

func crookesClubHeadingBoundary(raw []byte, marker string, after bool) (int, error) {
	for _, loc := range crookesClubHeadingPattern.FindAllSubmatchIndex(raw, -1) {
		text := crookesClubCleanText(labeledFieldText(raw[loc[2]:loc[3]]))
		if !strings.EqualFold(text, marker) {
			continue
		}
		if after {
			return loc[1], nil
		}
		return loc[0], nil
	}
	return 0, fmt.Errorf("missing Crookes Club section marker %q", marker)
}

func crookesClubTextBoundary(raw []byte, marker string) int {
	idx := strings.Index(strings.ToLower(string(raw)), strings.ToLower(strings.TrimSpace(marker)))
	return idx
}

func crookesClubCleanLines(raw []byte) []string {
	lines := strings.Split(labeledFieldText(raw), "\n")
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		line = crookesClubCleanText(line)
		if line == "" {
			continue
		}
		switch strings.ToLower(line) {
		case "image":
			continue
		}
		out = append(out, line)
	}
	return out
}

func crookesClubCleanText(value string) string {
	return strings.Join(strings.Fields(strings.TrimSpace(value)), " ")
}

func crookesClubIsLoungeDateLine(line string) bool {
	return crookesClubDatePattern.MatchString(strings.TrimSpace(line))
}

// An unfamiliar line could contain a start time in a new format.
func crookesClubDateOnlyCard(lines []string, dateIndex int) bool {
	for i, line := range lines {
		if i == dateIndex || strings.EqualFold(line, "Tickets") || strings.HasPrefix(strings.ToLower(line), "tickets from") {
			continue
		}
		return false
	}
	return crookesClubDateOnly(lines[dateIndex])
}

func crookesClubDateOnly(line string) bool {
	match := crookesClubDatePattern.FindStringSubmatch(line)
	if match == nil || match[0] != line {
		return false
	}
	date := strings.TrimSpace(strings.Join(match[1:], " "))
	for _, layout := range []string{"2 Jan", "2 January", "2 Jan 2006", "2 January 2006"} {
		if _, err := time.Parse(layout, date); err == nil {
			return true
		}
	}
	return false
}

func crookesClubFindDateLine(lines []string) (string, int) {
	for i, line := range lines {
		if crookesClubIsLoungeDateLine(line) {
			return crookesClubCleanText(line), i
		}
	}
	return "", -1
}

func crookesClubFindYear(lines []string) string {
	for _, line := range lines {
		if match := crookesClubYearPattern.FindStringSubmatch(line); len(match) == 2 {
			return match[1]
		}
	}
	return ""
}

func crookesClubFindTime(lines []string) string {
	for _, line := range lines {
		if match := crookesClubTimePattern.FindStringSubmatch(line); len(match) == 2 {
			return strings.ToLower(crookesClubCleanText(match[1]))
		}
	}
	return ""
}

func crookesClubLoungeDefaultTime(raw []byte) (string, bool) {
	if !crookesClubLoungeTimeSupport.Match(raw) {
		return "", false
	}
	return "20:45", true
}

func crookesClubStartAt(dateLine, yearText, timeText string) (time.Time, error) {
	dateMatch := crookesClubDatePattern.FindStringSubmatch(strings.TrimSpace(dateLine))
	if len(dateMatch) != 4 {
		return time.Time{}, fmt.Errorf("unable to parse date line %q", dateLine)
	}
	day := dateMatch[1]
	month := dateMatch[2]
	year := strings.TrimSpace(dateMatch[3])
	if year == "" {
		year = strings.TrimSpace(yearText)
	}
	if year == "" {
		return time.Time{}, fmt.Errorf("missing year in %q", dateLine)
	}

	tm, err := crookesClubParseClock(timeText)
	if err != nil {
		return time.Time{}, err
	}

	clock := tm.Format("15:04")
	for _, layout := range []string{"2 Jan 2006 15:04", "2 January 2006 15:04"} {
		start, parseErr := time.ParseInLocation(layout, day+" "+month+" "+year+" "+clock, crookesClubLondonLocation())
		if parseErr == nil {
			return start.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("parse date %q with month %q", dateLine, month)
}

func crookesClubNormalizeClock(value string) string {
	value = strings.ToLower(crookesClubCleanText(value))
	value = strings.ReplaceAll(value, " ", "")
	return value
}

func crookesClubParseClock(value string) (time.Time, error) {
	normalized := crookesClubNormalizeClock(value)
	for _, layout := range []string{"3:04pm", "3pm", "15:04"} {
		tm, err := time.ParseInLocation(layout, normalized, crookesClubLondonLocation())
		if err == nil {
			return tm, nil
		}
	}
	return time.Time{}, fmt.Errorf("parse time %q", value)
}

func crookesClubLondonLocation() *time.Location {
	loc, err := time.LoadLocation("Europe/London")
	if err != nil {
		return time.UTC
	}
	return loc
}

func crookesClubEventUID(roomSlug, title string, startAt time.Time) string {
	normalizedTitle := strings.ToLower(crookesClubCleanText(title))
	return strings.Join([]string{
		CrookesClubSource,
		roomSlug,
		normalizedTitle,
		startAt.UTC().Format(time.RFC3339),
	}, "|")
}

func crookesClubNextNonEmptyLine(lines []string, start int) (string, int) {
	for i := start; i < len(lines); i++ {
		if line := crookesClubCleanText(lines[i]); line != "" {
			return line, i + 1
		}
	}
	return "", len(lines)
}
