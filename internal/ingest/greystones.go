package ingest

import (
	"errors"
	"fmt"
	"html"
	"net/url"
	"regexp"
	"strings"
	"time"
)

var greystonesAnchorPattern = regexp.MustCompile(`(?is)<a\b[^>]*>`)
var greystonesMonthPathPattern = regexp.MustCompile(`^/(january|february|march|april|may|june|july|august|september|october|november|december)/?$`)
var greystonesTitlePattern = regexp.MustCompile(`(?is)<h1\b[^>]*>(.*?)</h1>`)
var greystonesFooterPattern = regexp.MustCompile(`(?i)<footer\b`)
var greystonesTicketHeading = regexp.MustCompile(`(?is)^\s*<a\b[^>]*>\s*<img\b[^>]*>\s*</a>\s*$`)
var greystonesMultipleTimes = regexp.MustCompile(`(?i)^(?:1[0-2]|0?[1-9])(?:[:.][0-5]\d)?\s*(?:am|pm)?\s*(?:&|and)\s*(?:1[0-2]|0?[1-9])(?:[:.][0-5]\d)?\s*(?:am|pm)$`)
var errGreystonesMultipleTimes = errors.New("multiple explicit start times")
var greystonesHeadingPattern = regexp.MustCompile(`(?is)<h[134]\b[^>]*>.*?</h[134]>`)
var greystonesMetaPattern = regexp.MustCompile(`(?is)<h[34]\b[^>]*>(.*?)</h[34]>`)
var greystonesParagraphPattern = regexp.MustCompile(`(?is)<p\b[^>]*>(.*?)</p>`)
var greystonesPageYearPattern = regexp.MustCompile(`(?i)\b(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{4})\b`)
var greystonesTagPattern = regexp.MustCompile(`(?is)<[^>]+>`)
var greystonesSpacePattern = regexp.MustCompile(`\s+`)
var greystonesOrdinalPattern = regexp.MustCompile(`\b(\d{1,2})(st|nd|rd|th)\b`)

func ExtractTheGreystonesMonthLinks(baseURL string, body []byte, limit int) ([]string, error) {
	if limit <= 0 {
		return nil, nil
	}

	parsedBase, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil {
		return nil, err
	}

	matches := greystonesAnchorPattern.FindAll(body, -1)
	seen := make(map[string]bool)
	links := make([]string, 0, min(limit, len(matches)))
	for _, match := range matches {
		attrs := parseHTMLAttributes(string(match))
		resolved, ok := greystonesMonthURL(parsedBase, attrs["href"])
		key := strings.TrimSuffix(resolved, "/")
		if !ok || seen[key] {
			continue
		}
		seen[key] = true
		links = append(links, resolved)
		if len(links) >= limit {
			break
		}
	}
	return links, nil
}

func ParseTheGreystonesMonthPage(pageURL string, raw []byte) ParseResult {
	if footer := greystonesFooterPattern.FindIndex(raw); footer != nil {
		raw = raw[:footer[0]]
	}
	year, err := greystonesPageYear(raw)
	if err != nil {
		return ParseResult{Errors: []string{err.Error()}}
	}

	// The ticket button sometimes has its own heading between the artist and date.
	var titleMatches [][]int
	for _, match := range greystonesTitlePattern.FindAllSubmatchIndex(raw, -1) {
		if !greystonesTicketHeading.Match(raw[match[2]:match[3]]) {
			titleMatches = append(titleMatches, match)
		}
	}
	if len(titleMatches) == 0 {
		return ParseResult{Errors: []string{"no The Greystones event rows found"}}
	}

	var result ParseResult
	for i, match := range titleMatches {
		sectionStart := match[0]
		imageStart := 0
		if i > 0 {
			imageStart = titleMatches[i-1][1]
		}
		sectionEnd := len(raw)
		if i+1 < len(titleMatches) {
			sectionEnd = titleMatches[i+1][0]
		}
		section := raw[sectionStart:sectionEnd]
		imageRegion := raw[imageStart:sectionStart]
		candidate, skip, err := greystonesCandidateFromSection(pageURL, section, imageRegion, year)
		if err != nil {
			result.Errors = append(result.Errors, err.Error())
			continue
		}
		if skip.Reason != "" {
			result.Skips = append(result.Skips, skip)
			continue
		}
		result.Candidates = append(result.Candidates, candidate)
	}
	return result
}

func greystonesMonthURL(base *url.URL, raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", false
	}
	resolved := base.ResolveReference(parsed)
	if normalizeCorporationHost(resolved.Host) != normalizeCorporationHost(base.Host) {
		return "", false
	}
	if !greystonesMonthPathPattern.MatchString(strings.ToLower(resolved.EscapedPath())) {
		return "", false
	}
	resolved.RawQuery = ""
	resolved.Fragment = ""
	return resolved.String(), true
}

func greystonesPageYear(raw []byte) (int, error) {
	match := greystonesPageYearPattern.FindSubmatch(raw)
	if len(match) < 3 {
		return 0, fmt.Errorf("missing The Greystones page year")
	}
	parsed, err := time.Parse("January 2006", string(match[1])+" "+string(match[2]))
	if err != nil {
		return 0, fmt.Errorf("parse The Greystones page year: %w", err)
	}
	return parsed.Year(), nil
}

func greystonesCandidateFromSection(pageURL string, section, imageRegion []byte, year int) (EventCandidate, ParseSkip, error) {
	title := greystonesMatchText(greystonesTitlePattern.FindSubmatch(section))
	skip := ParseSkip{Summary: title}

	if title == "" {
		skip.Reason = "missing event title"
		return EventCandidate{}, skip, nil
	}

	startAt, hasMeta, err := greystonesSectionStartAt(section, year)
	if errors.Is(err, errGreystonesMultipleTimes) {
		skip.Reason = err.Error()
		skip.Filtered = true
		return EventCandidate{}, skip, nil
	}
	if !hasMeta {
		skip.Reason = "missing event metadata"
		return EventCandidate{}, skip, nil
	}
	if err != nil {
		return EventCandidate{}, ParseSkip{}, fmt.Errorf("parse The Greystones metadata for %q: %w", title, err)
	}

	ticketURL := greystonesSectionURL(pageURL, section)
	return EventCandidate{
		Summary:                         title,
		Description:                     greystonesDescription(section),
		Location:                        "The Greystones",
		URL:                             ticketURL,
		SourceURLSourceIdentityDisabled: ticketURL == "",
		ImageSourceURL:                  greystonesSectionImageURL(pageURL, imageRegion),
		ImageAlt:                        title,
		Status:                          "Listed",
		StartAt:                         formatTime(startAt),
	}, ParseSkip{}, nil
}

func greystonesSectionStartAt(section []byte, year int) (time.Time, bool, error) {
	matches := greystonesMetaPattern.FindAllSubmatch(section, -1)
	var firstErr error
	for _, match := range matches {
		meta := greystonesMatchText(match)
		if !strings.Contains(meta, "/") {
			continue
		}
		startAt, err := greystonesStartAt(meta, year)
		if err == nil {
			return startAt, true, nil
		}
		if firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		return time.Time{}, true, firstErr
	}
	return time.Time{}, false, nil
}

func greystonesStartAt(meta string, year int) (time.Time, error) {
	parts := strings.Split(meta, "/")
	if len(parts) < 2 {
		return time.Time{}, fmt.Errorf("expected date / time / price")
	}
	datePart := strings.TrimSpace(parts[0])
	timePart := strings.TrimSpace(parts[1])
	if greystonesMultipleTimes.MatchString(timePart) {
		return time.Time{}, errGreystonesMultipleTimes
	}
	loc, err := time.LoadLocation("Europe/London")
	if err != nil {
		return time.Time{}, err
	}
	for _, layout := range []string{
		"Monday 2 January 2006 3:04pm",
		"Monday 2 January 2006 3.04pm",
		"Monday 2 January 2006 3pm",
	} {
		parsed, err := time.ParseInLocation(layout, greystonesDatePart(datePart, year)+" "+strings.ToLower(timePart), loc)
		if err == nil {
			return parsed.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported datetime %q / %q", datePart, timePart)
}

func greystonesDatePart(value string, year int) string {
	value = strings.TrimSpace(value)
	value = greystonesOrdinalPattern.ReplaceAllString(value, "$1")
	return value + fmt.Sprintf(" %d", year)
}

func greystonesDescription(section []byte) string {
	matches := greystonesParagraphPattern.FindAllSubmatch(section, -1)
	parts := make([]string, 0, len(matches))
	for _, match := range matches {
		text := ""
		if len(match) >= 2 {
			text = semanticDescriptionText(string(match[1]))
		}
		if text == "" {
			continue
		}
		parts = append(parts, text)
	}
	return strings.Join(parts, "\n\n")
}

func greystonesSectionURL(pageURL string, section []byte) string {
	base, err := url.Parse(pageURL)
	if err != nil {
		return ""
	}
	// Body links can be mail contacts or the next artist's poster.
	for _, heading := range greystonesHeadingPattern.FindAll(section, -1) {
		for _, anchor := range greystonesAnchorPattern.FindAll(heading, -1) {
			href := parseHTMLAttributes(string(anchor))["href"]
			if href == "" || strings.HasPrefix(href, "#") {
				continue
			}
			u, err := base.Parse(html.UnescapeString(href))
			if err != nil || !isAbsoluteHTTPURL(u.String()) {
				continue
			}
			switch sameHostKey(u.Hostname()) {
			case "youtu.be", "youtube.com":
				continue
			}
			return u.String()
		}
	}
	return ""
}

func greystonesSectionImageURL(pageURL string, region []byte) string {
	matches := regexp.MustCompile(`(?is)<img\b[^>]*>`).FindAll(region, -1)
	for i := len(matches) - 1; i >= 0; i-- {
		attrs := parseHTMLAttributes(string(matches[i]))
		if strings.EqualFold(strings.TrimSpace(attrs["alt"]), "ticket") ||
			strings.HasSuffix(strings.ToLower(attrs["src"]), "tickets.png") {
			continue
		}
		if imageURL := resolveImageSourceURL(pageURL, attrs["src"]); imageURL != "" {
			return imageURL
		}
	}
	return ""
}

func greystonesMatchText(match [][]byte) string {
	if len(match) < 2 {
		return ""
	}
	return greystonesText(match[1])
}

func greystonesText(match []byte) string {
	text := html.UnescapeString(string(match))
	text = greystonesTagPattern.ReplaceAllString(text, " ")
	return greystonesSpacePattern.ReplaceAllString(strings.TrimSpace(text), " ")
}
