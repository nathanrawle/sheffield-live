package ingest

import (
	"net"
	"net/url"
	"sort"
	"strings"
)

const (
	sourceIdentityKindUID = "uid"
	sourceIdentityKindURL = "url"
)

type SourceIdentityInput struct {
	ExternalID  string
	SourceURL   string
	CalendarURL string
}

type SourceIdentitySet struct {
	keys []string
}

func (s SourceIdentitySet) Keys() []string {
	return append([]string{}, s.keys...)
}

func (s SourceIdentitySet) LookupKeys() []string {
	return SourceIdentityLookupKeys(s.keys)
}

func (s SourceIdentitySet) PrimaryKey() string {
	if len(s.keys) == 0 {
		return ""
	}
	return s.keys[0]
}

func SourceIdentities(input SourceIdentityInput) SourceIdentitySet {
	keys := make([]string, 0, 3)
	if key, ok := SourceIdentityKey(input.ExternalID); ok {
		keys = append(keys, key)
	}
	if normalized, ok := NormalizeEventIdentityURL(input.SourceURL); ok {
		keys = append(keys, sourceIdentityKindURL+":"+normalized)
	}
	if normalized, ok := normalizeAllowedCalendarIdentityURL(input.CalendarURL); ok {
		keys = append(keys, sourceIdentityKindURL+":"+normalized)
	}
	return SourceIdentitiesFromKeys(keys)
}

func GoogleCalendarOccurrenceUID(calendarID, eventID, eventURL, iCalUID string) string {
	eventID = strings.TrimSpace(eventID)
	if eventID != "" {
		calendarID = strings.TrimSpace(calendarID)
		if calendarID != "" {
			return "google-calendar:" + calendarID + ":" + eventID
		}
		return "google-calendar:" + eventID
	}
	return firstNonEmpty(eventURL, iCalUID)
}

func SourceIdentitiesFromKeys(keys []string) SourceIdentitySet {
	unique := make([]string, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))

	for _, key := range keys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		unique = append(unique, key)
	}
	return SourceIdentitySet{keys: unique}
}

func SourceIdentityLookupKeys(keys []string) []string {
	lookupKeys := make([]string, 0, len(keys)*2)
	seen := make(map[string]struct{}, len(keys)*2)

	add := func(key string) {
		key = strings.TrimSpace(key)
		if key == "" {
			return
		}
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		lookupKeys = append(lookupKeys, key)
	}

	for _, key := range keys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		add(key)
		prefix, value, ok := strings.Cut(key, ":")
		if !ok {
			continue
		}
		switch prefix {
		case sourceIdentityKindUID, sourceIdentityKindURL:
			add(value)
		}
	}

	return lookupKeys
}

func NormalizeDetailURL(raw string) (string, bool) {
	return normalizeSourceURL(raw, false)
}

func NormalizeEventIdentityURL(raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false
	}

	parsed, err := url.Parse(raw)
	if err != nil || !parsed.IsAbs() {
		return "", false
	}
	if !strings.EqualFold(parsed.Scheme, "http") && !strings.EqualFold(parsed.Scheme, "https") {
		return "", false
	}
	if strings.Trim(strings.ToLower(strings.TrimSpace(parsed.EscapedPath())), "/") == "" {
		return "", false
	}
	if IsCalendarURL(raw) {
		return "", false
	}
	if looksLikeFallbackSourceURL(parsed) {
		return "", false
	}

	return normalizeSourceURL(raw, false)
}

func normalizeSourceIdentityURL(raw string) (string, bool) {
	if normalized, ok := NormalizeEventIdentityURL(raw); ok {
		return normalized, true
	}
	if normalized, ok := normalizeAllowedCalendarIdentityURL(raw); ok {
		return normalized, true
	}
	return "", false
}

func SourceIdentityKey(raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false
	}

	if normalized, ok := normalizeSourceIdentityURL(raw); ok {
		return sourceIdentityKindURL + ":" + normalized, true
	}
	if isAbsoluteHTTPURL(raw) {
		return "", false
	}
	return sourceIdentityKindUID + ":" + raw, true
}

func normalizeAllowedCalendarIdentityURL(raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false
	}

	parsed, err := url.Parse(raw)
	if err != nil || !parsed.IsAbs() {
		return "", false
	}
	if !strings.EqualFold(parsed.Scheme, "http") && !strings.EqualFold(parsed.Scheme, "https") {
		return "", false
	}
	if !isSidneyAndMatildaCalendarURL(parsed) {
		return "", false
	}
	return normalizeSourceURL(raw, false)
}

func isSidneyAndMatildaCalendarURL(parsed *url.URL) bool {
	host := strings.ToLower(strings.TrimSpace(parsed.Hostname()))
	if host != "sidneyandmatilda.com" && host != "www.sidneyandmatilda.com" {
		return false
	}

	path := strings.Trim(strings.ToLower(strings.TrimSpace(parsed.EscapedPath())), "/")
	parts := strings.Split(path, "/")
	if len(parts) != 2 || parts[0] != "events" || parts[1] == "" {
		return false
	}
	if isSidneyAndMatildaFeedShapedEventPathSegment(parts[1]) {
		return false
	}

	query := parsed.Query()
	if len(query) != 1 {
		return false
	}
	return strings.EqualFold(query.Get("format"), "ical")
}

func isSidneyAndMatildaFeedShapedEventPathSegment(segment string) bool {
	switch strings.ToLower(strings.TrimSpace(segment)) {
	case "ical.ics", "ical.ical":
		return true
	default:
		return false
	}
}

func normalizeSourceURL(raw string, allowFallback bool) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false
	}

	parsed, err := url.Parse(raw)
	if err != nil || !parsed.IsAbs() {
		return "", false
	}
	if !strings.EqualFold(parsed.Scheme, "http") && !strings.EqualFold(parsed.Scheme, "https") {
		return "", false
	}
	if !allowFallback && looksLikeFallbackSourceURL(parsed) {
		return "", false
	}

	normalized := &url.URL{
		Scheme: strings.ToLower(parsed.Scheme),
		User:   parsed.User,
		Path:   normalizeSourceURLPath(parsed.Path),
	}

	host := strings.ToLower(parsed.Hostname())
	if port := parsed.Port(); port != "" {
		if !isDefaultHTTPPort(normalized.Scheme, port) {
			host = net.JoinHostPort(host, port)
		}
	}
	normalized.Host = host
	normalized.RawQuery = normalizeSourceURLQuery(parsed.Query())

	return normalized.String(), true
}

func normalizeSourceURLPath(path string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return "/"
	}
	path = strings.TrimRight(path, "/")
	if path == "" {
		return "/"
	}
	return path
}

func normalizeSourceURLQuery(values url.Values) string {
	if len(values) == 0 {
		return ""
	}

	filtered := make(url.Values, len(values))
	for key, items := range values {
		if isTrackingQueryParam(key) {
			continue
		}
		filtered[key] = append([]string(nil), items...)
		sort.Strings(filtered[key])
	}
	if len(filtered) == 0 {
		return ""
	}
	return filtered.Encode()
}

func isTrackingQueryParam(key string) bool {
	key = strings.ToLower(strings.TrimSpace(key))
	if key == "" {
		return false
	}
	if strings.HasPrefix(key, "utm_") {
		return true
	}
	switch key {
	case "fbclid", "gclid", "gbraid", "wbraid", "mc_cid", "mc_eid":
		return true
	default:
		return false
	}
}

func isDefaultHTTPPort(scheme, port string) bool {
	switch strings.ToLower(strings.TrimSpace(scheme)) {
	case "http":
		return port == "80"
	case "https":
		return port == "443"
	default:
		return false
	}
}

func isAbsoluteHTTPURL(raw string) bool {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || !parsed.IsAbs() {
		return false
	}
	return strings.EqualFold(parsed.Scheme, "http") || strings.EqualFold(parsed.Scheme, "https")
}

func looksLikeFallbackSourceURL(parsed *url.URL) bool {
	path := strings.Trim(strings.ToLower(strings.TrimSpace(parsed.EscapedPath())), "/")
	if path == "" {
		return false
	}
	if strings.HasSuffix(path, ".ics") || strings.HasSuffix(path, ".ical") {
		return true
	}

	segments := strings.Split(path, "/")
	switch segments[0] {
	case "calendar", "calendars", "feed", "feeds", "listing", "listings", "live":
		return len(segments) == 1
	case "events":
		return len(segments) == 1
	case "event":
		return len(segments) == 1
	default:
		return false
	}
}
