package web

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"sheffield-live/internal/domain"
	"sheffield-live/internal/ingest"
	"sheffield-live/internal/store"
)

func TestSingleEventCalendar(t *testing.T) {
	venue := domain.Venue{Slug: "hagglers-corner", Name: "Hagglers Corner"}
	event := domain.Event{
		Slug: "nye", Name: "Hagglers NYE House Party 2026", VenueSlug: venue.Slug,
		Start: fixtureLocalTime(2026, time.December, 31, 21, 0), End: fixtureLocalTime(2027, time.January, 1, 5, 0),
		OfficialListingURL: "https://hagglerscorner.co.uk/events/hagglers-nyc-house-party/",
		CalendarURL:        "https://hagglerscorner.co.uk/events/ics/",
	}
	server := mustClockedServer(t, store.NewStore([]domain.Venue{venue}, []domain.Event{
		event, {Slug: "noise", Name: "Surface Noise", VenueSlug: venue.Slug, Start: event.Start.Add(24 * time.Hour), CalendarURL: event.CalendarURL},
	}))
	page := renderPath(t, server, "/events/nye")
	assertContains(t, page, `href="/events/nye/calendar.ics"`)
	assertNotContains(t, page, event.CalendarURL)
	rr := httptest.NewRecorder()
	server.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/events/nye/calendar.ics", nil))
	if rr.Code != http.StatusOK || rr.Header().Get("Content-Type") != "text/calendar; charset=utf-8" || !strings.HasPrefix(rr.Header().Get("Content-Disposition"), "attachment;") {
		t.Fatalf("calendar response = %d %v", rr.Code, rr.Header())
	}
	body := rr.Body.String()
	assertContains(t, body, "UID:nye@sheaflive.com\r\n")
	assertContains(t, body, "DTSTAMP:")
	assertNotContains(t, body, "Surface Noise")
	assertNotContains(t, body, event.CalendarURL)
	if !strings.HasSuffix(body, "END:VCALENDAR\r\n") || strings.Count(body, "BEGIN:VEVENT") != 1 {
		t.Fatalf("expected one complete event, got %q", body)
	}
	parsed := ingest.ParseICS(rr.Body.Bytes())
	if len(parsed.Candidates) != 1 {
		t.Fatalf("parse calendar: %+v", parsed)
	}
	show := parsed.Candidates[0]
	if show.Summary != event.Name || show.StartAt != "2026-12-31T21:00:00Z" || show.EndAt != "2027-01-01T05:00:00Z" || show.Location != "Hagglers Corner, 586 Queens Road, Lowfield, Sheffield S2 4DU" {
		t.Fatalf("calendar event = %+v", show)
	}
}

func TestCalendarTextAndLocalTime(t *testing.T) {
	venue := domain.Venue{Slug: "cafe", Name: "Café, Bar; Upstairs", Address: "Stage A\r\nBEGIN:VEVENT\r\nSheffield"}
	event := domain.Event{Slug: strings.Repeat("summer-", 12) + "show", Name: strings.Repeat("Été ☀ ", 20) + "A, B; C \\ D", VenueSlug: venue.Slug,
		Start: fixtureLocalTime(2026, time.July, 1, 20, 0), PublicationState: domain.PublicationStateProvisional}
	server := mustClockedServer(t, store.NewStore([]domain.Venue{venue}, []domain.Event{event}))
	body := renderPath(t, server, "/events/"+event.Slug+"/calendar.ics")
	assertContains(t, body, "DTSTART:20260701T190000Z\r\n")
	assertContains(t, body, "STATUS:TENTATIVE\r\n")
	assertNotContains(t, body, "DTEND:")
	if strings.Count(body, "\r\nBEGIN:VEVENT\r\n") != 1 {
		t.Fatal("injected calendar component")
	}
	for _, line := range strings.Split(body, "\r\n") {
		if !utf8.ValidString(line) || len(line) > 75 || strings.ContainsAny(line, "\r\n") {
			t.Fatalf("bad calendar line: %q", line)
		}
	}
	unfolded := strings.ReplaceAll(body, "\r\n ", "")
	assertContains(t, unfolded, "A\\, B\\; C \\\\ D")
	assertContains(t, unfolded, "Café\\, Bar\\; Upstairs")
	parsed := ingest.ParseICS([]byte(body))
	if len(parsed.Candidates) != 1 || parsed.Candidates[0].Summary != event.Name || parsed.Candidates[0].UID != event.Slug+"@sheaflive.com" {
		t.Fatalf("round trip: %+v", parsed)
	}
}

func TestCalendarVisibilityAndAliases(t *testing.T) {
	server := mustClockedServer(t, aliasResolverStore{
		Store: store.NewStore([]domain.Venue{{Slug: "venue", Name: "Venue"}}, []domain.Event{
			{Slug: "hidden", Name: "Hidden", VenueSlug: "venue", Start: fixtureLocalTime(2027, time.March, 1, 20, 0), PublicationState: domain.PublicationStateWithheld},
			{Slug: "show", Name: "Show", VenueSlug: "venue", Start: fixtureLocalTime(2027, time.March, 2, 20, 0)},
		}),
		aliases: map[string]string{"old": "show", "old-hidden": "hidden"},
	})
	for _, slug := range []string{"hidden", "missing", "old-hidden", "show/other"} {
		rr := httptest.NewRecorder()
		server.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/events/"+slug+"/calendar.ics", nil))
		if rr.Code != http.StatusNotFound {
			t.Fatalf("calendar for %q = %d", slug, rr.Code)
		}
	}
	rr := httptest.NewRecorder()
	server.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/events/old/calendar.ics", nil))
	if rr.Code != http.StatusSeeOther || rr.Header().Get("Location") != "/events/show/calendar.ics" {
		t.Fatalf("alias = %d %v", rr.Code, rr.Header())
	}
}
