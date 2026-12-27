package ingest

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func deliciousClamFixtureTime() time.Time {
	return time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC)
}

func TestExtractDeliciousClamTicketLinks(t *testing.T) {
	got, err := extractDeliciousClamTicketLinksAt("https://www.deliciousclam.co.uk/events", readFixture(t, "delicious_clam_events.html"), 10, deliciousClamFixtureTime())
	if err != nil {
		t.Fatalf("extract links: %v", err)
	}

	want := []string{
		"https://www.skiddle.com/e/42362090",
		"https://www.skiddle.com/e/42138536",
		"https://www.skiddle.com/e/42261454",
		"https://www.skiddle.com/e/42430402",
		"https://www.skiddle.com/e/42421310",
		"https://www.skiddle.com/e/42375475",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("links = %#v, want %#v", got, want)
	}
	for _, link := range got {
		if link == "https://www.skiddle.com/e/40000000" {
			t.Fatalf("links include stale delegated link %q", link)
		}
	}
}

func TestExtractDeliciousClamTicketLinksRequiresOfficialEventsPage(t *testing.T) {
	got, err := extractDeliciousClamTicketLinksAt("https://www.skiddle.com/e/42362090", readFixture(t, "delicious_clam_events.html"), 10, deliciousClamFixtureTime())
	if err != nil {
		t.Fatalf("extract links: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("links = %#v, want none", got)
	}
}

func TestExtractDeliciousClamTicketLinksFromDatedParagraphs(t *testing.T) {
	body := readFixture(t, "delicious_clam_events_paragraphs.html")
	want := []string{
		"https://www.skiddle.com/e/43365777",
		"https://www.fatsoma.com/e/3your1m8/femur",
		"https://www.skiddle.com/e/43365770",
	}
	for _, limit := range []int{10, 2} {
		got, err := extractDeliciousClamTicketLinksAt("https://www.deliciousclam.co.uk/events", body, limit, deliciousClamFixtureTime())
		if err != nil || !reflect.DeepEqual(got, want[:min(len(want), limit)]) {
			t.Fatalf("limit %d: links = %v, err = %v", limit, got, err)
		}
	}
}

func TestParseDeliciousClamTicketPageIgnoresNavigationAndCookieText(t *testing.T) {
	for _, tc := range []struct{ fixture, url, title, start string }{
		{
			"delicious_clam_detail_skiddle.html",
			"https://www.skiddle.com/whats-on/Sheffield/Delicious-Clam/DC-Presents-Nurse--Self-Immolation-Music--Strixen/43365777/",
			"DC Presents: Nurse / Self-Immolation Music / Strixen",
			"2027-01-27T20:00:00Z",
		},
		{
			"delicious_clam_detail_fatsoma.html",
			"https://www.fatsoma.com/e/3your1m8/femur-29-01",
			"Femur 29/01",
			"2027-01-29T19:30:00Z",
		},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			result := parseDeliciousClamTicketPageAt(tc.url, readFixture(t, tc.fixture), deliciousClamFixtureTime())
			if len(result.Candidates) != 1 || len(result.Errors)+len(result.Skips) != 0 {
				t.Fatalf("expected one candidate, got %+v", result)
			}
			got := result.Candidates[0]
			if got.UID != tc.url || got.URL != tc.url || got.Summary != tc.title || got.StartAt != tc.start ||
				got.Location != deliciousClamVenueName || !strings.Contains(got.LocationRaw, "Delicious Clam") {
				t.Fatalf("unexpected candidate %+v", got)
			}
		})
	}
}

func TestParseDeliciousClamTicketPageRejectsUnusableResponse(t *testing.T) {
	for _, raw := range []string{"", "<header><h4>browse gigs in</h4>Comedy</header>"} {
		result := parseDeliciousClamTicketPageAt("https://www.skiddle.com/e/43365770", []byte(raw), deliciousClamFixtureTime())
		if len(result.Errors) != 1 || len(result.Candidates)+len(result.Skips) != 0 {
			t.Fatalf("expected a detail page error, got %+v", result)
		}
	}
}

func TestDeliciousClamFatsomaRequiresEventURLAndVenueProof(t *testing.T) {
	body := readFixture(t, "delicious_clam_detail_fatsoma.html")
	for _, pageURL := range []string{"https://www.fatsoma.com/p/jarred-up", "https://example.org/e/3your1m8/femur"} {
		result := parseDeliciousClamTicketPageAt(pageURL, body, deliciousClamFixtureTime())
		if len(result.Candidates) != 0 || len(result.Errors) != 1 {
			t.Fatalf("expected unsupported redirect error, got %+v", result)
		}
	}
	body = []byte(strings.ReplaceAll(string(body), "12 Exchange St, Sheffield City Centre, Sheffield S2 5TS, UK", "Sheffield"))
	result := parseDeliciousClamTicketPageAt("https://www.fatsoma.com/e/3your1m8/femur-29-01", body, deliciousClamFixtureTime())
	if len(result.Candidates) != 0 || len(result.Skips) != 1 || result.Skips[0].Reason != "unsupported venue" || result.Skips[0].Filtered {
		t.Fatalf("expected missing venue evidence, got %+v", result)
	}
}

func TestParseDeliciousClamTicketPage(t *testing.T) {
	result := parseDeliciousClamTicketPageAt("https://www.skiddle.com/e/42261454", readFixture(t, "delicious_clam_detail_good.html"), deliciousClamFixtureTime())

	if got, want := len(result.Errors), 0; got != want {
		t.Fatalf("errors = %#v, want none", result.Errors)
	}
	if got, want := len(result.Skips), 0; got != want {
		t.Fatalf("skips = %#v, want none", result.Skips)
	}
	if got, want := len(result.Candidates), 1; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}

	candidate := result.Candidates[0]
	if got, want := candidate.UID, "https://www.skiddle.com/e/42261454"; got != want {
		t.Fatalf("uid = %q, want %q", got, want)
	}
	if got, want := candidate.Summary, "DC Presents: Good Flying Birds + The Cindys"; got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
	if got, want := candidate.Location, deliciousClamVenueName; got != want {
		t.Fatalf("location = %q, want %q", got, want)
	}
	if got, want := candidate.StartAt, "2026-06-28T18:30:00Z"; got != want {
		t.Fatalf("start = %q, want %q", got, want)
	}
	if !strings.Contains(candidate.LocationRaw, "Delicious Clam") {
		t.Fatalf("location raw = %q, want Delicious Clam evidence", candidate.LocationRaw)
	}
}

func TestParseDeliciousClamTicketPageFallbackClock(t *testing.T) {
	const page = "https://www.skiddle.com/e/42261454"
	const original = "7:00pm til 10:30pm (Performance starts 7:30pm)"
	fixture := string(readFixture(t, "delicious_clam_detail_good.html"))
	for _, tc := range []struct{ line, want string }{
		{"7.30pm", "2026-06-28T18:30:00Z"},
		{"8.00pm", "2026-06-28T19:00:00Z"},
		{"7pm til 10pm (Performance starts 8.00pm)", "2026-06-28T19:00:00Z"},
		{"Doors 7pm, from 19.30", "2026-06-28T18:30:00Z"},
		{"12.00 AM", "2026-06-27T23:00:00Z"},
		{"12.00 PM", "2026-06-28T11:00:00Z"},
		{"7pm til 10pm (Performance starts 13.30pm)", ""},
		{"From 7.60pm", ""},
		{"00.00am", ""},
		{"24.00", ""},
	} {
		t.Run(tc.line, func(t *testing.T) {
			raw := strings.Replace(fixture, original, tc.line, 1)
			result := parseDeliciousClamTicketPageAt(page, []byte(raw), deliciousClamFixtureTime())
			if tc.want == "" {
				if len(result.Errors) != 0 || len(result.Candidates) != 0 || len(result.Skips) != 1 || result.Skips[0].Reason != "missing event start time" {
					t.Fatalf("expected an invalid time to skip the ticket, got %+v", result)
				}
				return
			}
			if len(result.Errors) != 0 || len(result.Skips) != 0 || len(result.Candidates) != 1 || result.Candidates[0].StartAt != tc.want {
				t.Fatalf("expected start %s, got %+v", tc.want, result)
			}
		})
	}
}

func TestParseDeliciousClamTicketPageRejectsMissingVenueEvidence(t *testing.T) {
	result := parseDeliciousClamTicketPageAt("https://www.skiddle.com/e/42261454", readFixture(t, "delicious_clam_detail_missing_venue.html"), deliciousClamFixtureTime())

	if got, want := len(result.Candidates), 0; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %#v, want 1", result.Skips)
	}
	if got, want := result.Skips[0].Reason, "unsupported venue"; got != want {
		t.Fatalf("skip reason = %q, want %q", got, want)
	}
}

func TestParseDeliciousClamTicketPageRejectsTitleOnlyVenueEvidence(t *testing.T) {
	result := parseDeliciousClamTicketPageAt("https://www.skiddle.com/e/42261454", readFixture(t, "delicious_clam_detail_title_only_venue.html"), deliciousClamFixtureTime())

	if got, want := len(result.Candidates), 0; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %#v, want 1", result.Skips)
	}
	if got, want := result.Skips[0].Reason, "unsupported venue"; got != want {
		t.Fatalf("skip reason = %q, want %q", got, want)
	}
}

func TestParseDeliciousClamTicketPageRejectsDateOnlyItems(t *testing.T) {
	result := parseDeliciousClamTicketPageAt("https://www.skiddle.com/e/42138536", readFixture(t, "delicious_clam_detail_date_only.html"), deliciousClamFixtureTime())

	if got, want := len(result.Candidates), 0; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %#v, want 1", result.Skips)
	}
	if got, want := result.Skips[0].Reason, "missing event start time"; got != want {
		t.Fatalf("skip reason = %q, want %q", got, want)
	}
}

func TestParseDeliciousClamTicketPageRejectsMultiDayItems(t *testing.T) {
	result := parseDeliciousClamTicketPageAt("https://www.skiddle.com/e/99999999", readFixture(t, "delicious_clam_detail_multiday.html"), deliciousClamFixtureTime())

	if got, want := len(result.Candidates), 0; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %#v, want 1", result.Skips)
	}
	if got, want := result.Skips[0].Reason, "multi-day event"; got != want {
		t.Fatalf("skip reason = %q, want %q", got, want)
	}
	if !result.Skips[0].Filtered {
		t.Fatal("expected multi-day event to be intentionally filtered")
	}
}

func TestParseDeliciousClamTicketPageRejectsNonMusicItems(t *testing.T) {
	result := parseDeliciousClamTicketPageAt("https://www.skiddle.com/e/88888888", readFixture(t, "delicious_clam_detail_non_music.html"), deliciousClamFixtureTime())

	if got, want := len(result.Candidates), 0; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %#v, want 1", result.Skips)
	}
	if got, want := result.Skips[0].Reason, "non-music event"; got != want {
		t.Fatalf("skip reason = %q, want %q", got, want)
	}
	if !result.Skips[0].Filtered {
		t.Fatal("expected non-music event to be intentionally filtered")
	}
}

func TestParseDeliciousClamTicketPageRejectsPastItems(t *testing.T) {
	result := parseDeliciousClamTicketPageAt("https://www.skiddle.com/e/40000000", readFixture(t, "delicious_clam_detail_past.html"), deliciousClamFixtureTime())

	if got, want := len(result.Candidates), 0; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %#v, want 1", result.Skips)
	}
	if skip := result.Skips[0]; skip.Reason != "past event" || skip.Filtered {
		t.Fatalf("expected a stale ticket link, got %+v", skip)
	}
}

func TestDeliciousClamNonMusicSignalsMatchWords(t *testing.T) {
	if deliciousClamHasNonMusicSignal([]string{"Talking Heads tribute", "Enable marketing cookies"}) {
		t.Fatal("unrelated word fragments should not exclude a gig")
	}
	if !deliciousClamHasNonMusicSignal([]string{"Poetry and talks"}) {
		t.Fatal("expected a non-music event")
	}
}

func TestDeliciousClamBothTicketProvidersUseOneVenue(t *testing.T) {
	report := Report{Status: importStatusSucceeded, Source: DeliciousClamSource}
	for _, row := range []struct{ url, fixture string }{
		{"https://www.skiddle.com/e/43365777", "delicious_clam_detail_skiddle.html"},
		{"https://www.fatsoma.com/e/3your1m8/femur-29-01", "delicious_clam_detail_fatsoma.html"},
	} {
		got := parseDeliciousClamTicketPageAt(row.url, readFixture(t, row.fixture), deliciousClamFixtureTime())
		report.Calendars = append(report.Calendars, CalendarReport{URL: row.url, Candidates: got.Candidates})
	}
	clusters := ReviewClustersFromReport(report)
	if len(clusters) != 2 {
		t.Fatalf("expected two concerts, got %d", len(clusters))
	}
	for _, cluster := range clusters {
		if cluster.Candidates[0].VenueSlug != deliciousClamVenueSlug || cluster.AuthoritativeSourceEventKey == "" {
			t.Fatalf("unexpected venue %q or missing authority %q", cluster.Candidates[0].VenueSlug, cluster.AuthoritativeSourceEventKey)
		}
	}
}

func TestDeliciousClamLinkedTicketStructuredData(t *testing.T) {
	const page = "https://www.skiddle.com/whats-on/Sheffield/Delicious-Clam/Nurse/43365777/"
	const data = `<script type="application/ld+json">{
      "@type":"MusicEvent","name":"Nurse","url":"` + page + `","eventStatus":"https://schema.org/EventScheduled",
      "startDate":"2027-01-27T19:30:00+00:00","endDate":"2027-01-27T23:00:00Z",
      "location":{"@type":"Place","name":"Delicious Clam","address":{"streetAddress":"12 Exchange Street","postalCode":"S2 5TS","addressLocality":"Sheffield"}}
    }</script><div>7:30pm til 11:00pm (Performance starts 8:00pm)</div>`
	got := parseDeliciousClamTicketPageAt(page, []byte(data), deliciousClamFixtureTime())
	if len(got.Candidates) != 1 || got.Candidates[0].StartAt != "2027-01-27T20:00:00Z" || got.Candidates[0].EndAt != "2027-01-27T23:00:00Z" || VenueLocationEvidenceHead(got.Candidates[0].LocationRaw) != deliciousClamVenueName {
		t.Fatalf("unexpected structured gig %+v", got)
	}
	for _, tc := range []struct{ original, replacement, reason string }{
		{"EventScheduled", "EventCancelled", "cancelled"},
		{"Delicious Clam", "Other venue", "unsupported venue"},
		{"2027-01-27T23:00:00Z", "2027-01-29T23:00:00Z", "multi-day event"},
		{"MusicEvent", "EducationEvent", "non-music event"},
	} {
		raw := strings.Replace(data, tc.original, tc.replacement, 1) + string(readFixture(t, "delicious_clam_detail_skiddle.html"))
		got := parseDeliciousClamTicketPageAt(page, []byte(raw), deliciousClamFixtureTime())
		if len(got.Candidates) != 0 || len(got.Skips) != 1 || got.Skips[0].Reason != tc.reason {
			t.Fatalf("%s should block fallback to visible copy: %+v", tc.replacement, got)
		}
	}
}

func TestDeliciousClamSummerTicketTimeWithoutOffsetIsLocal(t *testing.T) {
	const ticket = "https://www.fatsoma.com/e/abc/gig"
	raw := []byte(`<script type="application/ld+json">{
      "@type":"Event","name":"Test gig","startDate":"2027-06-15T19:30",
      "location":{"name":"Delicious Clam","address":"12 Exchange Street, Sheffield"}
    }</script><h1>Test gig</h1><p>15 June 2027</p><p>8.00pm</p><p>Delicious Clam in Sheffield</p>`)
	result := parseDeliciousClamTicketPageAt(ticket, raw, deliciousClamFixtureTime())
	if len(result.Candidates) != 1 || result.Candidates[0].StartAt != "2027-06-15T18:30:00Z" {
		t.Fatalf("expected BST time, got %+v", result)
	}
}
