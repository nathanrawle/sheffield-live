package ingest

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func freezeDeliciousClamClock(t *testing.T) {
	t.Helper()
	setDeliciousClamClock(t, time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC))
}

func setDeliciousClamClock(t *testing.T, now time.Time) {
	t.Helper()
	old := deliciousClamNow
	deliciousClamNow = func() time.Time {
		return now
	}
	t.Cleanup(func() {
		deliciousClamNow = old
	})
}

func TestExtractDeliciousClamTicketLinks(t *testing.T) {
	freezeDeliciousClamClock(t)

	got, err := ExtractDeliciousClamTicketLinks("https://www.deliciousclam.co.uk/events", readFixture(t, "delicious_clam_events.html"), 10)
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
	freezeDeliciousClamClock(t)

	got, err := ExtractDeliciousClamTicketLinks("https://www.skiddle.com/e/42362090", readFixture(t, "delicious_clam_events.html"), 10)
	if err != nil {
		t.Fatalf("extract links: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("links = %#v, want none", got)
	}
}

func TestExtractDeliciousClamTicketLinksFromDatedParagraphs(t *testing.T) {
	freezeDeliciousClamClock(t)
	body := readFixture(t, "delicious_clam_events_paragraphs.html")
	want := []string{
		"https://www.skiddle.com/e/43365777",
		"https://www.fatsoma.com/e/3your1m8/femur",
		"https://www.skiddle.com/e/43365770",
	}
	for _, limit := range []int{10, 2} {
		got, err := ExtractDeliciousClamTicketLinks("https://www.deliciousclam.co.uk/events", body, limit)
		if err != nil || !reflect.DeepEqual(got, want[:min(len(want), limit)]) {
			t.Fatalf("limit %d: links = %v, err = %v", limit, got, err)
		}
	}
}

func TestParseDeliciousClamTicketPageIgnoresNavigationAndCookieText(t *testing.T) {
	freezeDeliciousClamClock(t)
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
			result := ParseDeliciousClamTicketPage(tc.url, readFixture(t, tc.fixture))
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
		result := ParseDeliciousClamTicketPage("https://www.skiddle.com/e/43365770", []byte(raw))
		if len(result.Errors) != 1 || len(result.Candidates)+len(result.Skips) != 0 {
			t.Fatalf("expected a detail page error, got %+v", result)
		}
	}
}

func TestDeliciousClamFatsomaRequiresEventURLAndVenueProof(t *testing.T) {
	freezeDeliciousClamClock(t)
	body := readFixture(t, "delicious_clam_detail_fatsoma.html")
	for _, pageURL := range []string{"https://www.fatsoma.com/p/jarred-up", "https://example.org/e/3your1m8/femur"} {
		result := ParseDeliciousClamTicketPage(pageURL, body)
		if len(result.Candidates) != 0 || len(result.Errors) != 1 {
			t.Fatalf("expected unsupported redirect error, got %+v", result)
		}
	}
	body = []byte(strings.ReplaceAll(string(body), "12 Exchange St, Sheffield City Centre, Sheffield S2 5TS, UK", "Sheffield"))
	result := ParseDeliciousClamTicketPage("https://www.fatsoma.com/e/3your1m8/femur-29-01", body)
	if len(result.Candidates) != 0 || len(result.Skips) != 1 || result.Skips[0].Reason != "unsupported venue" || result.Skips[0].Filtered {
		t.Fatalf("expected missing venue evidence, got %+v", result)
	}
}

func TestParseDeliciousClamTicketPage(t *testing.T) {
	freezeDeliciousClamClock(t)

	result := ParseDeliciousClamTicketPage("https://www.skiddle.com/e/42261454", readFixture(t, "delicious_clam_detail_good.html"))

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

func TestParseDeliciousClamTicketPageRejectsMissingVenueEvidence(t *testing.T) {
	freezeDeliciousClamClock(t)

	result := ParseDeliciousClamTicketPage("https://www.skiddle.com/e/42261454", readFixture(t, "delicious_clam_detail_missing_venue.html"))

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
	freezeDeliciousClamClock(t)

	result := ParseDeliciousClamTicketPage("https://www.skiddle.com/e/42261454", readFixture(t, "delicious_clam_detail_title_only_venue.html"))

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
	freezeDeliciousClamClock(t)

	result := ParseDeliciousClamTicketPage("https://www.skiddle.com/e/42138536", readFixture(t, "delicious_clam_detail_date_only.html"))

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
	freezeDeliciousClamClock(t)

	result := ParseDeliciousClamTicketPage("https://www.skiddle.com/e/99999999", readFixture(t, "delicious_clam_detail_multiday.html"))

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
	freezeDeliciousClamClock(t)

	result := ParseDeliciousClamTicketPage("https://www.skiddle.com/e/88888888", readFixture(t, "delicious_clam_detail_non_music.html"))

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
	freezeDeliciousClamClock(t)

	result := ParseDeliciousClamTicketPage("https://www.skiddle.com/e/40000000", readFixture(t, "delicious_clam_detail_past.html"))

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
