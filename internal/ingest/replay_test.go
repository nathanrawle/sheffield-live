package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestReplayImportRunRebuildsReportFromSnapshotEnvelopes(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         77,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=1 candidates=3 skips=4 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 101, "Sidney & Matilda listings", FetchResult{
					URL:         "https://www.sidneyandmatilda.com/",
					FinalURL:    "https://www.sidneyandmatilda.com/events/",
					ContentType: "text/html",
					Body:        []byte(`<a href="https://legacy.example.test/live.ics">Google Calendar ICS</a>`),
					CapturedAt:  time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 102, "Sidney & Matilda Google Calendar ICS", FetchResult{
					URL:         "https://legacy.example.test/live.ics",
					ContentType: "text/calendar",
					Body: []byte(strings.Join([]string{
						"BEGIN:VCALENDAR",
						"BEGIN:VEVENT",
						"UID: duplicate",
						"SUMMARY: Duplicate one",
						"LOCATION: Sidney & Matilda",
						"DTSTART:20260501T190000Z",
						"DTEND:20260501T210000Z",
						"END:VEVENT",
						"BEGIN:VEVENT",
						"UID: duplicate",
						"SUMMARY: Duplicate two",
						"LOCATION: Sidney & Matilda",
						"DTSTART:20260502T190000Z",
						"END:VEVENT",
						"BEGIN:VEVENT",
						"UID: singleton",
						"SUMMARY: Singleton",
						"LOCATION: Sidney & Matilda",
						"DTSTART:20260503T190000Z",
						"END:VEVENT",
						"END:VCALENDAR",
						"",
					}, "\n")),
					CapturedAt: time.Date(2026, 4, 20, 12, 2, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 77, ReplayOptions{Limit: 1})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if report.Status != importStatusSucceeded {
		t.Fatalf("status = %q, want %q", report.Status, importStatusSucceeded)
	}
	if report.ImportRunID != 77 {
		t.Fatalf("import run id = %d, want 77", report.ImportRunID)
	}
	if report.Source != DefaultSource {
		t.Fatalf("source = %q, want %q", report.Source, DefaultSource)
	}
	if report.SourceURL != "https://www.sidneyandmatilda.com/" {
		t.Fatalf("source url = %q, want homepage", report.SourceURL)
	}
	if report.Limit != 1 {
		t.Fatalf("limit = %d, want 1", report.Limit)
	}
	if got, want := len(report.Links), 1; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if report.Page == nil || report.Page.ID != 101 {
		t.Fatalf("page snapshot = %#v, want ID 101", report.Page)
	}
	if got, want := len(report.Calendars), 1; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Candidates), 3; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Skips), 0; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
	if got, want := report.Totals.Snapshots, 2; got != want {
		t.Fatalf("snapshots = %d, want %d", got, want)
	}
	if got, want := report.Totals.Candidates, 3; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := report.Totals.Skips, 0; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
}

func TestReplayImportRunRebuildsUniversityPerformanceVenuesReportFromRecognizedDetailPages(t *testing.T) {
	finishedAt := time.Date(2026, 5, 12, 10, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         88,
			StartedAt:  time.Date(2026, 5, 12, 10, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=2 candidates=3 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 701, "University of Sheffield Performance Venues listings", FetchResult{
					URL:         "https://performancevenues.group.shef.ac.uk/whats-on/",
					ContentType: "text/html",
					Body: universityPerformanceVenuesListingHTML(
						"/our-events/man-in-the-mirror/",
						"/our-events/firth-hall-choral/",
					),
					CapturedAt: time.Date(2026, 5, 12, 10, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 702, "University of Sheffield Performance Venues listings event details", FetchResult{
					URL:         "https://performancevenues.group.shef.ac.uk/our-events/man-in-the-mirror/",
					ContentType: "text/html",
					Body: universityPerformanceVenuesDetailHTML(
						"Man in the Mirror",
						"Friday 7th August, 2026 & Saturday 8th August, 2026",
						"Octagon Centre",
						"7:30 pm",
						"£35.75",
						"Live music tribute concert.",
						"https://performancevenues.gigantic.com/man-in-the-mirror",
					),
					CapturedAt: time.Date(2026, 5, 12, 10, 2, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 703, "University of Sheffield Performance Venues listings event details", FetchResult{
					URL:         "https://performancevenues.group.shef.ac.uk/our-events/firth-hall-choral/",
					ContentType: "text/html",
					Body: universityPerformanceVenuesDetailHTML(
						"Firth Hall Choral",
						"Friday 9th August, 2026",
						"Firth Hall",
						"6pm",
						"Free",
						"Live music recital evening.",
						"",
					),
					CapturedAt: time.Date(2026, 5, 12, 10, 3, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 88, ReplayOptions{Limit: 20})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := report.Status, importStatusSucceeded; got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
	if got, want := report.Source, UniversityOfSheffieldPerformanceVenuesSource; got != want {
		t.Fatalf("source = %q, want %q", got, want)
	}
	if got, want := report.SourceURL, "https://performancevenues.group.shef.ac.uk/whats-on/"; got != want {
		t.Fatalf("source url = %q, want %q", got, want)
	}
	if got, want := len(report.Links), 2; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars), 2; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Candidates), 2; got != want {
		t.Fatalf("first calendar candidates = %d, want %d", got, want)
	}
	if got, want := report.Calendars[0].Candidates[0].Location, "Octagon Centre"; got != want {
		t.Fatalf("first calendar location = %q, want %q", got, want)
	}
	if got, want := len(report.Calendars[1].Candidates), 1; got != want {
		t.Fatalf("second calendar candidates = %d, want %d", got, want)
	}
	if got, want := report.Calendars[1].Candidates[0].Location, "Firth Hall"; got != want {
		t.Fatalf("second calendar location = %q, want %q", got, want)
	}
	if got, want := report.Totals.Snapshots, 3; got != want {
		t.Fatalf("snapshots = %d, want %d", got, want)
	}
	if got, want := report.Totals.Candidates, 3; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := report.Totals.Skips, 0; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
}

func TestReplayImportRunRebuildsYellowArchReportFromSourcePageSnapshot(t *testing.T) {
	finishedAt := time.Date(2026, 4, 23, 19, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         177,
			StartedAt:  time.Date(2026, 4, 23, 19, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=0 candidates=2 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 301, "Yellow Arch listings", FetchResult{
					URL:         "https://www.yellowarch.com/events/",
					ContentType: "text/html",
					Body:        readFixture(t, "yellow_arch.html"),
					CapturedAt:  time.Date(2026, 4, 23, 19, 1, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 177, ReplayOptions{Limit: 20})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := report.Status, importStatusSucceeded; got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
	if got, want := report.Source, YellowArchSource; got != want {
		t.Fatalf("source = %q, want %q", got, want)
	}
	if got, want := report.SourceURL, "https://www.yellowarch.com/events/"; got != want {
		t.Fatalf("source url = %q, want %q", got, want)
	}
	if got, want := report.Totals.Links, 0; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars), 1; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Candidates), 2; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := report.Calendars[0].Candidates[0].Location, "Yellow Arch Studios"; got != want {
		t.Fatalf("location = %q, want %q", got, want)
	}
	if got, want := report.Calendars[0].Candidates[0].Description, "Doors 7pm. Live from the courtyard bar."; got != want {
		t.Fatalf("description = %q, want %q", got, want)
	}
	if got, want := report.Totals.Snapshots, 1; got != want {
		t.Fatalf("snapshots = %d, want %d", got, want)
	}
}

func TestReplayImportRunEnrichesYellowArchDescriptionsFromDetailSnapshots(t *testing.T) {
	finishedAt := time.Date(2026, 5, 4, 22, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         178,
			StartedAt:  time.Date(2026, 5, 4, 22, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=0 candidates=1 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 311, "Yellow Arch listings", FetchResult{
					URL: "https://www.yellowarch.com/events/",
					Body: []byte(`
							<script type="application/ld+json">
							  [{
							    "@context":"https://schema.org",
							    "@type":"Event",
							    "name":"Jazz Hot Six",
							    "url":"/event/jazz-hot-six-14/",
							    "description":"Martin Winning - ClarinetEmily Chaplais - Violin",
							    "startDate":"2026-05-05T19:00",
							    "endDate":"2026-05-05T22:00",
							    "location":{"name":"Yellow Arch Studios"}
							  }]
							</script>
						`),
					CapturedAt: time.Date(2026, 5, 4, 22, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 312, "Yellow Arch listings event details", FetchResult{
					URL: "https://www.yellowarch.com/event/jazz-hot-six-14/",
					Body: []byte(`
							<html>
							  <head><link rel="canonical" href="/event/jazz-hot-six-14/"></head>
							  <body>
							    <h1>Jazz Hot Six</h1>
							    <div class="event-single__content">
							      <p>Martin Winning - Clarinet<br />Emily Chaplais - Violin</p>
							      <div class="event-single__venue-address-wrapper">Yellow Arch Studios</div>
							    </div>
							  </body>
							</html>
						`),
					CapturedAt: time.Date(2026, 5, 4, 22, 2, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 178, ReplayOptions{Limit: 20})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := report.Calendars[0].Candidates[0].Description, "Martin Winning - Clarinet\nEmily Chaplais - Violin"; got != want {
		t.Fatalf("description = %q, want %q", got, want)
	}
	if got, want := report.Totals.Snapshots, 2; got != want {
		t.Fatalf("snapshots = %d, want %d", got, want)
	}
}

func TestReplayImportRunRebuildsDeliciousClamReportFromLinkedDetailSnapshots(t *testing.T) {
	finishedAt := time.Date(2026, 5, 25, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         179,
			StartedAt:  time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=1 candidates=1 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				{
					ID:         401,
					SourceName: "Delicious Clam listings",
					SourceURL:  "https://www.deliciousclam.co.uk/events",
					CapturedAt: time.Date(2026, 5, 25, 12, 1, 0, 0, time.UTC),
					Payload: mustReplaySnapshotPayload(t, FetchResult{
						URL:        "https://www.deliciousclam.co.uk/events",
						FinalURL:   "https://www.deliciousclam.co.uk/events",
						Status:     "200 OK",
						StatusCode: 200,
						Body:       readFixture(t, "delicious_clam_events.html"),
						CapturedAt: time.Date(2026, 5, 25, 12, 1, 0, 0, time.UTC),
					}, nil),
				},
				{
					ID:         402,
					SourceName: "Delicious Clam delegated event detail page",
					SourceURL:  "https://www.skiddle.com/e/42362090",
					CapturedAt: time.Date(2026, 5, 25, 12, 2, 0, 0, time.UTC),
					Payload: mustReplaySnapshotPayload(t, FetchResult{
						URL:        "https://www.skiddle.com/e/42362090",
						FinalURL:   "https://www.skiddle.com/e/42362090",
						Status:     "200 OK",
						StatusCode: 200,
						Body:       readFixture(t, "delicious_clam_detail_good.html"),
						CapturedAt: time.Date(2026, 5, 25, 12, 2, 0, 0, time.UTC),
					}, nil),
				},
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 179, ReplayOptions{Limit: 1})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := report.Status, importStatusSucceeded; got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
	if got, want := report.Source, DeliciousClamSource; got != want {
		t.Fatalf("source = %q, want %q", got, want)
	}
	if got, want := report.SourceURL, "https://www.deliciousclam.co.uk/events"; got != want {
		t.Fatalf("source url = %q, want %q", got, want)
	}
	if got, want := len(report.Links), 1; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars), 1; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Candidates), 1; got != want {
		t.Fatalf("candidates = %d, want %d; skips = %#v", got, want, report.Calendars[0].Skips)
	}
	if got, want := report.Calendars[0].Candidates[0].Location, deliciousClamVenueName; got != want {
		t.Fatalf("location = %q, want %q", got, want)
	}
	if got, want := report.Calendars[0].Candidates[0].StartAt, "2026-06-28T18:30:00Z"; got != want {
		t.Fatalf("start = %q, want %q", got, want)
	}
}

func TestReplayImportRunUsesDeliciousClamDetailSnapshotTime(t *testing.T) {
	finishedAt := time.Date(2026, 7, 1, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         180,
			StartedAt:  time.Date(2026, 5, 25, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=1 candidates=0 skips=1 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 403, "Delicious Clam listings", FetchResult{
					URL:        "https://www.deliciousclam.co.uk/events",
					Body:       readFixture(t, "delicious_clam_events.html"),
					CapturedAt: time.Date(2026, 5, 25, 12, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 404, "Delicious Clam delegated event detail page", FetchResult{
					URL:        "https://www.skiddle.com/e/42362090",
					Body:       readFixture(t, "delicious_clam_detail_good.html"),
					CapturedAt: time.Date(2026, 7, 1, 12, 2, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 180, ReplayOptions{Limit: 1})
	if !errors.Is(err, ErrRunFailed) {
		t.Fatalf("replay import run error = %v, want %v", err, ErrRunFailed)
	}

	if got, want := len(report.Links), 1; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars), 1; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Candidates), 0; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Skips), 1; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
	if got, want := report.Calendars[0].Skips[0].Reason, "past event"; got != want {
		t.Fatalf("skip reason = %q, want %q", got, want)
	}
}

func TestReplayImportRunRebuildsCrookesClubReportFromSourcePageAndLoungeSnapshots(t *testing.T) {
	finishedAt := time.Date(2026, 5, 24, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         277,
			StartedAt:  time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=1 candidates=3 skips=3 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 401, "Crookes Club listings", FetchResult{
					URL:         "https://crookesclub.co.uk/",
					ContentType: "text/html",
					Body:        readFixture(t, "crookes_club_home.html"),
					CapturedAt:  time.Date(2026, 5, 24, 12, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 402, "Crookes Club listings", FetchResult{
					URL:         "https://crookesclub.co.uk/lounge-live-music",
					ContentType: "text/html",
					Body:        readFixture(t, "crookes_club_lounge.html"),
					CapturedAt:  time.Date(2026, 5, 24, 12, 2, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 277, ReplayOptions{Limit: 20})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := report.Status, importStatusSucceeded; got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
	if got, want := report.Source, CrookesClubSource; got != want {
		t.Fatalf("source = %q, want %q", got, want)
	}
	if got, want := report.SourceURL, "https://crookesclub.co.uk/"; got != want {
		t.Fatalf("source url = %q, want %q", got, want)
	}
	if got, want := len(report.Links), 1; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := report.Links[0], "https://crookesclub.co.uk/lounge-live-music"; got != want {
		t.Fatalf("link = %q, want %q", got, want)
	}
	if got, want := len(report.Calendars), 2; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Candidates), 1; got != want {
		t.Fatalf("homepage candidates = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[1].Candidates), 2; got != want {
		t.Fatalf("lounge candidates = %d, want %d", got, want)
	}
	if got, want := report.Totals.Snapshots, 2; got != want {
		t.Fatalf("snapshots = %d, want %d", got, want)
	}
	if got, want := report.Totals.Candidates, 3; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := report.Totals.Skips, 3; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
	if got, want := report.Calendars[0].Candidates[0].RoomText, crookesClubConcertRoomName; got != want {
		t.Fatalf("homepage room text = %q, want %q", got, want)
	}
	if got, want := report.Calendars[1].Candidates[0].RoomText, crookesClubLoungeRoomName; got != want {
		t.Fatalf("lounge room text = %q, want %q", got, want)
	}
}

func TestReplayImportRunRebuildsCafeNo9ReportFromSourcePageSnapshot(t *testing.T) {
	finishedAt := time.Date(2026, 4, 23, 19, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         277,
			StartedAt:  time.Date(2026, 4, 23, 19, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=0 candidates=2 skips=2 errors=0",
			Snapshots: []ReplaySnapshot{
				{
					ID:         351,
					SourceName: "Cafe No. 9 listings",
					SourceURL:  "https://www.wegottickets.com/Cafe9",
					CapturedAt: time.Date(2026, 4, 23, 19, 1, 0, 0, time.UTC),
					Payload: mustReplaySnapshotPayload(t, FetchResult{
						URL:         "https://www.wegottickets.com/Cafe9",
						FinalURL:    "https://www.wegottickets.com/Cafe9",
						Status:      "200 OK",
						StatusCode:  200,
						ContentType: "text/html",
						Body:        readFixture(t, "cafe9_page.html"),
						CapturedAt:  time.Date(2026, 4, 23, 19, 1, 0, 0, time.UTC),
					}, nil),
				},
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 277, ReplayOptions{Limit: 20})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := report.Status, importStatusSucceeded; got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
	if got, want := report.Source, CafeNo9Source; got != want {
		t.Fatalf("source = %q, want %q", got, want)
	}
	if got, want := report.SourceURL, "https://www.wegottickets.com/Cafe9"; got != want {
		t.Fatalf("source url = %q, want %q", got, want)
	}
	if got, want := report.Totals.Links, 0; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars), 1; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Candidates), 2; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := report.Calendars[0].Candidates[0].Summary, "Ellie Gowers"; got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
	if got, want := report.Calendars[0].Candidates[0].Location, "Cafe No9"; got != want {
		t.Fatalf("location = %q, want %q", got, want)
	}
}

func TestReplayImportRunEnrichesCafeNo9DescriptionsFromDetailSnapshots(t *testing.T) {
	finishedAt := time.Date(2026, 4, 23, 19, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         287,
			StartedAt:  time.Date(2026, 4, 23, 19, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=0 candidates=1 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 451, "Cafe No. 9 listings", FetchResult{
					URL: "https://www.wegottickets.com/Cafe9",
					Body: []byte(`
							<h2><a href="/event/700004">An evening with Gideon Conn at Cafe No. 9</a></h2>
							<p>0 SHEFFIELD: Cafe No. 9</p>
							<p>P Thursday 5th November, 2026</p>
							<p>N Door time: 7:00pm, Start time: 7:30pm</p>
							<p>C Music - General</p>
						`),
					CapturedAt: time.Date(2026, 4, 23, 19, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 452, "Cafe No. 9 listings event details", FetchResult{
					URL:        "https://www.wegottickets.com/event/700004",
					FinalURL:   "https://wegottickets.com/f/15737/",
					Body:       readFixture(t, "cafe9_detail.html"),
					CapturedAt: time.Date(2026, 4, 23, 19, 2, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 287, ReplayOptions{Limit: 20})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := report.Calendars[0].Candidates[0].Description, "The Leisure Society were founded by Nick Hemming.\n\nExpect oustanding songwriting and production craft."; got != want {
		t.Fatalf("description = %q, want %q", got, want)
	}
	if got, want := report.Totals.Snapshots, 2; got != want {
		t.Fatalf("snapshots = %d, want %d", got, want)
	}
}

func TestReplayImportRunMergesCafeNo9RelativeCanonicalDetailPageDescription(t *testing.T) {
	finishedAt := time.Date(2026, 4, 23, 19, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         288,
			StartedAt:  time.Date(2026, 4, 23, 19, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=0 candidates=1 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				{
					ID:         471,
					SourceName: "Cafe No. 9 listings",
					SourceURL:  "https://www.wegottickets.com/Cafe9",
					CapturedAt: time.Date(2026, 4, 23, 19, 1, 0, 0, time.UTC),
					Payload: mustReplaySnapshotPayload(t, FetchResult{
						URL:         "https://www.wegottickets.com/Cafe9",
						FinalURL:    "https://www.wegottickets.com/Cafe9",
						Status:      "200 OK",
						StatusCode:  200,
						ContentType: "text/html",
						Body: []byte(`
							<h2><a href="/event/667102">An evening with Gideon Conn at Cafe No. 9</a></h2>
							<p>0 SHEFFIELD: Cafe No. 9</p>
							<p>P Thursday 5th November, 2026</p>
							<p>N Door time: 7:00pm, Start time: 7:30pm</p>
							<p>C Music - General</p>
							<p><a href="/event/667102">Event info</a></p>
						`),
						CapturedAt: time.Date(2026, 4, 23, 19, 1, 0, 0, time.UTC),
					}, nil),
				},
				{
					ID:         472,
					SourceName: "Cafe No. 9 listings event details",
					SourceURL:  "https://www.wegottickets.com/event/667102",
					CapturedAt: time.Date(2026, 4, 23, 19, 2, 0, 0, time.UTC),
					Payload: mustReplaySnapshotPayload(t, FetchResult{
						URL:         "https://www.wegottickets.com/event/667102",
						FinalURL:    "https://www.wegottickets.com/f/15737/",
						Status:      "200 OK",
						StatusCode:  200,
						ContentType: "text/html",
						Body: []byte(`
							<html>
							  <body>
							    <link rel="canonical" href="/f/15737/">
							    <h1>An evening with Gideon Conn at Cafe No. 9</h1>
							    <h2>Event information</h2>
							    <main>
							      Gideon Conn is back at Cafe No. 9.<br>
							      <br>
							      Tickets available now.
							    </main>
							  </body>
							</html>
						`),
						CapturedAt: time.Date(2026, 4, 23, 19, 2, 0, 0, time.UTC),
					}, nil),
				},
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 288, ReplayOptions{Limit: 20})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := report.Calendars[0].Candidates[0].Description, "Gideon Conn is back at Cafe No. 9.\n\nTickets available now."; got != want {
		t.Fatalf("description = %q, want %q", got, want)
	}
}

func TestReplayImportRunEnrichesSidneyDescriptionsFromDetailSnapshots(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	icsBody := []byte(strings.Join([]string{
		"BEGIN:VCALENDAR",
		"BEGIN:VEVENT",
		"UID:leo",
		"SUMMARY:Leo Middea (Brazil)",
		"LOCATION:Sidney & Matilda",
		"URL:https://www.sidneyandmatilda.com/events/leo-middea-brazil",
		"DTSTART:20260504T183000Z",
		"END:VEVENT",
		"END:VCALENDAR",
		"",
	}, "\n"))
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         88,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=2 candidates=2 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 461, "Sidney & Matilda listings", FetchResult{
					URL:      "https://www.sidneyandmatilda.com/",
					FinalURL: "https://www.sidneyandmatilda.com/events/",
					Body: []byte(`
							<a href="https://calendar.example.test/live.ics">Google Calendar ICS</a>
							<a href="https://calendar.example.test/club.ics">Google Calendar ICS</a>
							<article class="eventlist-event">
								<a href="/events/leo-middea-brazil">Leo Middea (Brazil)</a>
								<div class="eventlist-excerpt"><p>FACTORY</p></div>
							</article>
						`),
					CapturedAt: time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 462, "Sidney & Matilda Google Calendar ICS", FetchResult{
					URL:        "https://calendar.example.test/live.ics",
					Body:       icsBody,
					CapturedAt: time.Date(2026, 4, 20, 12, 2, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 463, "Sidney & Matilda Google Calendar ICS", FetchResult{
					URL:        "https://calendar.example.test/club.ics",
					Body:       icsBody,
					CapturedAt: time.Date(2026, 4, 20, 12, 3, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 464, "Sidney & Matilda listings event details", FetchResult{
					URL:        "https://www.sidneyandmatilda.com/events/leo-middea-brazil",
					Body:       readFixture(t, "sidney_detail.html"),
					CapturedAt: time.Date(2026, 4, 20, 12, 4, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 88, ReplayOptions{Limit: 20})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := len(report.Calendars), 2; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	wantDescription := "Leo Middea returns to Sheffield in 2026.\n\nHis music blends MPB, samba, bossa nova and contemporary Brazilian pop."
	for i, calendar := range report.Calendars {
		if got := calendar.Candidates[0].Description; got != wantDescription {
			t.Fatalf("calendar %d description = %q, want %q", i, got, wantDescription)
		}
		if got, want := calendar.Candidates[0].RoomText, "FACTORY"; got != want {
			t.Fatalf("calendar %d room text = %q, want %q", i, got, want)
		}
		if got, want := calendar.Candidates[0].Rooms, []RoomCandidate{{Slug: "factory", Name: "Factory"}}; !reflect.DeepEqual(got, want) {
			t.Fatalf("calendar %d rooms = %#v, want %#v", i, got, want)
		}
	}
	if got, want := report.Totals.Snapshots, 4; got != want {
		t.Fatalf("snapshots = %d, want %d", got, want)
	}
}

func TestReplayImportRunEnrichesHallamshireAllDayFromDetailSnapshots(t *testing.T) {
	finishedAt := time.Date(2026, 6, 1, 12, 30, 0, 0, time.UTC)
	homepageURL := "https://hallamshirehotel.pub/"
	icsURL := "https://calendar.google.com/calendar/ical/c_3bc79a2475a0c9540838a74d401458962aedd23ae8ff89c01a88258efcd4972%40group.calendar.google.com/public/basic.ics"
	detailURL := "https://www.fatsoma.com/e/test/hallamshire-band"
	icsBody := []byte(strings.Join([]string{
		"BEGIN:VCALENDAR",
		"BEGIN:VEVENT",
		"DTSTART;VALUE=DATE:20261009",
		"DTEND;VALUE=DATE:20261010",
		"UID:detail@google.com",
		"SUMMARY:GIG: Hallamshire Band",
		"DESCRIPTION:https://www.fatsoma.com/e/test/hallamshire-band",
		"LOCATION:Hallamshire Hotel",
		"END:VEVENT",
		"END:VCALENDAR",
		"",
	}, "\n"))

	store := fakeReplayStore{
		run: ReplayRun{
			ID:         188,
			StartedAt:  time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=1 candidates=1 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 481, "Hallamshire Hotel listings", FetchResult{
					URL:         homepageURL,
					ContentType: "text/html",
					Body:        []byte(`<a href="` + icsURL + `">Google Calendar ICS</a>`),
					CapturedAt:  time.Date(2026, 6, 1, 12, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 482, "Hallamshire Hotel Google Calendar ICS", FetchResult{
					URL:         icsURL,
					ContentType: "text/calendar",
					Body:        icsBody,
					CapturedAt:  time.Date(2026, 6, 1, 12, 2, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 483, "Hallamshire Hotel listings event details", FetchResult{
					URL:         detailURL,
					ContentType: "text/html",
					Body: []byte(`
							<html>
							  <head><link rel="canonical" href="https://www.fatsoma.com/e/test/hallamshire-band"></head>
							  <body>
							    <script type="application/ld+json">
							      {
							        "@context":"https://schema.org",
							        "@type":"Event",
							        "name":"Hallamshire Band",
							        "url":"https://www.fatsoma.com/e/test/hallamshire-band",
							        "startDate":"2026-10-09T18:00:00Z",
							        "endDate":"2026-10-09T22:00:00Z",
							        "description":"Detail description. More detail.",
							        "image":"https://cdn.example.test/hallamshire.jpg"
							      }
							    </script>
							  </body>
							</html>
						`),
					CapturedAt: time.Date(2026, 6, 1, 12, 3, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 188, ReplayOptions{Limit: 1})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := report.Status, importStatusSucceeded; got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
	if got, want := report.Source, HallamshireHotelSource; got != want {
		t.Fatalf("source = %q, want %q", got, want)
	}
	if got, want := report.SourceURL, homepageURL; got != want {
		t.Fatalf("source url = %q, want %q", got, want)
	}
	if got, want := report.Totals.Snapshots, 3; got != want {
		t.Fatalf("snapshots = %d, want %d", got, want)
	}
	if got, want := len(report.Links), 1; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := report.Links[0], icsURL; got != want {
		t.Fatalf("link = %q, want %q", got, want)
	}
	if got, want := len(report.Calendars), 1; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Candidates), 1; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}

	candidate := report.Calendars[0].Candidates[0]
	if got, want := candidate.StartAt, "2026-10-09T18:00:00Z"; got != want {
		t.Fatalf("start = %q, want %q", got, want)
	}
	if got, want := candidate.EndAt, "2026-10-09T22:00:00Z"; got != want {
		t.Fatalf("end = %q, want %q", got, want)
	}
	if candidate.StartAtInferred || candidate.StartAtBasis != "" {
		t.Fatalf("inferred fields = (%v, %q), want cleared after detail enrichment", candidate.StartAtInferred, candidate.StartAtBasis)
	}
	if got, want := candidate.Description, "Detail description. More detail."; got != want {
		t.Fatalf("description = %q, want %q", got, want)
	}
	if got, want := candidate.ImageSourceURL, "https://cdn.example.test/hallamshire.jpg"; got != want {
		t.Fatalf("image source url = %q, want %q", got, want)
	}
	if got, want := candidate.URL, detailURL; got != want {
		t.Fatalf("url = %q, want %q", got, want)
	}
	if !candidate.SourceURLSourceIdentityDisabled {
		t.Fatal("source URL identity disabled = false, want true")
	}
}

func TestReplayImportRunRebuildsJazzAtTheLescarReportFromSourcePageSnapshot(t *testing.T) {
	finishedAt := time.Date(2026, 4, 23, 19, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         276,
			StartedAt:  time.Date(2026, 4, 23, 19, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=0 candidates=3 skips=1 errors=0",
			Snapshots: []ReplaySnapshot{
				{
					ID:         341,
					SourceName: "Jazz at The Lescar listings",
					SourceURL:  "http://www.jazzatthelescar.com/index.html",
					CapturedAt: time.Date(2026, 4, 23, 19, 1, 0, 0, time.UTC),
					Payload: mustReplaySnapshotPayload(t, FetchResult{
						URL:         "http://www.jazzatthelescar.com/index.html",
						FinalURL:    "http://www.jazzatthelescar.com/index.html",
						Status:      "200 OK",
						StatusCode:  200,
						ContentType: "text/html",
						Body:        readFixture(t, "jazz_at_the_lescar.html"),
						CapturedAt:  time.Date(2026, 4, 23, 19, 1, 0, 0, time.UTC),
					}, nil),
				},
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 276, ReplayOptions{Limit: 20})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := report.Status, importStatusSucceeded; got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
	if got, want := report.Source, JazzAtTheLescarSource; got != want {
		t.Fatalf("source = %q, want %q", got, want)
	}
	if got, want := report.SourceURL, "http://www.jazzatthelescar.com/index.html"; got != want {
		t.Fatalf("source url = %q, want %q", got, want)
	}
	if got, want := report.Totals.Links, 0; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars), 1; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Candidates), 3; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := report.Calendars[0].Candidates[0].Location, "The Lescar"; got != want {
		t.Fatalf("location = %q, want %q", got, want)
	}
}

func TestReplayImportRunRebuildsTheGreystonesReportFromStoredMonthPages(t *testing.T) {
	finishedAt := time.Date(2026, 4, 23, 19, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         275,
			StartedAt:  time.Date(2026, 4, 23, 19, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=1 candidates=2 skips=1 errors=0",
			Snapshots: []ReplaySnapshot{
				{
					ID:         331,
					SourceName: "The Greystones listings",
					SourceURL:  "https://www.mygreystones.co.uk/events/",
					CapturedAt: time.Date(2026, 4, 23, 19, 1, 0, 0, time.UTC),
					Payload: mustReplaySnapshotPayload(t, FetchResult{
						URL:         "https://www.mygreystones.co.uk/events/",
						FinalURL:    "https://www.mygreystones.co.uk/events/",
						Status:      "200 OK",
						StatusCode:  200,
						ContentType: "text/html",
						Body:        readFixture(t, "greystones_events.html"),
						CapturedAt:  time.Date(2026, 4, 23, 19, 1, 0, 0, time.UTC),
					}, nil),
				},
				{
					ID:         332,
					SourceName: "The Greystones month page",
					SourceURL:  "https://www.mygreystones.co.uk/april/",
					CapturedAt: time.Date(2026, 4, 23, 19, 2, 0, 0, time.UTC),
					Payload: mustReplaySnapshotPayload(t, FetchResult{
						URL:         "https://www.mygreystones.co.uk/april/",
						FinalURL:    "https://www.mygreystones.co.uk/april/",
						Status:      "200 OK",
						StatusCode:  200,
						ContentType: "text/html",
						Body:        readFixture(t, "greystones_april.html"),
						CapturedAt:  time.Date(2026, 4, 23, 19, 2, 0, 0, time.UTC),
					}, nil),
				},
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 275, ReplayOptions{Limit: 20})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := report.Status, importStatusSucceeded; got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
	if got, want := report.Source, TheGreystonesSource; got != want {
		t.Fatalf("source = %q, want %q", got, want)
	}
	if got, want := len(report.Links), 1; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars), 1; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Candidates), 2; got != want {
		t.Fatalf("first month candidates = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Skips), 1; got != want {
		t.Fatalf("first month skips = %d, want %d", got, want)
	}
	if got, want := report.Calendars[0].Candidates[0].Location, "The Greystones"; got != want {
		t.Fatalf("location = %q, want %q", got, want)
	}
}

func TestReplayImportRunRebuildsCafeNo9PaginatedReportFromSourcePageSnapshots(t *testing.T) {
	finishedAt := time.Date(2026, 4, 23, 19, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         278,
			StartedAt:  time.Date(2026, 4, 23, 19, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=2 candidates=2 skips=1 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 361, "Cafe No. 9 listings", FetchResult{
					URL:         "https://www.wegottickets.com/Cafe9",
					ContentType: "text/html",
					Body:        readFixture(t, "cafe9_paged_1.html"),
					CapturedAt:  time.Date(2026, 4, 23, 19, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 362, "Cafe No. 9 listings", FetchResult{
					URL:         "https://www.wegottickets.com/Cafe9/page/2",
					ContentType: "text/html",
					Body:        readFixture(t, "cafe9_paged_2.html"),
					CapturedAt:  time.Date(2026, 4, 23, 19, 2, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 363, "Cafe No. 9 listings", FetchResult{
					URL:         "https://www.wegottickets.com/Cafe9/page/3",
					ContentType: "text/html",
					Body:        []byte(`<html><body><h2><a href="/event/700201">An evening with Page Three at Cafe No9</a></h2><p>0 SHEFFIELD: Cafe No9</p><p>P Friday 15th May, 2026</p><p>N Door time: 7:00pm, Start time: 7:30pm</p><p><a href="/event/700201">Event info</a></p></body></html>`),
					CapturedAt:  time.Date(2026, 4, 23, 19, 3, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 278, ReplayOptions{Limit: 20})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := len(report.Links), 2; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars), 3; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := report.Totals.Candidates, 3; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := report.Totals.Skips, 2; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
	if got, want := report.Calendars[1].Candidates[0].UID, "https://www.wegottickets.com/event/700101"; got != want {
		t.Fatalf("page 2 uid = %q, want %q", got, want)
	}
	if got, want := report.Calendars[2].Candidates[0].UID, "https://www.wegottickets.com/event/700201"; got != want {
		t.Fatalf("page 3 uid = %q, want %q", got, want)
	}
}

func TestReplayImportRunCafeNo9PaginationRespectsGlobalLinkedPageLimit(t *testing.T) {
	finishedAt := time.Date(2026, 4, 23, 19, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         279,
			StartedAt:  time.Date(2026, 4, 23, 19, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=1 candidates=2 skips=2 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 371, "Cafe No. 9 listings", FetchResult{
					URL:         "https://www.wegottickets.com/Cafe9",
					ContentType: "text/html",
					Body:        readFixture(t, "cafe9_paged_1.html"),
					CapturedAt:  time.Date(2026, 4, 23, 19, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 372, "Cafe No. 9 listings", FetchResult{
					URL:         "https://www.wegottickets.com/Cafe9/page/2",
					ContentType: "text/html",
					Body:        readFixture(t, "cafe9_paged_2.html"),
					CapturedAt:  time.Date(2026, 4, 23, 19, 2, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 279, ReplayOptions{Limit: 1})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := len(report.Links), 1; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars), 2; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := report.Totals.Candidates, 2; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
}

func TestReplayImportRunRebuildsLeadmillReportFromStoredLinkedICS(t *testing.T) {
	finishedAt := time.Date(2026, 4, 24, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         278,
			StartedAt:  time.Date(2026, 4, 24, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=1 candidates=1 skips=1 errors=0",
			Snapshots: []ReplaySnapshot{
				{
					ID:         401,
					SourceName: "The Leadmill listings",
					SourceURL:  "https://leadmill.co.uk/live/",
					CapturedAt: time.Date(2026, 4, 24, 12, 1, 0, 0, time.UTC),
					Payload: mustReplaySnapshotPayload(t, FetchResult{
						URL:         "https://leadmill.co.uk/live/",
						FinalURL:    "https://leadmill.co.uk/live/",
						Status:      "200 OK",
						StatusCode:  200,
						ContentType: "text/html",
						Body:        []byte(`<link rel="alternate" type="text/calendar" href="https://leadmill.co.uk/listings/?ical=1">`),
						CapturedAt:  time.Date(2026, 4, 24, 12, 1, 0, 0, time.UTC),
					}, nil),
				},
				{
					ID:         402,
					SourceName: "The Leadmill iCal feed",
					SourceURL:  "https://leadmill.co.uk/listings/?ical=1",
					CapturedAt: time.Date(2026, 4, 24, 12, 2, 0, 0, time.UTC),
					Payload: mustReplaySnapshotPayload(t, FetchResult{
						URL:         "https://leadmill.co.uk/listings/?ical=1",
						FinalURL:    "https://leadmill.co.uk/listings/?ical=1",
						Status:      "200 OK",
						StatusCode:  200,
						ContentType: "text/calendar",
						Body: []byte("BEGIN:VCALENDAR\n" +
							"BEGIN:VEVENT\n" +
							"UID:live-sheffield\n" +
							"SUMMARY:Maybe Gold - Yellow Arch\n" +
							"LOCATION:Yellow Arch, 30-36 Burton Road, Neepsend, S3 8BX\n" +
							"CATEGORIES:Live\n" +
							"DTSTART:20260501T190000Z\n" +
							"END:VEVENT\n" +
							"BEGIN:VEVENT\n" +
							"UID:not-live\n" +
							"SUMMARY:Club Night\n" +
							"LOCATION:The Leadmill, 6 Leadmill Road, Sheffield City Centre, Sheffield S1 4SE\n" +
							"CATEGORIES:Club\n" +
							"DTSTART:20260502T190000Z\n" +
							"END:VEVENT\n" +
							"END:VCALENDAR\n"),
						CapturedAt: time.Date(2026, 4, 24, 12, 2, 0, 0, time.UTC),
					}, nil),
				},
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 278, ReplayOptions{Limit: 20})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := report.Status, importStatusSucceeded; got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
	if got, want := report.Source, LeadmillSource; got != want {
		t.Fatalf("source = %q, want %q", got, want)
	}
	if got, want := report.SourceURL, "https://leadmill.co.uk/live/"; got != want {
		t.Fatalf("source url = %q, want %q", got, want)
	}
	if got, want := len(report.Links), 1; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Candidates), 1; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars[0].Skips), 1; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
	if got, want := report.Calendars[0].Candidates[0].Summary, "Maybe Gold"; got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
	if got, want := report.Calendars[0].Candidates[0].Location, "Yellow Arch"; got != want {
		t.Fatalf("location = %q, want %q", got, want)
	}
}

func TestReplayImportRunRebuildsCorporationReportFromStoredDetailPages(t *testing.T) {
	finishedAt := time.Date(2026, 4, 24, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         379,
			StartedAt:  time.Date(2026, 4, 24, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=2 candidates=2 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				{
					ID:         501,
					SourceName: "Corporation Sheffield live listings",
					SourceURL:  "https://www.corporation.org.uk/live/",
					CapturedAt: time.Date(2026, 4, 24, 12, 1, 0, 0, time.UTC),
					Payload: mustReplaySnapshotPayload(t, FetchResult{
						URL:         "https://www.corporation.org.uk/live/",
						FinalURL:    "https://www.corporation.org.uk/live/",
						Status:      "200 OK",
						StatusCode:  200,
						ContentType: "text/html",
						Body:        readFixture(t, "corporation_live.html"),
						CapturedAt:  time.Date(2026, 4, 24, 12, 1, 0, 0, time.UTC),
					}, nil),
				},
				{
					ID:         502,
					SourceName: "Corporation Sheffield event detail page",
					SourceURL:  "https://www.corporation.org.uk/event/tyketto/",
					CapturedAt: time.Date(2026, 4, 24, 12, 2, 0, 0, time.UTC),
					Payload: mustReplaySnapshotPayload(t, FetchResult{
						URL:         "https://www.corporation.org.uk/event/tyketto/",
						FinalURL:    "https://www.corporation.org.uk/event/tyketto/",
						Status:      "200 OK",
						StatusCode:  200,
						ContentType: "text/html",
						Body:        readFixture(t, "corporation_tyketto.html"),
						CapturedAt:  time.Date(2026, 4, 24, 12, 2, 0, 0, time.UTC),
					}, nil),
				},
				{
					ID:         503,
					SourceName: "Corporation Sheffield event detail page",
					SourceURL:  "https://www.corporation.org.uk/event/frog-lord/",
					CapturedAt: time.Date(2026, 4, 24, 12, 3, 0, 0, time.UTC),
					Payload: mustReplaySnapshotPayload(t, FetchResult{
						URL:         "https://www.corporation.org.uk/event/frog-lord/",
						FinalURL:    "https://www.corporation.org.uk/event/frog-lord/",
						Status:      "200 OK",
						StatusCode:  200,
						ContentType: "text/html",
						Body:        readFixture(t, "corporation_frog_lord.html"),
						CapturedAt:  time.Date(2026, 4, 24, 12, 3, 0, 0, time.UTC),
					}, nil),
				},
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 379, ReplayOptions{Limit: 20})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}

	if got, want := report.Status, importStatusSucceeded; got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
	if got, want := report.Source, CorporationSource; got != want {
		t.Fatalf("source = %q, want %q", got, want)
	}
	if got, want := len(report.Links), 2; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars), 2; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := report.Calendars[0].Candidates[0].Location, "Corporation"; got != want {
		t.Fatalf("location = %q, want %q", got, want)
	}
}

func TestReplayImportRunWrapsLoadError(t *testing.T) {
	_, err := ReplayImportRun(context.Background(), fakeReplayStore{err: errors.New("load failed")}, 91, ReplayOptions{Limit: 1})
	if err == nil {
		t.Fatal("expected load error")
	}
	if !strings.Contains(err.Error(), "load import run 91") || !strings.Contains(err.Error(), "load failed") {
		t.Fatalf("error = %v, want wrapped load failure", err)
	}
}

func TestReplayImportRunRejectsMalformedSnapshotJSON(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         92,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=0 candidates=0 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				{
					ID:         1201,
					SourceName: "Sidney & Matilda listings",
					SourceURL:  "https://www.sidneyandmatilda.com/",
					CapturedAt: time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
					Payload:    "{not-json",
				},
			},
		},
	}

	_, err := ReplayImportRun(context.Background(), store, 92, ReplayOptions{Limit: 1})
	if err == nil || !strings.Contains(err.Error(), "decode snapshot 1201 payload") {
		t.Fatalf("error = %v, want malformed JSON rejection", err)
	}
}

func TestReplayImportRunRejectsInvalidBase64Body(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         93,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=0 candidates=0 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				{
					ID:         1202,
					SourceName: "Sidney & Matilda listings",
					SourceURL:  "https://www.sidneyandmatilda.com/",
					CapturedAt: time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
					Payload:    `{"version":1,"body_base64":"not-base64","sha256":"abc","truncated":false,"metadata":{"url":"https://www.sidneyandmatilda.com/","final_url":"https://www.sidneyandmatilda.com/","body_bytes":1,"captured_at":"2026-04-20T12:01:00Z"}}`,
				},
			},
		},
	}

	_, err := ReplayImportRun(context.Background(), store, 93, ReplayOptions{Limit: 1})
	if err == nil || !strings.Contains(err.Error(), "decode snapshot 1202 body") {
		t.Fatalf("error = %v, want invalid base64 rejection", err)
	}
}

func TestReplayImportRunRejectsZeroLimit(t *testing.T) {
	store := fakeReplayStore{
		run: ReplayRun{
			ID:        76,
			StartedAt: time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			Status:    "succeeded",
		},
	}

	if _, err := ReplayImportRun(context.Background(), store, 76, ReplayOptions{}); err == nil || !strings.Contains(err.Error(), "limit must be between 1 and") {
		t.Fatalf("error = %v, want zero-limit rejection", err)
	}
}

func TestReplayImportRunMatchesSnapshotByFinalURL(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         78,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=1 candidates=1 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 201, "Sidney & Matilda listings", FetchResult{
					URL:         "https://www.sidneyandmatilda.com/",
					FinalURL:    "https://www.sidneyandmatilda.com/events/",
					ContentType: "text/html",
					Body:        []byte(`<a href="https://legacy.example.test/redirected.ics">Google Calendar ICS</a>`),
					CapturedAt:  time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 202, "Sidney & Matilda Google Calendar ICS", FetchResult{
					URL:         "https://redirect.example.test/original.ics",
					FinalURL:    "https://legacy.example.test/redirected.ics",
					ContentType: "text/calendar",
					Body: []byte(strings.Join([]string{
						"BEGIN:VCALENDAR",
						"BEGIN:VEVENT",
						"UID: one",
						"SUMMARY: One",
						"LOCATION: Sidney & Matilda",
						"DTSTART:20260501T190000Z",
						"END:VEVENT",
						"END:VCALENDAR",
						"",
					}, "\n")),
					CapturedAt: time.Date(2026, 4, 20, 12, 2, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 78, ReplayOptions{Limit: 1})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}
	if got, want := report.Calendars[0].URL, "https://legacy.example.test/redirected.ics"; got != want {
		t.Fatalf("calendar url = %q, want %q", got, want)
	}
	if got, want := report.Calendars[0].Snapshot.FinalURL, "https://legacy.example.test/redirected.ics"; got != want {
		t.Fatalf("calendar final url = %q, want %q", got, want)
	}
}

func TestReplayImportRunRejectsDuplicateICSSnapshotLookupKey(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         78,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=1 candidates=0 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 210, "Sidney & Matilda listings", FetchResult{
					URL:         "https://www.sidneyandmatilda.com/",
					FinalURL:    "https://www.sidneyandmatilda.com/events/",
					ContentType: "text/html",
					Body:        []byte(`<a href="https://legacy.example.test/live.ics">Google Calendar ICS</a>`),
					CapturedAt:  time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 211, "Sidney & Matilda Google Calendar ICS", FetchResult{
					URL:         "https://legacy.example.test/other.ics",
					FinalURL:    "https://legacy.example.test/live.ics",
					ContentType: "text/calendar",
					Body: []byte(strings.Join([]string{
						"BEGIN:VCALENDAR",
						"END:VCALENDAR",
						"",
					}, "\n")),
					CapturedAt: time.Date(2026, 4, 20, 12, 2, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 212, "Sidney & Matilda Google Calendar ICS", FetchResult{
					URL:         "https://legacy.example.test/live.ics",
					ContentType: "text/calendar",
					Body: []byte(strings.Join([]string{
						"BEGIN:VCALENDAR",
						"END:VCALENDAR",
						"",
					}, "\n")),
					CapturedAt: time.Date(2026, 4, 20, 12, 3, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	if _, err := ReplayImportRun(context.Background(), store, 78, ReplayOptions{Limit: 1}); err == nil || !strings.Contains(err.Error(), "duplicate ICS snapshot lookup key") {
		t.Fatalf("error = %v, want duplicate lookup key rejection", err)
	}
}

func TestReplayImportRunRejectsHashMismatch(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         79,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=1 candidates=0 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 301, "Sidney & Matilda listings", FetchResult{
					URL:         "https://www.sidneyandmatilda.com/",
					FinalURL:    "https://www.sidneyandmatilda.com/events/",
					ContentType: "text/html",
					Body:        []byte(`<a href="https://legacy.example.test/live.ics">Google Calendar ICS</a>`),
					CapturedAt:  time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
				}, func(envelope *SnapshotEnvelope) {
					envelope.SHA256 = strings.Repeat("0", len(envelope.SHA256))
				}),
			},
		},
	}

	if _, err := ReplayImportRun(context.Background(), store, 79, ReplayOptions{Limit: 1}); err == nil || !strings.Contains(err.Error(), "snapshot 301 hash mismatch") {
		t.Fatalf("error = %v, want snapshot 301 hash mismatch", err)
	}
}

func TestReplayImportRunRejectsMissingICSSnapshot(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         80,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=1 candidates=0 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 401, "Sidney & Matilda listings", FetchResult{
					URL:         "https://www.sidneyandmatilda.com/",
					FinalURL:    "https://www.sidneyandmatilda.com/events/",
					ContentType: "text/html",
					Body:        []byte(`<a href="https://legacy.example.test/live.ics">Google Calendar ICS</a>`),
					CapturedAt:  time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	if _, err := ReplayImportRun(context.Background(), store, 80, ReplayOptions{Limit: 1}); err == nil || !strings.Contains(err.Error(), "missing ICS snapshot") {
		t.Fatalf("error = %v, want missing ICS snapshot", err)
	}
}

func TestReplayImportRunSelectsSourceSnapshotByMetadata(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         81,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=1 candidates=1 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 601, "Sidney & Matilda Google Calendar ICS", FetchResult{
					URL:         "https://legacy.example.test/live.ics",
					ContentType: "text/calendar",
					Body: []byte(strings.Join([]string{
						"BEGIN:VCALENDAR",
						"BEGIN:VEVENT",
						"UID: one",
						"SUMMARY: One",
						"LOCATION: Sidney & Matilda",
						"DTSTART:20260501T190000Z",
						"END:VEVENT",
						"END:VCALENDAR",
						"",
					}, "\n")),
					CapturedAt: time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 602, "Sidney & Matilda listings", FetchResult{
					URL:         "https://www.sidneyandmatilda.com/",
					FinalURL:    "https://www.sidneyandmatilda.com/events/",
					ContentType: "text/html",
					Body:        []byte(`<a href="https://legacy.example.test/live.ics">Google Calendar ICS</a>`),
					CapturedAt:  time.Date(2026, 4, 20, 12, 2, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 81, ReplayOptions{Limit: 1})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}
	if report.Limit != 1 {
		t.Fatalf("limit = %d, want 1", report.Limit)
	}
	if report.Page == nil || report.Page.ID != 602 {
		t.Fatalf("page snapshot = %#v, want ID 602", report.Page)
	}
	if got, want := len(report.Links), 1; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
}

func TestReplayImportRunUsesExplicitLimitNotNotes(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         82,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=2 candidates=4 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 701, "Sidney & Matilda listings", FetchResult{
					URL:         "https://www.sidneyandmatilda.com/",
					FinalURL:    "https://www.sidneyandmatilda.com/events/",
					ContentType: "text/html",
					Body:        []byte(`<a href="https://legacy.example.test/live-one.ics">Google Calendar ICS</a><a href="https://legacy.example.test/live-two.ics">Google Calendar ICS</a>`),
					CapturedAt:  time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 702, "Sidney & Matilda Google Calendar ICS", FetchResult{
					URL:         "https://legacy.example.test/live-one.ics",
					ContentType: "text/calendar",
					Body: []byte(strings.Join([]string{
						"BEGIN:VCALENDAR",
						"BEGIN:VEVENT",
						"UID: one",
						"SUMMARY: One",
						"LOCATION: Sidney & Matilda",
						"DTSTART:20260501T190000Z",
						"END:VEVENT",
						"END:VCALENDAR",
						"",
					}, "\n")),
					CapturedAt: time.Date(2026, 4, 20, 12, 2, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 703, "Sidney & Matilda Google Calendar ICS", FetchResult{
					URL:         "https://legacy.example.test/live-two.ics",
					ContentType: "text/calendar",
					Body: []byte(strings.Join([]string{
						"BEGIN:VCALENDAR",
						"BEGIN:VEVENT",
						"UID: two",
						"SUMMARY: Two",
						"LOCATION: Sidney & Matilda",
						"DTSTART:20260502T190000Z",
						"END:VEVENT",
						"END:VCALENDAR",
						"",
					}, "\n")),
					CapturedAt: time.Date(2026, 4, 20, 12, 3, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	report, err := ReplayImportRun(context.Background(), store, 82, ReplayOptions{Limit: 1})
	if err != nil {
		t.Fatalf("replay import run: %v", err)
	}
	if report.Limit != 1 {
		t.Fatalf("limit = %d, want 1", report.Limit)
	}
	if got, want := len(report.Links), 1; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := len(report.Calendars), 1; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
}

func TestReplayImportRunRejectsUnfinishedRun(t *testing.T) {
	store := fakeReplayStore{
		run: ReplayRun{
			ID:        83,
			StartedAt: time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			Status:    "succeeded",
			Notes:     "links=0 candidates=0 skips=0 errors=0",
		},
	}

	if _, err := ReplayImportRun(context.Background(), store, 83, ReplayOptions{Limit: 1}); err == nil || !strings.Contains(err.Error(), "unfinished") {
		t.Fatalf("error = %v, want unfinished run rejection", err)
	}
}

func TestReplayImportRunRejectsNonSucceededRun(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         84,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "failed",
			Notes:      "links=0 candidates=0 skips=0 errors=1",
		},
	}

	if _, err := ReplayImportRun(context.Background(), store, 84, ReplayOptions{Limit: 1}); err == nil || !strings.Contains(err.Error(), "want \"succeeded\"") {
		t.Fatalf("error = %v, want status rejection", err)
	}
}

func TestReplayImportRunRejectsVersionMismatch(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         85,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=0 candidates=0 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 801, "Sidney & Matilda listings", FetchResult{
					URL:         "https://www.sidneyandmatilda.com/",
					FinalURL:    "https://www.sidneyandmatilda.com/events/",
					ContentType: "text/html",
					Body:        []byte(`<a href="https://legacy.example.test/live.ics">Google Calendar ICS</a>`),
					CapturedAt:  time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
				}, func(envelope *SnapshotEnvelope) {
					envelope.Version = 2
				}),
			},
		},
	}

	if _, err := ReplayImportRun(context.Background(), store, 85, ReplayOptions{Limit: 1}); err == nil || !strings.Contains(err.Error(), "version 2") {
		t.Fatalf("error = %v, want version rejection", err)
	}
}

func TestReplayImportRunRejectsMultiplePageSnapshots(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         86,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=0 candidates=0 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 901, "Sidney & Matilda listings", FetchResult{
					URL:         "https://www.sidneyandmatilda.com/",
					FinalURL:    "https://www.sidneyandmatilda.com/events/",
					ContentType: "text/html",
					Body:        []byte(`<a href="https://legacy.example.test/live.ics">Google Calendar ICS</a>`),
					CapturedAt:  time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
				}, nil),
				replayOKSnapshot(t, 902, "Sidney & Matilda listings", FetchResult{
					URL:         "https://www.sidneyandmatilda.com/",
					FinalURL:    "https://www.sidneyandmatilda.com/events/",
					ContentType: "text/html",
					Body:        []byte(`<a href="https://legacy.example.test/live.ics">Google Calendar ICS</a>`),
					CapturedAt:  time.Date(2026, 4, 20, 12, 2, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	if _, err := ReplayImportRun(context.Background(), store, 86, ReplayOptions{Limit: 1}); err == nil || !strings.Contains(err.Error(), "multiple source page snapshots") {
		t.Fatalf("error = %v, want multiple page rejection", err)
	}
}

func TestReplayImportRunRejectsNoPageSnapshot(t *testing.T) {
	finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
	store := fakeReplayStore{
		run: ReplayRun{
			ID:         87,
			StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
			FinishedAt: &finishedAt,
			Status:     "succeeded",
			Notes:      "links=0 candidates=0 skips=0 errors=0",
			Snapshots: []ReplaySnapshot{
				replayOKSnapshot(t, 1001, "Sidney & Matilda Google Calendar ICS", FetchResult{
					URL:         "https://legacy.example.test/live.ics",
					ContentType: "text/calendar",
					Body: []byte(strings.Join([]string{
						"BEGIN:VCALENDAR",
						"BEGIN:VEVENT",
						"UID: one",
						"SUMMARY: One",
						"LOCATION: Sidney & Matilda",
						"DTSTART:20260501T190000Z",
						"END:VEVENT",
						"END:VCALENDAR",
						"",
					}, "\n")),
					CapturedAt: time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
				}, nil),
			},
		},
	}

	if _, err := ReplayImportRun(context.Background(), store, 87, ReplayOptions{Limit: 1}); err == nil || !strings.Contains(err.Error(), "no source page snapshot") {
		t.Fatalf("error = %v, want missing page rejection", err)
	}
}

func TestReplayImportRunRejectsTruncatedOrFailedCalendarWithoutParsing(t *testing.T) {
	cases := []struct {
		name        string
		runID       int64
		truncated   bool
		statusCode  int
		wantErrText string
	}{
		{name: "truncated", runID: 88, truncated: true, statusCode: 200, wantErrText: "ICS response was truncated"},
		{name: "non-2xx", runID: 89, truncated: false, statusCode: 500, wantErrText: "ICS returned HTTP 500"},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			finishedAt := time.Date(2026, 4, 20, 12, 30, 0, 0, time.UTC)
			store := fakeReplayStore{
				run: ReplayRun{
					ID:         tc.runID,
					StartedAt:  time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC),
					FinishedAt: &finishedAt,
					Status:     "succeeded",
					Notes:      "links=1 candidates=1 skips=0 errors=0",
					Snapshots: []ReplaySnapshot{
						replayOKSnapshot(t, 1101, "Sidney & Matilda listings", FetchResult{
							URL:         "https://www.sidneyandmatilda.com/",
							FinalURL:    "https://www.sidneyandmatilda.com/events/",
							ContentType: "text/html",
							Body:        []byte(`<a href="https://legacy.example.test/live.ics">Google Calendar ICS</a>`),
							CapturedAt:  time.Date(2026, 4, 20, 12, 1, 0, 0, time.UTC),
						}, nil),
						replayOKSnapshot(t, 1102, "Sidney & Matilda Google Calendar ICS", FetchResult{
							URL:         "https://legacy.example.test/live.ics",
							ContentType: "text/calendar",
							Body: []byte(strings.Join([]string{
								"BEGIN:VCALENDAR",
								"BEGIN:VEVENT",
								"UID: one",
								"SUMMARY: One",
								"LOCATION: Sidney & Matilda",
								"DTSTART:20260501T190000Z",
								"END:VEVENT",
								"END:VCALENDAR",
								"",
							}, "\n")),
							CapturedAt: time.Date(2026, 4, 20, 12, 2, 0, 0, time.UTC),
						}, func(envelope *SnapshotEnvelope) {
							envelope.Truncated = tc.truncated
							envelope.Metadata.StatusCode = tc.statusCode
						}),
					},
				},
			}

			report, err := ReplayImportRun(context.Background(), store, tc.runID, ReplayOptions{Limit: 1})
			if !errors.Is(err, ErrRunFailed) {
				t.Fatalf("error = %v, want ErrRunFailed", err)
			}
			if report.Status != importStatusFailed {
				t.Fatalf("status = %q, want failed", report.Status)
			}
			if got, want := len(report.Calendars), 1; got != want {
				t.Fatalf("calendars = %d, want %d", got, want)
			}
			if got, want := len(report.Calendars[0].Candidates), 0; got != want {
				t.Fatalf("candidates = %d, want %d", got, want)
			}
			if got, want := len(report.Calendars[0].Errors), 1; got != want {
				t.Fatalf("calendar errors = %d, want %d", got, want)
			}
			if !strings.Contains(report.Calendars[0].Errors[0], tc.wantErrText) {
				t.Fatalf("calendar error = %q, want %q", report.Calendars[0].Errors[0], tc.wantErrText)
			}
		})
	}
}

type fakeReplayStore struct {
	run ReplayRun
	err error
}

func (s fakeReplayStore) LoadImportRun(_ context.Context, id int64) (ReplayRun, error) {
	if s.err != nil {
		return ReplayRun{}, s.err
	}
	run := s.run
	run.ID = id
	return run, nil
}

func replayOKSnapshot(t *testing.T, id int64, name string, result FetchResult, mutate func(*SnapshotEnvelope)) ReplaySnapshot {
	t.Helper()

	if result.FinalURL == "" {
		result.FinalURL = result.URL
	}
	result.Status = "200 OK"
	result.StatusCode = 200
	return ReplaySnapshot{
		ID:         id,
		SourceName: name,
		SourceURL:  result.URL,
		CapturedAt: result.CapturedAt,
		Payload:    mustReplaySnapshotPayload(t, result, mutate),
	}
}

func mustReplaySnapshotPayload(t *testing.T, result FetchResult, mutate func(*SnapshotEnvelope)) string {
	t.Helper()

	envelope := NewSnapshotEnvelope(result)
	if mutate != nil {
		mutate(&envelope)
	}
	raw, err := json.Marshal(envelope)
	if err != nil {
		t.Fatalf("marshal snapshot envelope: %v", err)
	}
	return string(raw)
}
