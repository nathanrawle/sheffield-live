package ingest

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestExtractCrookesClubSecondaryPages(t *testing.T) {
	got, err := ExtractCrookesClubSecondaryPages("https://crookesclub.co.uk/", readFixture(t, "crookes_club_home.html"), 10)
	if err != nil {
		t.Fatalf("extract secondary pages: %v", err)
	}

	want := []string{"https://crookesclub.co.uk/lounge-live-music"}
	if len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("links = %#v, want %#v", got, want)
	}
}

func TestExtractCrookesClubSecondaryPagesIncludesKnownLoungePage(t *testing.T) {
	got, err := ExtractCrookesClubSecondaryPages("https://crookesclub.co.uk/", []byte(`<html><body>No lounge nav today</body></html>`), 10)
	if err != nil {
		t.Fatalf("extract secondary pages: %v", err)
	}

	want := []string{"https://crookesclub.co.uk/lounge-live-music"}
	if len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("links = %#v, want %#v", got, want)
	}
}

func TestParseCrookesClubSourcePageParsesHomepageMusicEventAndSkipsNonMusic(t *testing.T) {
	result := ParseCrookesClubSourcePage("https://crookesclub.co.uk/", readFixture(t, "crookes_club_home.html"), 20)

	if got, want := len(result.Errors), 0; got != want {
		t.Fatalf("errors = %#v, want none", result.Errors)
	}
	if got, want := len(result.Candidates), 1; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 2; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}

	candidate := result.Candidates[0]
	if got, want := candidate.Summary, "Kat Eaton"; got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
	if got, want := candidate.Location, crookesClubVenueName; got != want {
		t.Fatalf("location = %q, want %q", got, want)
	}
	if got, want := candidate.RoomText, crookesClubConcertRoomName; got != want {
		t.Fatalf("room text = %q, want %q", got, want)
	}
	if got, want := candidate.Rooms, []RoomCandidate{{Slug: "concert-room", Name: crookesClubConcertRoomName}}; len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("rooms = %#v, want %#v", got, want)
	}
	if got, want := candidate.StartAt, "2026-10-03T18:00:00Z"; got != want {
		t.Fatalf("start at = %q, want %q", got, want)
	}
	if got, want := candidate.UID, "crookes-club|concert-room|kat eaton|2026-10-03T18:00:00Z"; got != want {
		t.Fatalf("uid = %q, want %q", got, want)
	}
	if got, want := candidate.URL, "https://crookesclub.co.uk/"; got != want {
		t.Fatalf("url = %q, want %q", got, want)
	}
	if got, want := result.Skips[0].Reason, "comedy"; got != want {
		t.Fatalf("first skip = %q, want %q", got, want)
	}
	if got, want := result.Skips[1].Reason, "non-music social event"; got != want {
		t.Fatalf("second skip = %q, want %q", got, want)
	}
}

func TestCrookesClubHomepageWholeWords(t *testing.T) {
	for _, tc := range []struct {
		title, body, reason string
	}{
		{"The Liverpool Beatles Tribute", "Live in concert", ""},
		{"Kat Eaton", "With support from Blackpool", ""},
		{"Pool Night", "Club championship", "non-music social event"},
		{"Club Night", "Tonight: POOL!", "non-music social event"},
		{"Pool Night", "Plus CoMeDy!", "comedy"},
		{"Comedy Night", "England vs France", "non-music social event"},
	} {
		t.Run(tc.title+" "+tc.body, func(t *testing.T) {
			raw := []byte(`<h2>Upcoming Dates For Your Diary</h2>
				<h4>` + tc.title + `</h4><p>` + tc.body + `</p>
				<p>Thursday 31st December 2026</p><p>8pm</p>
				<h2>What We Offer</h2>`)
			result := ParseCrookesClubSourcePage("https://crookesclub.co.uk/", raw, 20)
			if len(result.Errors) != 0 {
				t.Fatalf("errors = %v", result.Errors)
			}
			if tc.reason == "" {
				if len(result.Skips) != 0 || len(result.Candidates) != 1 || result.Candidates[0].Summary != tc.title {
					t.Fatalf("expected music card, got %+v", result)
				}
				return
			}
			want := ParseSkip{Summary: tc.title, Reason: tc.reason, Filtered: true}
			if len(result.Candidates) != 0 || len(result.Skips) != 1 || result.Skips[0] != want {
				t.Fatalf("expected skip %+v, got %+v", want, result)
			}
		})
	}
}

func TestCrookesClubHomepageCardsWithoutStartTimes(t *testing.T) {
	result := ParseCrookesClubSourcePage("https://crookesclub.co.uk/", readFixture(t, "crookes_club_home_cards.html"), 20)
	if len(result.Errors) != 0 || len(result.Candidates) != 0 || len(result.Skips) != 3 {
		t.Fatalf("unexpected result: %+v", result)
	}
	for i, want := range []ParseSkip{
		{Summary: "The Comedy Village", Reason: "comedy", Filtered: true},
		{Summary: "King King", Reason: "missing event start time", Filtered: true},
		{Summary: "Acoustic Angels", Reason: "missing event start time", Filtered: true},
	} {
		if got := result.Skips[i]; got != want {
			t.Errorf("skip %d = %+v, want %+v", i, got, want)
		}
	}
}

func TestCrookesClubHomepageUsesVisibleHeadingForIdentity(t *testing.T) {
	raw := []byte(`<h2><span>Upcoming Dates&nbsp;For Your Diary</span></h2>
		<h4><span>Band &amp; Friends</span></h4>
		<div role="presentation" data-ux="ContentCardHeading" aria-hidden="true">The Comedy Village</div>
		<p>Thursday31st December 2026</p><p>8pm</p>
		<h4>Band &amp; Friends</h4>
		<p>Thursday 31st December 2026</p><p>8pm</p>
		<h2><span>What We Offer</span></h2>`)
	result := ParseCrookesClubSourcePage("https://crookesclub.co.uk/", raw, 20)
	if len(result.Errors) != 0 || len(result.Skips) != 0 || len(result.Candidates) != 1 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if got, want := result.Candidates[0].UID, "crookes-club|concert-room|band &amp; friends|2026-12-31T20:00:00Z"; got != want {
		t.Errorf("UID = %q, want %q", got, want)
	}
}

func TestCrookesClubLoungeScheduleWithoutYears(t *testing.T) {
	raw := []byte(`<h4>All free entry. Live music starts at 8:45pm.</h4>
		<h4>Upcoming Artistes</h4>
		<p><ul><li>Saturday 12th September</li></ul></p><p><span>SI. Cottingham</span></p>
		<p><ul><li>Saturday 19th September&nbsp;</li></ul></p><p><span>RJ Alan&nbsp;</span></p>
		<p>Copyright © 2018 Crookes Club</p>
		<h3>King King</h3><p>Friday 11th December 2026</p>`)
	result := ParseCrookesClubSourcePage("https://crookesclub.co.uk/lounge-live-music", raw, 20)
	if len(result.Errors) != 0 || len(result.Candidates) != 0 || len(result.Skips) != 2 {
		t.Fatalf("unexpected result: %+v", result)
	}
	for i, artist := range []string{"SI. Cottingham", "RJ Alan"} {
		if got := result.Skips[i]; got.Summary != artist || got.Reason != "missing deterministic year" || !got.Filtered {
			t.Errorf("unexpected skip for %q: %+v", artist, got)
		}
	}
}

func TestCrookesClubUnrecognizedRowsAreNotFiltered(t *testing.T) {
	raw := []byte(`<h2>UPCOMING DATES FOR YOUR DIARY</h2>
		<h4>New format</h4><p>Visit the calendar</p>
		<h4>Unknown month</h4><p>12 Tickets</p>
		<h4>Invalid date</h4><p>31st February 2026</p>
		<h4>Unrecognized time</h4><p>3rd October 2026 19h30</p>
		<h4>Unrecognized time line</h4><p>3rd October 2026</p><p>Doors 19h30</p>
		<h2>What We Offer</h2>`)
	result := ParseCrookesClubSourcePage("https://crookesclub.co.uk/", raw, 20)
	if len(result.Skips) != 5 {
		t.Fatalf("unexpected result: %+v", result)
	}
	for _, skip := range result.Skips {
		if skip.Filtered {
			t.Errorf("unexpected intentional exclusion: %+v", skip)
		}
	}
}

func TestCrookesClubLoungeTrailingDateWithoutArtist(t *testing.T) {
	raw := []byte(`<h4>Upcoming Artistes</h4><p>Saturday 12th September 2026</p><p>Copyright</p>`)
	result := ParseCrookesClubSourcePage("https://crookesclub.co.uk/lounge-live-music", raw, 20)
	if len(result.Errors) != 0 || len(result.Candidates) != 0 || len(result.Skips) != 1 ||
		result.Skips[0].Filtered || result.Skips[0].Reason != "missing artist" {
		t.Fatalf("unexpected result: %+v", result)
	}
}

func TestCrookesClubLoungeMissingArtistDoesNotConsumeNextDate(t *testing.T) {
	raw := []byte(`<h4>Live music starts at 8:45pm.</h4>
		<h4>Upcoming Artistes</h4>
		<p>Saturday 12th September 2026</p>
		<p>Saturday 19th September 2026</p><p>RJ Alan</p>
		<p>Copyright</p>`)
	result := ParseCrookesClubSourcePage("https://crookesclub.co.uk/lounge-live-music", raw, 20)
	if len(result.Errors) != 0 || len(result.Skips) != 1 || len(result.Candidates) != 1 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if result.Skips[0].Filtered || result.Skips[0].Reason != "missing artist" || result.Candidates[0].Summary != "RJ Alan" {
		t.Errorf("unexpected result: %+v", result)
	}
}

func TestCrookesClubRejectsEmptyLoungeRows(t *testing.T) {
	for _, body := range []string{"<p>&nbsp;</p>", "<p>Image</p>"} {
		raw := []byte("<h4>Upcoming Artistes</h4>" + body + "<h4>Copyright</h4>")
		result := ParseCrookesClubSourcePage("https://crookesclub.co.uk/lounge-live-music", raw, 20)
		if len(result.Errors) != 1 || result.Errors[0] != "no Crookes Club lounge rows found" {
			t.Errorf("lounge body %q: errors = %v, want no lounge rows error", body, result.Errors)
		}
	}
}

func TestCrookesClubRequiresRecognizableSections(t *testing.T) {
	for path, raw := range map[string]string{
		"/events":            `<h1>Events</h1><p>Coming soon</p><p>Copyright</p>`,
		"/":                  `<h2>UPCOMING DATES FOR YOUR DIARY</h2><h4>Tickets</h4><h2>What We Offer</h2>`,
		"/lounge-live-music": `<h4>Upcoming Artistes</h4><p>Visit the calendar</p><p>Copyright</p>`,
	} {
		result := ParseCrookesClubSourcePage("https://crookesclub.co.uk"+path, []byte(raw), 20)
		if len(result.Errors) == 0 {
			t.Errorf("missing structural error for %s: %+v", path, result)
		}
	}
}

func TestParseCrookesClubSourcePageParsesLoungeArtistesWithDefaultTime(t *testing.T) {
	result := ParseCrookesClubSourcePage("https://crookesclub.co.uk/lounge-live-music", readFixture(t, "crookes_club_lounge.html"), 20)

	if got, want := len(result.Errors), 0; got != want {
		t.Fatalf("errors = %#v, want none", result.Errors)
	}
	if got, want := len(result.Candidates), 2; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
	if got, want := result.Skips[0].Reason, "missing deterministic year"; got != want {
		t.Fatalf("skip reason = %q, want %q", got, want)
	}

	first := result.Candidates[0]
	if got, want := first.Summary, "Thomas Marx"; got != want {
		t.Fatalf("first summary = %q, want %q", got, want)
	}
	if got, want := first.RoomText, crookesClubLoungeRoomName; got != want {
		t.Fatalf("first room text = %q, want %q", got, want)
	}
	if got, want := first.StartAt, "2026-01-03T20:45:00Z"; got != want {
		t.Fatalf("first start at = %q, want %q", got, want)
	}
	if got, want := first.UID, "crookes-club|lounge|thomas marx|2026-01-03T20:45:00Z"; got != want {
		t.Fatalf("first uid = %q, want %q", got, want)
	}

	second := result.Candidates[1]
	if got, want := second.Summary, "John C Morgan"; got != want {
		t.Fatalf("second summary = %q, want %q", got, want)
	}
	if got, want := second.StartAt, "2026-01-10T20:45:00Z"; got != want {
		t.Fatalf("second start at = %q, want %q", got, want)
	}
}

func TestRunManualCrookesClubParsesHomepageAndLoungePages(t *testing.T) {
	ctx := context.Background()
	store := &fakeStore{now: time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)}
	homepageURL := "https://crookesclub.co.uk/"
	loungeURL := "https://crookesclub.co.uk/lounge-live-music"
	fetcher := fakeFetcher{
		results: map[string]FetchResult{
			homepageURL: {
				URL:         homepageURL,
				FinalURL:    homepageURL,
				Status:      "200 OK",
				StatusCode:  200,
				ContentType: "text/html",
				Body:        readFixture(t, "crookes_club_home.html"),
				CapturedAt:  time.Date(2026, 5, 24, 12, 1, 0, 0, time.UTC),
			},
			loungeURL: {
				URL:         loungeURL,
				FinalURL:    loungeURL,
				Status:      "200 OK",
				StatusCode:  200,
				ContentType: "text/html",
				Body:        readFixture(t, "crookes_club_lounge.html"),
				CapturedAt:  time.Date(2026, 5, 24, 12, 2, 0, 0, time.UTC),
			},
		},
	}

	report, err := RunManual(ctx, store, fetcher, Options{Source: CrookesClubSource, Limit: 20})
	if err != nil {
		t.Fatalf("run manual: %v", err)
	}

	if got, want := report.Status, importStatusSucceeded; got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
	if got, want := len(report.Links), 1; got != want {
		t.Fatalf("links = %d, want %d", got, want)
	}
	if got, want := report.Links[0], loungeURL; got != want {
		t.Fatalf("link = %q, want %q", got, want)
	}
	if got, want := len(report.Calendars), 2; got != want {
		t.Fatalf("calendars = %d, want %d", got, want)
	}
	if got, want := report.Totals.Candidates, 3; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := report.Totals.Skips, 3; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
	if got, want := len(store.snapshots), 2; got != want {
		t.Fatalf("snapshots = %d, want %d", got, want)
	}

	if got, want := report.Calendars[0].URL, homepageURL; got != want {
		t.Fatalf("homepage calendar url = %q, want %q", got, want)
	}
	if got, want := report.Calendars[0].Candidates[0].RoomText, crookesClubConcertRoomName; got != want {
		t.Fatalf("homepage room text = %q, want %q", got, want)
	}
	if got, want := report.Calendars[1].URL, loungeURL; got != want {
		t.Fatalf("lounge calendar url = %q, want %q", got, want)
	}
	if got, want := report.Calendars[1].Candidates[0].RoomText, crookesClubLoungeRoomName; got != want {
		t.Fatalf("lounge room text = %q, want %q", got, want)
	}
}

func TestReviewStageCrookesClubAuthoritativeSourceAndRoomEvidence(t *testing.T) {
	catalog, err := LoadRepoCatalog()
	if err != nil {
		t.Fatalf("load repo catalog: %v", err)
	}

	report := Report{
		Source:      CrookesClubSource,
		SourceURL:   "https://crookesclub.co.uk/",
		ImportRunID: 42,
		Status:      importStatusSucceeded,
		Calendars: []CalendarReport{
			{
				URL: "https://crookesclub.co.uk/",
				Candidates: []EventCandidate{
					{
						UID:         "crookes-club|concert-room|kat eaton|2026-10-03T18:00:00Z",
						Summary:     "Kat Eaton",
						Location:    crookesClubVenueName,
						LocationRaw: crookesClubVenueName,
						RoomText:    crookesClubConcertRoomName,
						Rooms:       []RoomCandidate{{Slug: "concert-room", Name: crookesClubConcertRoomName}},
						URL:         "https://crookesclub.co.uk/",
						Status:      "Listed",
						StartAt:     "2026-10-03T18:00:00Z",
					},
				},
			},
		},
	}

	clusters := ReviewClustersFromReportWithCatalog(catalog, report)
	if got, want := len(clusters), 1; got != want {
		t.Fatalf("clusters = %d, want %d", got, want)
	}

	cluster := clusters[0]
	if got, want := cluster.Candidates[0].VenueSlug, CrookesClubSource; got != want {
		t.Fatalf("venue slug = %q, want %q", got, want)
	}
	if got, want := cluster.AuthoritativeSourceName, "Crookes Club manual ingest"; got != want {
		t.Fatalf("authoritative source name = %q, want %q", got, want)
	}
	if got, want := cluster.AuthoritativeSourceURL, "https://crookesclub.co.uk/"; got != want {
		t.Fatalf("authoritative source url = %q, want %q", got, want)
	}
	if got, want := cluster.AuthoritativeSourceEventKey, "uid:crookes-club|concert-room|kat eaton|2026-10-03T18:00:00Z"; got != want {
		t.Fatalf("authoritative source event key = %q, want %q", got, want)
	}

	inputs := ReviewStageClusterEventReviewEvidenceInputs(cluster)
	if got, want := len(inputs), 1; got != want {
		t.Fatalf("review evidence inputs = %d, want %d", got, want)
	}

	var payload map[string]any
	if err := json.Unmarshal([]byte(inputs[0].Payload), &payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if got, want := payload["group_authoritative_source_name"], "Crookes Club manual ingest"; got != want {
		t.Fatalf("payload authoritative source name = %#v, want %#v", got, want)
	}
	if got, want := payload["candidate_room_text"], crookesClubConcertRoomName; got != want {
		t.Fatalf("payload room text = %#v, want %#v", got, want)
	}
	rooms, ok := payload["candidate_rooms"].([]any)
	if !ok || len(rooms) != 1 {
		t.Fatalf("payload candidate rooms = %#v, want one room", payload["candidate_rooms"])
	}
	room, ok := rooms[0].(map[string]any)
	if !ok {
		t.Fatalf("payload room = %#v, want object", rooms[0])
	}
	if got, want := room["venue_slug"], CrookesClubSource; got != want {
		t.Fatalf("payload room venue slug = %#v, want %#v", got, want)
	}
	if got, want := room["slug"], "concert-room"; got != want {
		t.Fatalf("payload room slug = %#v, want %#v", got, want)
	}
	if got, want := payload["source_authority"], "authoritative"; got != want {
		t.Fatalf("payload source authority = %#v, want %#v", got, want)
	}
}

const crookesClubTicketFixture = `<script type="application/ld+json">{
 "@type":"MusicEvent","name":"The Dizzy Club","url":"https://wegottickets.com/f/19865",
 "image":"https://static.wegottickets.com/images/events/69f0afb2ca5f6_event.jpeg",
 "startDate":"2026-12-30T20:00:00+00:00",
 "location":{"@type":"Place","name":"Sheffield Crookes Social Club","address":"Mulehouse Rd Sheffield S10 1TD"}
}</script><p>Door time: 7:00pm, start time: 8:00pm</p>`

func TestCrookesClubTicketDescription(t *testing.T) {
	const ticket = "https://wegottickets.com/f/19865"
	const flattened = "with The Retrobates - Welcome!Line up:Craig - guitarHotrod - vocalsJohnny - Bass"
	body := strings.Replace(crookesClubTicketFixture, `"@type":"MusicEvent"`, `"@type":"MusicEvent","description":"`+flattened+`"`, 1)
	for _, tc := range []struct{ name, detail, want string }{
		{"event information", `<p class='subtitle'>with The Retrobates</p>
			<h2 class="stripe-heading">Event information</h2>
			<main>Welcome!<br>
<br>
Line up:<br>
Craig - guitar<br>
Hotrod - vocals<br>
Johnny - Bass</main><p>Venue details</p>`,
			"with The Retrobates\n\nWelcome!\n\nLine up:\nCraig - guitar\nHotrod - vocals\nJohnny - Bass"},
		{"unrelated content", `<main>Venue details</main>`, flattened},
		{"empty information", `<h2>Event information</h2><main><br></main>`, flattened},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := ParseCrookesClubSourcePage(ticket, []byte(body+tc.detail), 20)
			if len(got.Candidates) != 1 || got.Candidates[0].Description != tc.want {
				t.Fatalf("parse = %+v, want description %q", got, tc.want)
			}
		})
	}
}

func TestCrookesClubOfficialEventTicketsLiveAndReplay(t *testing.T) {
	const home = "https://crookesclub.co.uk/"
	const lounge = home + "lounge-live-music"
	const events = home + "events"
	const ticket = "https://wegottickets.com/f/19865"
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	root := append(readFixture(t, "crookes_club_home_cards.html"), []byte(`<a href="/events">Events</a>`)...)
	pages := map[string][]byte{
		home:   root,
		lounge: []byte(`<h3>Upcoming Artistes</h3><p>Saturday 12th September</p><p>Artist</p><p>Copyright</p>`),
		events: []byte(`<a href="https://wegottickets.com/f/1">Header</a>
   <h1>Events</h1><h4>The Dizzy Club</h4><p>Wednesday 30th December 2026</p>
   <a href="https://wegottickets.com/f/19865?click_id=tracking">Tickets</a>
   <a href="https://wegottickets.com/f/19865/">Duplicate</a>
   <a href="https://wegottickets.com.evil.test/f/3">Not a provider</a>
   <a href="https://wegottickets.com/f/3/more">Not a ticket</a>
   <a href="https://elsewhere.test@wegottickets.com/f/4">User info</a>
   <p>Copyright</p><a href="https://wegottickets.com/f/2">Footer</a>`),
		ticket: []byte(crookesClubTicketFixture),
	}
	store := &fakeStore{now: now}
	fetcher := fakeFetcher{results: map[string]FetchResult{}}
	for key, body := range pages {
		fetcher.results[key] = FetchResult{URL: key, StatusCode: 200, Body: body, CapturedAt: now}
	}
	live, err := RunManual(context.Background(), store, fetcher, Options{Source: CrookesClubSource, Limit: 20})
	if err != nil || live.Totals.Candidates != 1 || live.Totals.Snapshots != 4 || len(live.Links) != 3 || live.Links[2] != ticket {
		t.Fatalf("live: %+v links %v calendars %+v err %v", live.Totals, live.Links, live.Calendars, err)
	}
	clusters := ReviewClustersFromReport(live)
	if len(clusters) != 1 || clusters[0].Candidates[0].VenueSlug != "crookes-club" || clusters[0].AuthoritativeSourceName == "" {
		t.Fatalf("ticket did not stage under the club's owned venue: %+v", clusters)
	}
	c := live.Calendars[3].Candidates[0]
	if c.ImageSourceURL != "https://static.wegottickets.com/images/events/69f0afb2ca5f6_event.jpeg" || c.ImageAlt != c.Summary {
		t.Fatalf("missing ticket artwork: %+v", c)
	}
	if c.StartAt != "2026-12-30T20:00:00Z" || c.Location != crookesClubVenueName || c.LocationRaw != "Crookes Club, Mulehouse Rd Sheffield S10 1TD" || c.URL != ticket || c.RoomText != "" {
		t.Fatalf("ticket: %+v", c)
	}
	replay := fakeReplayStore{run: ReplayRun{ID: 1, FinishedAt: &now, Status: importStatusSucceeded, Notes: "links=3 candidates=1 skips=4 errors=0"}}
	for i, u := range []string{home, lounge, events, ticket} {
		replay.run.Snapshots = append(replay.run.Snapshots, ReplaySnapshot{ID: int64(i + 1), SourceName: "Crookes Club listings", SourceURL: u, CapturedAt: now, Payload: store.snapshots[i].payload})
	}
	got, err := ReplayImportRun(context.Background(), replay, 1, ReplayOptions{Limit: 20})
	if err != nil || got.Totals != live.Totals || got.Calendars[3].Candidates[0].StartAt != c.StartAt {
		t.Fatalf("replay: %+v err %v", got.Totals, err)
	}
	if got.Calendars[3].Candidates[0].ImageSourceURL != c.ImageSourceURL {
		t.Fatal("replay lost the ticket artwork")
	}
	t.Run("filtered listings with a discovery index", func(t *testing.T) {
		provider := fetcher.results[ticket]
		provider.Body = []byte(strings.ReplaceAll(crookesClubTicketFixture, "MusicEvent", "SocialEvent"))
		fetcher.results[ticket] = provider
		filteredStore := &fakeStore{now: now}
		filtered, err := RunManual(context.Background(), filteredStore, fetcher, Options{Source: CrookesClubSource, Limit: 20})
		if err != nil || filtered.Totals.Candidates != 0 || filtered.Totals.Skips != 5 || filtered.Status != importStatusSucceeded {
			t.Fatalf("filtered run %+v, error %v", filtered.Totals, err)
		}
		replay.run.Snapshots[3].Payload = filteredStore.snapshots[3].payload
		again, err := ReplayImportRun(context.Background(), replay, 1, ReplayOptions{Limit: 20})
		if err != nil || again.Totals != filtered.Totals || again.Status != filtered.Status {
			t.Fatalf("filtered replay %+v, error %v", again.Totals, err)
		}
	})
	replay.run.Snapshots = replay.run.Snapshots[:2]
	if _, err := ReplayImportRun(context.Background(), replay, 1, ReplayOptions{Limit: 20}); err == nil {
		t.Fatal("missing recorded events page should fail")
	}
	replay.run.Notes = "links=1 candidates=0 skips=4 errors=0"
	legacy, err := ReplayImportRun(context.Background(), replay, 1, ReplayOptions{Limit: 20})
	if err != nil || legacy.Totals.Snapshots != 2 || legacy.Totals.Candidates != 0 {
		t.Fatalf("original two-page run: %+v err %v", legacy.Totals, err)
	}
}

func TestCrookesClubTicketNeedsMusicAndVenueEvidence(t *testing.T) {
	for _, change := range [][2]string{
		{"MusicEvent", "TheaterEvent"}, {"MusicEvent", "Event"}, {"Sheffield Crookes Social Club", "Other Venue"},
		{"S10 1TD", "S2 5TS"}, {"2026-12-30T20:00:00+00:00", "2026-12-30"}, {"/f/19865", "/f/999999"},
	} {
		body := strings.ReplaceAll(crookesClubTicketFixture, change[0], change[1])
		got := ParseCrookesClubSourcePage("https://wegottickets.com/f/19865", []byte(body), 20)
		if len(got.Candidates) > 0 || len(got.Errors)+len(got.Skips) == 0 {
			t.Errorf("change %q: %+v", change, got)
		}
	}
}
