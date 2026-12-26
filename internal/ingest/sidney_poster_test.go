package ingest

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

type sidneyPosterFetcher struct{ fakeFetcher }

func (f sidneyPosterFetcher) FetchWithURLValidator(ctx context.Context, link string, validate func(string) error) (FetchResult, error) {
	if err := validate(link); err != nil {
		return FetchResult{}, err
	}
	result, err := f.Fetch(ctx, link)
	if err == nil && result.FinalURL != "" {
		err = validate(result.FinalURL)
	}
	return result, err
}

func TestSidneyTicketPosterLiveAndReplay(t *testing.T) {
	const home = "https://www.sidneyandmatilda.com/"
	const event = home + "events/leo-middea-brazil"
	const ics = event + "?format=ical"
	const ticket = "https://fatso.ma/fzwh8"
	const final = "https://www.fatsoma.com/e/zw577r5y/leo-middea?utm_source=venue"
	const poster = "https://cdn2.fatsoma.com/media/leo.jpg"
	when := time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC)
	detail := strings.ReplaceAll(string(readFixture(t, "sidney_detail.html")), "https://tickets.example.test/leo", ticket)
	payload := `<script type="application/ld+json">{"@type":"Event","name":"Leo Middea (Brazil) + Support","location":{"name":"Sidney & Matilda"},"startDate":"2026-05-04T18:30:00.000Z","image":"` + poster + `"}</script>`
	results := map[string]FetchResult{
		home:   {URL: home, StatusCode: 200, CapturedAt: when, Body: []byte(`<a href="` + event + `">Leo Middea (Brazil)</a><a href="` + ics + `">ICS</a>`)},
		ics:    {URL: ics, StatusCode: 200, CapturedAt: when, Body: []byte("BEGIN:VCALENDAR\nBEGIN:VEVENT\nUID:leo\nSUMMARY:Leo Middea (Brazil)\nDTSTART:20260504T183000Z\nURL:" + event + "\nEND:VEVENT\nEND:VCALENDAR")},
		event:  {URL: event, StatusCode: 200, CapturedAt: when, Body: []byte(detail)},
		ticket: {URL: ticket, FinalURL: final, StatusCode: 200, CapturedAt: when, Body: []byte(payload)},
	}
	// The venue sometimes publishes the same show twice under two different URLs.
	const alias = home + "events/second-listing"
	const aliasICS = alias + "?format=ical"
	page := results[home]
	page.Body = append(page.Body, `<a href="`+alias+`">Leo Middea (Brazil)</a><a href="`+aliasICS+`">ICS</a>`...)
	results[home] = page
	results[alias] = FetchResult{URL: alias, StatusCode: 200, CapturedAt: when, Body: []byte(detail)}
	aliasData := strings.Replace(string(results[ics].Body), "UID:leo", "UID:second", 1)
	results[aliasICS] = FetchResult{URL: aliasICS, StatusCode: 200, CapturedAt: when, Body: []byte(strings.Replace(aliasData, event, alias, 1))}
	st := &fakeStore{now: when}
	var calls []string
	fetcher := sidneyPosterFetcher{fakeFetcher{results: results, calls: &calls}}
	live, err := RunManual(context.Background(), st, fetcher, Options{Source: DefaultSource, Limit: 2})
	if err != nil || live.Totals.Candidates != 2 || live.Totals.Snapshots != 6 {
		t.Fatalf("run: %v, %+v", err, live.Totals)
	}
	if first := slices.Index(calls, ticket); first < 0 || slices.Contains(calls[first+1:], ticket) {
		t.Fatalf("expected a single ticket lookup, got %v", calls)
	}
	if got := live.Calendars[1].Candidates[0].ImageSourceURL; got != poster {
		t.Fatalf("second listing lost the shared poster: %q", got)
	}
	c := live.Calendars[0].Candidates[0]
	if c.ImageSourceURL != poster || c.URL != event || !strings.Contains(c.Description, "returns to Sheffield") {
		t.Fatalf("candidate: %+v", c)
	}
	replay := fakeReplayStore{run: ReplayRun{ID: 1, FinishedAt: &when, Status: importStatusSucceeded}}
	for i, snap := range st.snapshots {
		for key, id := range st.sources {
			if id == *snap.sourceID {
				name, u, _ := strings.Cut(key, "\x00")
				replay.run.Snapshots = append(replay.run.Snapshots, ReplaySnapshot{ID: int64(i + 1), SourceName: name, SourceURL: u, CapturedAt: when, Payload: snap.payload})
			}
		}
	}
	got, err := ReplayImportRun(context.Background(), replay, 1, ReplayOptions{Limit: 2})
	if err != nil || got.Totals != live.Totals || !reflect.DeepEqual(got.Calendars, live.Calendars) {
		t.Fatalf("replay: %v, %+v", err, got)
	}
	for _, tc := range []struct{ from, to string }{
		{"Leo Middea", "Different Artist"}, {"Sidney & Matilda", "Elsewhere"}, {"T18:30", "T19:30"}, {"cdn2.fatsoma.com", "example.test"},
	} {
		results[ticket] = FetchResult{URL: ticket, FinalURL: final, StatusCode: 200, CapturedAt: when, Body: []byte(strings.ReplaceAll(payload, tc.from, tc.to))}
		report, err := RunManual(context.Background(), &fakeStore{now: when}, fetcher, Options{Source: DefaultSource, Limit: 1})
		if err != nil || report.Totals.Candidates != 1 || report.Calendars[0].Candidates[0].ImageSourceURL != "" {
			t.Fatalf("bad ticket %v: %+v, %v", tc, report, err)
		}
	}

	delete(results, ticket)
	unavailable, err := RunManual(context.Background(), &fakeStore{now: when}, fetcher, Options{Source: DefaultSource, Limit: 1})
	if err != nil || unavailable.Totals.Candidates != 1 || unavailable.Totals.Errors != 0 || unavailable.Calendars[0].Candidates[0].ImageSourceURL != "" {
		t.Fatalf("unavailable ticket should leave the show intact: %v, %+v", err, unavailable.Totals)
	}

	const venuePoster = "https://example.test/venue.jpg"
	calendar := results[ics]
	calendar.Body = []byte(strings.Replace(string(calendar.Body), "SUMMARY:", "IMAGE:"+venuePoster+"\nSUMMARY:", 1))
	results[ics] = calendar
	calls = nil
	report, err := RunManual(context.Background(), &fakeStore{now: when}, fetcher, Options{Source: DefaultSource, Limit: 1})
	if err != nil || report.Totals.Candidates != 1 || report.Calendars[0].Candidates[0].ImageSourceURL != venuePoster || slices.Contains(calls, ticket) {
		t.Fatalf("expected venue artwork without ticket lookup: %v, %v", calls, err)
	}
}

func TestSidneyRejectsUntrustedTicketURLs(t *testing.T) {
	for _, link := range []string{
		"http://fatso.ma/fzwh8", "https://fatso.ma.example.test/fzwh8", "https://www.fatsoma.com/account",
		"https://example.test/e/id/show", "https://www.fatsoma.com/e/id/artist%2fextra",
		"https://www.skiddle.com/whats-on/Sheffield/Alder/Morroc/123/",
	} {
		if validateSidneyTicketURL(link) == nil {
			t.Errorf("allowed %s", link)
		}
	}
}

func TestSidneyTicketCannotSupplyTwoDifferentPerformances(t *testing.T) {
	first := eventDetailDescription{Summary: "Show", StartAt: "2027-01-08T20:00:00Z", SidneyTicketURL: "https://fatso.ma/one"}
	second := first
	second.StartAt = "2027-01-09T20:00:00Z"
	result := liveDetailDescriptionResult{Descriptions: []eventDetailDescription{first, second}}
	applySidneyPosters(&result, func(eventDetailDescription) string { return "https://cdn2.fatsoma.com/media/one.jpg" })
	if result.Snapshots != 1 || result.Descriptions[1].ImageSourceURL != "" {
		t.Fatalf("ticket credited twice: %+v", result)
	}
}

func TestSidneyFatsomaPosterWithAccentedSupportAct(t *testing.T) {
	const link = "https://www.fatsoma.com/e/o9qf3920/morroc-suva-d%c3%bcval"
	detail := eventDetailDescription{Summary: "S&M Presents: Morroc", StartAt: "2027-01-14T19:45:00Z"}
	body := []byte(`<script type="application/ld+json">{
		"@type":"MusicEvent","name":"Morroc + Suva + Düval","url":"/e/o9qf3920/morroc-suva-d%C3%BCval",
		"startDate":"2027-01-14T19:45:00Z","location":{"name":"Sidney & Matilda"},
		"image":"https://cdn2.fatsoma.com/media/morroc.jpg"
	}</script>`)
	if got := sidneyTicketPoster(link, body, detail); got != "https://cdn2.fatsoma.com/media/morroc.jpg" {
		t.Fatalf("missing poster on a URL with lowercase escapes: %q", got)
	}
}

func TestSidneySkiddlePostersRequireVenueAndPostcode(t *testing.T) {
	const page = "https://www.skiddle.com/whats-on/Sheffield/Sidney-And-Matilda/Serend/43275817/"
	const poster = "https://d31fr2pwly4c4s.cloudfront.net/5/2/a/serend.jpg"
	detail := eventDetailDescription{Summary: "Serend Events // 001", StartAt: "2027-01-08T23:00:00Z"}
	const body = `<script type="application/ld+json">{
		"@type":"Event","name":"Serend Events // 001","startDate":"2027-01-08T23:00:00+00:00",
		"location":{"name":"Sidney And Matilda","address":{"postalCode":"S1 4RH"}},"image":"` + poster + `"
	}</script>`
	for _, tc := range []struct{ from, to, want string }{
		{"Sidney", "Sidney", poster}, {"Sidney", "Sydney", poster},
		{"S1 4RH", "S1 1AA", ""}, {"Sidney And Matilda", "Other Club", ""},
		{poster, "https://example.test/unrelated.jpg", ""},
	} {
		raw := strings.Replace(body, tc.from, tc.to, 1)
		link := strings.Replace(page, tc.from, tc.to, 1)
		if got := sidneyTicketPoster(link, []byte(raw), detail); got != tc.want {
			t.Errorf("%q: got poster %q, want %q", tc.to, got, tc.want)
		}
	}
}
