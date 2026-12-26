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
	st := &fakeStore{now: when}
	fetcher := sidneyPosterFetcher{fakeFetcher{results: results}}
	live, err := RunManual(context.Background(), st, fetcher, Options{Source: DefaultSource, Limit: 1})
	if err != nil || live.Totals.Candidates != 1 {
		t.Fatalf("run: %v, %+v", err, live.Totals)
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
	got, err := ReplayImportRun(context.Background(), replay, 1, ReplayOptions{Limit: 1})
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
	var calls []string
	fetcher.calls = &calls
	report, err := RunManual(context.Background(), &fakeStore{now: when}, fetcher, Options{Source: DefaultSource, Limit: 1})
	if err != nil || report.Totals.Candidates != 1 || report.Calendars[0].Candidates[0].ImageSourceURL != venuePoster || slices.Contains(calls, ticket) {
		t.Fatalf("expected venue artwork without ticket lookup: %v, %v", calls, err)
	}
}

func TestSidneyRejectsUntrustedTicketURLs(t *testing.T) {
	for _, link := range []string{"http://fatso.ma/fzwh8", "https://fatso.ma.example.test/fzwh8", "https://www.fatsoma.com/account", "https://example.test/e/id/show"} {
		if validateSidneyTicketURL(link) == nil {
			t.Errorf("allowed %s", link)
		}
	}
}
