package ingest

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestDeliciousClamPartialTicketAvailability(t *testing.T) {
	const index = "https://www.deliciousclam.co.uk/events"
	const ticket = "https://www.skiddle.com/e/43365777"
	const final = "https://www.skiddle.com/whats-on/Sheffield/Delicious-Clam/Nurse/43365777/"
	const other = "https://www.fatsoma.com/e/3your1m8/femur"
	when := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name         string
		response     FetchResult
		limit        int
		wantWarnings int
		wantFailure  bool
	}{
		{"available gig and unavailable ticket", FetchResult{StatusCode: 202, FinalURL: final}, 2, 1, false},
		{"no available ticket", FetchResult{StatusCode: 202}, 1, 1, true},
		{"empty success", FetchResult{StatusCode: 200}, 2, 0, true},
		{"redirected off site", FetchResult{StatusCode: 202, FinalURL: "https://other.example/events/"}, 2, 0, true},
		{"malformed body", FetchResult{StatusCode: 202, Body: []byte("unknown format")}, 2, 0, true},
		{"truncation", FetchResult{StatusCode: 202, Truncated: true}, 2, 0, true},
		{"upstream failure", FetchResult{StatusCode: 503}, 2, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.response.URL = ticket
			tc.response.CapturedAt = when
			store := &fakeStore{now: when}
			fetcher := fakeFetcher{results: map[string]FetchResult{
				index:  {URL: index, StatusCode: 200, Body: readFixture(t, "delicious_clam_events_paragraphs.html"), CapturedAt: when},
				ticket: tc.response,
				other:  {URL: other, StatusCode: 200, Body: readFixture(t, "delicious_clam_detail_fatsoma.html"), CapturedAt: when},
			}}
			live, err := RunManual(context.Background(), store, fetcher, Options{Source: DeliciousClamSource, Limit: tc.limit})
			if (err != nil) != tc.wantFailure || (err != nil && !errors.Is(err, ErrRunFailed)) || live.Totals.Candidates != tc.limit-1 || len(live.Calendars) != tc.limit {
				t.Fatalf("totals %+v, err %v", live.Totals, err)
			}
			if got := len(live.Calendars[0].Warnings); got != tc.wantWarnings || live.Totals.UnavailablePages != tc.wantWarnings {
				t.Fatalf("warnings = %v, want %d", live.Calendars[0].Warnings, tc.wantWarnings)
			}
			if tc.wantWarnings > 0 && (!strings.Contains(store.finishedNotes, "Skiddle") || !strings.Contains(store.finishedNotes, "202")) {
				t.Fatalf("missing ticket coverage warning in %q", store.finishedNotes)
			}
			if tc.wantFailure {
				return
			}
			if live.Totals.Errors != 0 || live.Totals.Skips != 0 || live.Status != importStatusSucceeded || len(store.snapshots) != 3 {
				t.Fatalf("live totals %+v, notes %q", live.Totals, store.finishedNotes)
			}
			run := ReplayRun{ID: 1, Status: live.Status, FinishedAt: &when}
			for i, u := range []string{index, ticket, other} {
				name := "Delicious Clam delegated event detail page"
				if i == 0 {
					name = "Delicious Clam listings"
				}
				run.Snapshots = append(run.Snapshots, ReplaySnapshot{ID: int64(i + 1), SourceName: name, SourceURL: u, CapturedAt: when, Payload: store.snapshots[i].payload})
			}
			replay, err := ReplayImportRun(context.Background(), fakeReplayStore{run: run}, 1, ReplayOptions{Limit: tc.limit})
			if err != nil || !reflect.DeepEqual(live.Calendars, replay.Calendars) || replay.Totals != live.Totals {
				t.Fatalf("replay totals %+v, error %v", replay.Totals, err)
			}
		})
	}
}

func TestAlderSkiddleOutageNeedsOtherRecognisedListings(t *testing.T) {
	const index = "https://linktr.ee/alderbar"
	const skiddle = "https://www.skiddle.com/whats-on/Sheffield/Alder/Gig/123/"
	const eventbrite = "https://www.eventbrite.com/e/painting-tickets-123"
	when := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	workshop := alderEventbriteNode(eventbrite, "Making keychains", "Make a keychain.", "Alder", "Unit 111, Percy Street, S3 8BT", "2027-02-09T18:30:00Z", "")
	workshop["@type"] = "EducationEvent"
	fetcher := fakeFetcher{results: map[string]FetchResult{
		index:      {URL: index, StatusCode: 200, Body: alderLinktreeFixture(skiddle, eventbrite), CapturedAt: when},
		skiddle:    {URL: skiddle, StatusCode: 202, CapturedAt: when},
		eventbrite: {URL: eventbrite, StatusCode: 200, Body: alderEventbriteFixture(t, workshop), CapturedAt: when},
	}}
	for _, limit := range []int{1, 2} {
		store := &fakeStore{now: when}
		report, err := RunManual(context.Background(), store, fetcher, Options{Source: AlderSource, Limit: limit})
		if (err == nil) != (limit == 2) || report.Totals.UnavailablePages != 1 || report.Totals.Skips != limit-1 || report.Totals.Candidates != 0 {
			t.Fatalf("limit %d: totals %+v, err %v", limit, report.Totals, err)
		}
	}
}
