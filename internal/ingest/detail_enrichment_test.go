package ingest

import (
	"slices"
	"testing"
)

func TestDetailLinksForSource(t *testing.T) {
	const (
		uid       = "https://leadmill.co.uk/event/uid"
		untrusted = "https://example.org/event"
		first     = "https://www.fatsoma.com/e/first/"
		second    = "https://wegottickets.com/event/2"
		third     = "https://leadmill.co.uk/event/third"
	)
	candidates := []EventCandidate{
		{UID: uid},
		{URL: untrusted, UID: third},
		{URL: " " + first + "#tickets "},
		{URL: "https://fatsoma.com/e/first#details"},
		{URL: second},
		{URL: third},
	}
	for _, tc := range []struct {
		source string
		limit  int
		want   []string
	}{
		{HallamshireHotelSource, 2, []string{first, second}},
		{HallamshireHotelSource, 0, []string{first, second, third}},
		{HallamshireHotelSource, -1, []string{first, second, third}},
		{CafeNo9Source, 0, []string{uid, untrusted, first + "#tickets", second, third}},
	} {
		got := detailLinksForSource(sourceConfig{Key: tc.source}, "", nil, candidates, tc.limit)
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s limit %d: got %q, want %q", tc.source, tc.limit, got, tc.want)
		}
	}
}
