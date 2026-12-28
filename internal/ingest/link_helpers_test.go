package ingest

import (
	"net/url"
	"reflect"
	"strings"
	"testing"
)

func TestExtractSameHostLinks(t *testing.T) {
	body := []byte(`
		<a href="/events/one?ref=home#tickets">One</a>
		<a href="/events/one?ref=two&amp;amp;id=3">Variant</a>
		<a href="https://example.test/events/two">Two</a>
		<a href="https://other.test/events/skip">Other</a>
		<a href="/news/skip">News</a>
		<a href="/events/one?ref=home#details">Duplicate</a>
	`)

	got, err := ExtractSameHostLinks("https://www.example.test/listings/", body, 10, func(u *url.URL) bool {
		return strings.HasPrefix(u.EscapedPath(), "/events/")
	})
	if err != nil {
		t.Fatalf("extract links: %v", err)
	}

	want := []string{
		"https://www.example.test/events/one?ref=home",
		"https://www.example.test/events/one?ref=two&amp;id=3",
		"https://example.test/events/two",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("links = %#v, want %#v", got, want)
	}
}

func TestExtractSameHostLinksHonorsLimit(t *testing.T) {
	body := []byte(`<a href="/events/one">One</a><a href="/events/two">Two</a>`)

	got, err := ExtractSameHostLinks("https://example.test/", body, 1, nil)
	if err != nil {
		t.Fatalf("extract links: %v", err)
	}
	if got, want := got, []string{"https://example.test/events/one"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("links = %#v, want %#v", got, want)
	}
}

func TestDetailLinksWithoutQueryCountUniqueLinks(t *testing.T) {
	for _, tc := range []struct {
		name, base string
		extract    func(string, []byte, int) ([]string, error)
	}{
		{"Network", "https://example.test/event/", network_sheffield_detail_links},
		{"University", "https://example.test/our-events/", university_performance_venues_detail_links},
		{"Hagglers", "https://example.test/", hagglers_corner_detail_links},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(`<a href="a">A</a><a href="a?utm=x">A again</a><a href="b?">B</a><a href="c">C</a>`)
			got, err := tc.extract(tc.base, body, 2)
			if err != nil {
				t.Fatal(err)
			}
			if want := []string{tc.base + "a", tc.base + "b"}; !reflect.DeepEqual(got, want) {
				t.Errorf("links = %q, want %q", got, want)
			}
			if got, err := tc.extract("https://%", body, 0); err != nil || len(got) != 0 {
				t.Errorf("zero limit returned %q, %v", got, err)
			}
		})
	}
}

func TestExtractSameHostLinksWithoutQueryFiltersBeforeStripping(t *testing.T) {
	body := []byte(`<a href="/a?skip">Skip</a><a href="/b?keep">Keep</a>`)
	got, err := extractSameHostLinksWithoutQuery("https://example.test/", body, 1, func(u *url.URL) bool {
		return u.RawQuery == "keep"
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"https://example.test/b"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("links = %q, want %q", got, want)
	}
}

func TestExtractSameHostLinksKeepsQueryVariants(t *testing.T) {
	body := []byte(`<a href="/a">A</a><a href="/a?utm=x">A again</a><a href="/b">B</a>`)
	got, err := ExtractSameHostLinks("https://example.test/", body, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"https://example.test/a", "https://example.test/a?utm=x"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("links = %q, want %q", got, want)
	}
}

func TestExtractHiddenCalendarLinks(t *testing.T) {
	body := []byte(`
		<link rel="alternate" href="https://calendar.google.com/calendar/ical/venue%40example.com/public/basic.ics">
		<link rel="alternate" href="https://calendar.google.com/calendar/ical/venue%40example.com/private/basic.ics">
		<script>
			window.calendar = "https%3A%2F%2Fcalendar.google.com%2Fcalendar%2Fical%2Fother%2540example.com%2Fpublic%2Fbasic.ics";
		</script>
		<a href="https://calendar.google.com/calendar/u/0/r/settings">edit</a>
		<a href="https://example.test/not-calendar">not calendar</a>
		<a href="https://calendar.google.com/calendar/ical/venue%40example.com/public/basic.ics">duplicate</a>
	`)

	got, err := ExtractHiddenCalendarLinks("https://venue.example.test/", body, 10)
	if err != nil {
		t.Fatalf("extract links: %v", err)
	}

	want := []string{
		"https://calendar.google.com/calendar/ical/venue%40example.com/public/basic.ics",
		"https://calendar.google.com/calendar/ical/other%40example.com/public/basic.ics",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("links = %#v, want %#v", got, want)
	}
}

func TestExtractHiddenCalendarLinksPrefersPublicGoogleICSBeforeLimit(t *testing.T) {
	body := []byte(`
		<a href="https://venue.example.test/export.ics">Other calendar</a>
		<div>https%3A%2F%2Fcalendar.google.com%2Fcalendar%2Fical%2Fvenue%2540example.com%2Fpublic%2Fbasic.ics</div>
	`)

	got, err := ExtractHiddenCalendarLinks("https://venue.example.test/", body, 1)
	if err != nil {
		t.Fatalf("extract links: %v", err)
	}

	want := []string{"https://calendar.google.com/calendar/ical/venue%40example.com/public/basic.ics"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("links = %#v, want %#v", got, want)
	}
}

func TestParseLabeledFields(t *testing.T) {
	got := ParseLabeledFields([]byte(`
		<p><strong>Dates:</strong> Fri 3 July 2026</p>
		<p><strong>Venue</strong></p>
		<p>Firth Hall</p>
		<p><strong>Times:</strong> 7.30pm</p>
		<p><strong>Cost:</strong> Free</p>
	`), "Dates", "Venue", "Times", "Cost")

	want := map[string]string{
		"Dates": "Fri 3 July 2026",
		"Venue": "Firth Hall",
		"Times": "7.30pm",
		"Cost":  "Free",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("fields = %#v, want %#v", got, want)
	}
}

func TestExtractSameHostLinksPreservesQuery(t *testing.T) {
	body := []byte(`<a href="/x?e=1&amp;region=uk">Tickets</a>`)
	got, err := ExtractSameHostLinks("https://venue.test/", body, 1, nil)
	if err != nil {
		t.Fatalf("extract links: %v", err)
	}
	if want := []string{"https://venue.test/x?e=1&region=uk"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("links = %#v, want %#v", got, want)
	}
}
