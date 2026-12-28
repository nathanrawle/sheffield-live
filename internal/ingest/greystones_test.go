package ingest

import (
	"bytes"
	"reflect"
	"testing"
)

func TestExtractTheGreystonesMonthLinks(t *testing.T) {
	body := readFixture(t, "greystones_events.html")

	got, err := ExtractTheGreystonesMonthLinks("https://www.mygreystones.co.uk/events/", body, 10)
	if err != nil {
		t.Fatalf("extract links: %v", err)
	}

	want := []string{
		"https://www.mygreystones.co.uk/april/",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("links = %#v, want %#v", got, want)
	}
}

func TestParseTheGreystonesMonthPage(t *testing.T) {
	result := ParseTheGreystonesMonthPage("https://www.mygreystones.co.uk/april/", readFixture(t, "greystones_april.html"))

	if got, want := len(result.Errors), 0; got != want {
		t.Fatalf("errors = %#v, want none", result.Errors)
	}
	if got, want := len(result.Candidates), 2; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}

	first := result.Candidates[0]
	if got, want := first.Summary, "THE FURROW COLLECTIVE TRIO"; got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
	if got, want := first.Location, "The Greystones"; got != want {
		t.Fatalf("location = %q, want %q", got, want)
	}
	if got, want := first.StartAt, "2026-04-29T19:00:00Z"; got != want {
		t.Fatalf("start = %q, want %q", got, want)
	}
	if got, want := first.URL, "https://tickets.example.test/furrow"; got != want {
		t.Fatalf("url = %q, want %q", got, want)
	}
	if got, want := first.ImageSourceURL, "https://www.mygreystones.co.uk/april/furrow.jpg"; got != want {
		t.Fatalf("image source url = %q, want %q", got, want)
	}
	if got, want := first.Status, "Listed"; got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
	if first.EndAt != "" {
		t.Fatalf("end = %q, want blank", first.EndAt)
	}
	if got, want := first.Description, "First description paragraph.\n\nSecond description paragraph."; got != want {
		t.Fatalf("description = %q, want %q", got, want)
	}

	second := result.Candidates[1]
	if got, want := second.Summary, "JOHN SMITH"; got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
	if got, want := second.StartAt, "2026-04-30T19:00:00Z"; got != want {
		t.Fatalf("start = %q, want %q", got, want)
	}
	if got, want := second.ImageSourceURL, "https://www.mygreystones.co.uk/april/john.jpg"; got != want {
		t.Fatalf("image source url = %q, want %q", got, want)
	}
}

func TestParseTheGreystonesMonthPageSkipsNonEventHeading(t *testing.T) {
	result := ParseTheGreystonesMonthPage("https://www.mygreystones.co.uk/april/", []byte(`
		<html><body>
		<h1>APRIL 2026</h1>
		<h1>JOHN SMITH</h1>
		<h4><span>Thursday 30th April / 8pm / £22</span></h4>
		<p>Show description.</p>
		</body></html>
	`))

	if got, want := len(result.Candidates), 1; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
	if got, want := result.Skips[0].Reason, "missing event metadata"; got != want {
		t.Fatalf("skip reason = %q, want %q", got, want)
	}
}

func TestParseTheGreystonesMonthPageParsesAugustDate(t *testing.T) {
	result := ParseTheGreystonesMonthPage("https://www.mygreystones.co.uk/august/", []byte(`
		<html><body>
		<h1>AUGUST 2026</h1>
		<h1>AUGUST ARTIST</h1>
		<h4><span>Saturday 1st August / 8pm / £18</span></h4>
		<p>Show description.</p>
		</body></html>
	`))

	if got, want := len(result.Errors), 0; got != want {
		t.Fatalf("errors = %#v, want none", result.Errors)
	}
	if got, want := len(result.Candidates), 1; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := result.Candidates[0].StartAt, "2026-08-01T19:00:00Z"; got != want {
		t.Fatalf("start = %q, want %q", got, want)
	}
}

func TestParseTheGreystonesMonthPageParsesDottedTimes(t *testing.T) {
	result := ParseTheGreystonesMonthPage("https://www.mygreystones.co.uk/august/", []byte(`
		<html><body>
		<h1>AUGUST 2026</h1>
		<h1>SONGS FROM THE BACK OF A RUSTY UTE</h1>
		<h4><span>Thursday 20th August / 7.45pm / £18</span></h4>
		<p>Show description.</p>
		<h1>OPEN MIC NIGHT</h1>
		<h4><span>Monday 24th August / 7.30pm / Free</span></h4>
		<p>Show description.</p>
		</body></html>
	`))

	if got, want := len(result.Errors), 0; got != want {
		t.Fatalf("errors = %#v, want none", result.Errors)
	}
	if got, want := len(result.Candidates), 2; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := result.Candidates[0].StartAt, "2026-08-20T18:45:00Z"; got != want {
		t.Fatalf("first start = %q, want %q", got, want)
	}
	if got, want := result.Candidates[1].StartAt, "2026-08-24T18:30:00Z"; got != want {
		t.Fatalf("second start = %q, want %q", got, want)
	}
}

func TestParseTheGreystonesMonthPageParsesH3Metadata(t *testing.T) {
	result := ParseTheGreystonesMonthPage("https://www.mygreystones.co.uk/october/", []byte(`
		<html><body>
		<h1>OCTOBER 2026</h1>
		<h1>CALLAGHAN</h1>
		<h3><span>Monday 26th October / 8pm / £20</span></h3>
		<p>Show description.</p>
		<h4>Footer heading outside the event shape</h4>
		</body></html>
	`))

	if got, want := len(result.Errors), 0; got != want {
		t.Fatalf("errors = %#v, want none", result.Errors)
	}
	if got, want := len(result.Candidates), 1; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := result.Candidates[0].StartAt, "2026-10-26T20:00:00Z"; got != want {
		t.Fatalf("start = %q, want %q", got, want)
	}
}

func TestParseTheGreystonesMonthPageSkipsSubtitleHeadingBeforeMetadata(t *testing.T) {
	result := ParseTheGreystonesMonthPage("https://www.mygreystones.co.uk/may/", []byte(`
		<html><body>
		<h1>MAY 2026</h1>
		<h1>KING PLEASURE &amp; THE BISCUIT BOYS</h1>
		<h3><strong><em>Special 40th Anniversary Tour</em></strong></h3>
		<h4><span>Friday 15th May / 8pm / £22</span></h4>
		<p>Show description.</p>
		</body></html>
	`))

	if got, want := len(result.Errors), 0; got != want {
		t.Fatalf("errors = %#v, want none", result.Errors)
	}
	if got, want := len(result.Candidates), 1; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := result.Candidates[0].StartAt, "2026-05-15T19:00:00Z"; got != want {
		t.Fatalf("start = %q, want %q", got, want)
	}
}

func TestGreystonesDeduplicatesMonthAliasesBeforeApplyingLimit(t *testing.T) {
	got, err := ExtractTheGreystonesMonthLinks("https://www.mygreystones.co.uk/events/", []byte(`
		<a href="/december/">December</a>
		<a href="/december?utm_source=footer">More</a>
		<a href="/january/">January</a>`), 2)
	want := []string{"https://www.mygreystones.co.uk/december/", "https://www.mygreystones.co.uk/january/"}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("links = %v, err = %v", got, err)
	}
}

func TestGreystonesKeepsTicketHeadingWithArtistAndSkipsAmbiguousTimes(t *testing.T) {
	page := []byte(`
		<title>December 2026</title>
		<h1>KID’S CHRISTMAS EVE PARTIES</h1>
		<h3>Thursday 24th December / 12 &amp; 3pm / £7</h3>
		<p>Party One and Party Two</p>
		<img src="/artist.jpg">
		<h1>Artist</h1>
		<h1><a href="https://wegottickets.com/f/32456"><img src="/tickets.png" alt=""></a></h1>
		<h4>Tuesday 29th December / 8.30pm / £12</h4><p>Doors at 8</p>
		<h1>Second act</h1><h4>Wednesday 30th December / 7pm / £12</h4>`)
	got := ParseTheGreystonesMonthPage("https://www.mygreystones.co.uk/december/", page)
	if len(got.Errors) != 0 || len(got.Candidates) != 2 || len(got.Skips) != 1 ||
		got.Skips[0].Reason != "multiple explicit start times" {
		t.Fatalf("parse = %+v", got)
	}
	c := got.Candidates[0]
	if c.Summary != "Artist" || c.StartAt != "2026-12-29T20:30:00Z" ||
		c.URL != "https://wegottickets.com/f/32456" || c.Description != "Doors at 8" ||
		c.ImageSourceURL != "https://www.mygreystones.co.uk/artist.jpg" {
		t.Fatalf("candidate = %+v", c)
	}
	if got.Candidates[1].ImageSourceURL != "" {
		t.Fatalf("ticket button used as poster: %s", got.Candidates[1].ImageSourceURL)
	}
}

func TestGreystonesLastListingExcludesVenueFooter(t *testing.T) {
	page := []byte(`<title>December 2026</title>
		<article><h1>Acoustic Angels</h1>
		<h3>Tuesday 29th December / 8.30pm / £17.50</h3>
		<p>Festive party</p><p>Limited seating.</p></article>
		<footer id="main-footer"><p>Opening times:</p><p>Bus Routes: 6 and 82</p>
		<p>Dogs and children are welcome.</p></footer>`)
	got := ParseTheGreystonesMonthPage("https://www.mygreystones.co.uk/december/", page)
	if len(got.Candidates) != 1 || got.Candidates[0].Description != "Festive party\n\nLimited seating." {
		t.Fatalf("parse = %+v", got)
	}
}

func TestGreystonesBadTimeIsStillAnError(t *testing.T) {
	got := ParseTheGreystonesMonthPage("https://www.mygreystones.co.uk/december/", []byte(`
		<title>December 2026</title><h1>Artist</h1><h4>Tuesday 29th December / TBC &amp; late / £12</h4>`))
	if len(got.Errors) != 1 || len(got.Candidates) != 0 {
		t.Fatalf("parse = %+v", got)
	}
}

func TestGreystonesTicketURLBelongsToItsOwnListing(t *testing.T) {
	got := ParseTheGreystonesMonthPage("https://www.mygreystones.co.uk/may/", []byte(`
		<title>May 2027</title>
		<h1>Kat Eaton<a href="https://youtu.be/video"><img src="video.jpeg"></a></h1>
		<h1><a href="https://www.musicglue.com/kat-eaton/events/show"><img src="tickets.png"></a></h1>
		<h4>Thursday 20th May / 8pm / £20</h4>
		<h1>Open mic night</h1>
		<h4>Monday 24th May / 7:30pm / Free</h4>
		<p><a href="mailto:example@example.org">Contact</a></p>
		<a href="https://wegottickets.com/f/12345"><img src="next.jpg"></a>
		<h1>Next gig</h1><h4>Friday 28th May / 8pm / £15</h4>`))
	if len(got.Candidates) != 3 || got.Candidates[0].URL != "https://www.musicglue.com/kat-eaton/events/show" ||
		got.Candidates[1].URL != "" || !got.Candidates[1].SourceURLSourceIdentityDisabled {
		t.Fatalf("misattributed ticket link: %+v", got)
	}
}

func TestParseTheGreystonesMonthPagePreservesEntities(t *testing.T) {
	body := readFixture(t, "greystones_april.html")
	body = bytes.Replace(body, []byte("THE FURROW COLLECTIVE TRIO"), []byte("LOVE &lt;3 <em>BAND</em>"), 1)
	result := ParseTheGreystonesMonthPage("https://www.mygreystones.co.uk/april/", body)
	if len(result.Candidates) != 2 {
		t.Fatalf("candidates = %d, errors = %v", len(result.Candidates), result.Errors)
	}
	if got, want := result.Candidates[0].Summary, "LOVE <3 BAND"; got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
}
