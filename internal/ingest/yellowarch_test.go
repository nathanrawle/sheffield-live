package ingest

import (
	"net/url"
	"testing"
	"time"
)

func TestParseYellowArchDateTimeTreatsBareTimesAsUTC(t *testing.T) {
	got, err := parseYellowArchDateTime("2026-05-10T18:30")
	if err != nil {
		t.Fatalf("parseYellowArchDateTime: %v", err)
	}
	if got := got.UTC().Format(time.RFC3339); got != "2026-05-10T18:30:00Z" {
		t.Fatalf("parsed time = %q, want %q", got, "2026-05-10T18:30:00Z")
	}
}

func TestParseYellowArchDateTimeRespectsExplicitOffset(t *testing.T) {
	got, err := parseYellowArchDateTime("2026-05-10T18:30:00+01:00")
	if err != nil {
		t.Fatalf("parseYellowArchDateTime: %v", err)
	}
	if got := got.UTC().Format(time.RFC3339); got != "2026-05-10T17:30:00Z" {
		t.Fatalf("parsed time = %q, want %q", got, "2026-05-10T17:30:00Z")
	}
}

func TestParseYellowArchPage(t *testing.T) {
	result := ParseYellowArchPage(readFixture(t, "yellow_arch.html"))

	if len(result.Errors) != 0 {
		t.Fatalf("errors = %#v, want none", result.Errors)
	}
	if got, want := len(result.Candidates), 2; got != want {
		t.Fatalf("candidates = %d, want %d: %#v", got, want, result.Candidates)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}

	first := result.Candidates[0]
	if got, want := first.Summary, "Late Junction"; got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
	if got, want := first.URL, "/event/late-junction/"; got != want {
		t.Fatalf("raw url = %q, want %q", got, want)
	}
	if got, want := first.Location, "Yellow Arch Studios"; got != want {
		t.Fatalf("location = %q, want %q", got, want)
	}
	if got, want := first.StartAt, "2026-05-10T18:30:00Z"; got != want {
		t.Fatalf("start = %q, want %q", got, want)
	}
	if got, want := first.EndAt, "2026-05-10T22:00:00Z"; got != want {
		t.Fatalf("end = %q, want %q", got, want)
	}

	if got, want := result.Skips[0].Reason, "missing event start time"; got != want {
		t.Fatalf("skip reason = %q, want %q", got, want)
	}
}

func TestParseYellowArchSourcePageResolvesRelativeURLsAndAppliesLimit(t *testing.T) {
	result := ParseYellowArchSourcePage("https://www.yellowarch.com/events/", readFixture(t, "yellow_arch.html"), 1)

	if got, want := len(result.Candidates), 1; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := result.Candidates[0].URL, "https://www.yellowarch.com/event/late-junction/"; got != want {
		t.Fatalf("url = %q, want %q", got, want)
	}
	if got, want := result.Candidates[0].UID, ""; got != want {
		t.Fatalf("uid = %q, want %q", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
}

func TestParseYellowArchPageFailsWithoutEventData(t *testing.T) {
	result := ParseYellowArchPage([]byte(`<html><head><script type="application/ld+json">{"@graph":[{"@type":"WebPage"}]}</script></head></html>`))

	if got, want := len(result.Candidates), 0; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Errors), 1; got != want {
		t.Fatalf("errors = %#v, want %d", result.Errors, want)
	}
}

func TestParseYellowArchPageSkipsEventsMissingTimes(t *testing.T) {
	result := ParseYellowArchPage([]byte(`
		<script type="application/ld+json">
			[{"@type":"Event","name":"Untimed","startDate":"2026-05-01T19:00","location":{"name":"Yellow Arch Studios"}}]
		</script>
	`))

	if got, want := len(result.Candidates), 0; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %#v, want %d", result.Skips, want)
	}
	if got, want := result.Skips[0].Reason, "missing event end time"; got != want {
		t.Fatalf("skip reason = %q, want %q", got, want)
	}
}

func TestParseYellowArchPageNormalizesHTMLDescriptionBreaks(t *testing.T) {
	result := ParseYellowArchPage([]byte(`
		<script type="application/ld+json">
			[{
				"@type":"Event",
				"name":"HTML Description",
				"description":"Aggressive Management Presents<br>COPPER LUNGS<br><br><strong>The Electric Lives Tour</strong><p>Support from <em>Cargos</em></p>",
				"startDate":"2026-05-01T19:00",
				"endDate":"2026-05-01T22:00",
				"location":{"name":"Yellow Arch Studios"}
			}]
		</script>
	`))

	if got, want := len(result.Candidates), 1; got != want {
		t.Fatalf("candidates = %d, want %d: %#v", got, want, result.Candidates)
	}
	want := "Aggressive Management Presents\nCOPPER LUNGS\n\n**The Electric Lives Tour**\n\nSupport from _Cargos_"
	if got := result.Candidates[0].Description; got != want {
		t.Fatalf("description = %q, want %q", got, want)
	}
}

func TestParseYellowArchDetailPageExtractsVisibleEventContent(t *testing.T) {
	detail := ParseYellowArchDetailPage("https://www.yellowarch.com/event/jazz-hot-six-14/", []byte(`
		<html>
		  <head>
		    <link rel="canonical" href="/event/jazz-hot-six-14/">
		  </head>
		  <body>
		    <h1>Jazz Hot Six</h1>
		    <div class="event-single__content">
		      <p>Every first Tuesday of the month</p>
		      <p>Martin Winning - Clarinet<br />Emily Chaplais - Violin<br />Shez Sheridan - Guitar, Lap Steel, Vocals</p>
		      <div class="event-single__venue-address-wrapper">
		        <h3>Venue</h3>
		        <span>Yellow Arch Studios</span>
		      </div>
		    </div>
		  </body>
		</html>
	`))

	if got, want := detail.URL, "https://www.yellowarch.com/event/jazz-hot-six-14/"; got != want {
		t.Fatalf("url = %q, want %q", got, want)
	}
	if got, want := detail.URLAliases, []string{"https://www.yellowarch.com/event/jazz-hot-six-14/"}; len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("url aliases = %#v, want %#v", got, want)
	}
	if got, want := detail.Summary, "Jazz Hot Six"; got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
	want := "Every first Tuesday of the month\n\nMartin Winning - Clarinet\nEmily Chaplais - Violin\nShez Sheridan - Guitar, Lap Steel, Vocals"
	if got := detail.Description; got != want {
		t.Fatalf("description = %q, want %q", got, want)
	}
}

func TestParseYellowArchDetailPageFailsClosedOnMissingOrAmbiguousBoundary(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{
			name: "missing content",
			body: `<div class="event-single__venue-address-wrapper">Venue</div>`,
		},
		{
			name: "missing venue boundary",
			body: `<div class="event-single__content"><p>Description</p></div>`,
		},
		{
			name: "ambiguous content",
			body: `
				<div class="event-single__content"><p>One</p><div class="event-single__venue-address-wrapper">Venue</div></div>
				<div class="event-single__content"><p>Two</p><div class="event-single__venue-address-wrapper">Venue</div></div>
			`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			detail := ParseYellowArchDetailPage("https://www.yellowarch.com/event/test/", []byte(tc.body))
			if detail.Description != "" {
				t.Fatalf("description = %q, want empty", detail.Description)
			}
		})
	}
}

func TestYellowArchAndNetworkSheffieldKeepEventsWithEncodedQuotes(t *testing.T) {
	raw := []byte(`<script type="application/ld+json">[
		{"@type":"Event","name":"Fish &quot;Chips&quot;","location":"Network",
		 "startDate":"2026-05-10T18:30","endDate":"2026-05-10T20:00"},
		{"@type":"Event","name":"Second act","location":"Network",
		 "startDate":"2026-05-10T20:30","endDate":"2026-05-10T22:00"}
	]</script>`)
	for name, result := range map[string]ParseResult{
		"Yellow Arch":       ParseYellowArchPage(raw),
		"Network Sheffield": ParseNetworkSheffieldDetailPage("https://www.networksheffield.co.uk/event/show/", raw),
	} {
		if len(result.Errors) != 0 || len(result.Candidates) != 2 {
			t.Errorf("%s: got %d candidates, errors %v, skips %v", name, len(result.Candidates), result.Errors, result.Skips)
			continue
		}
		if result.Candidates[0].Summary != `Fish "Chips"` || result.Candidates[1].Summary != "Second act" {
			t.Errorf("%s: unexpected titles %q and %q", name, result.Candidates[0].Summary, result.Candidates[1].Summary)
		}
	}
}

func TestParseYellowArchJSONLDScriptEscapedMarkup(t *testing.T) {
	raw := []byte(`{&quot;@type&quot;:&quot;Event&quot;,&quot;name&quot;:&quot;Show&quot;}`)
	nodes, found, err := parseYellowArchJSONLDScript(raw)
	if err != nil || !found || len(nodes) != 1 || nodes[0]["name"] != "Show" {
		t.Fatalf("escaped script: nodes %v, found %v, error %v", nodes, found, err)
	}
}

func TestYellowArchAndTicketJSONLDEventSelection(t *testing.T) {
	const payload = `[{"@type":"Event","name":"parent","url":"/show","@graph":[
		{"@type":"MusicEvent","name":"music","url":"/show"},
		{"@type":["Thing"," event "],"name":"child","url":"/show"}
	]}]`
	events, ok, err := parseYellowArchJSONLDScript([]byte(payload))
	if err != nil || !ok || len(events) != 2 || events[0]["name"] != "child" || events[1]["name"] != "parent" {
		t.Fatalf("Yellow Arch events = %v, %v", events, err)
	}

	page := &url.URL{Scheme: "https", Host: "example.com", Path: "/show"}
	raw := []byte(`<script type="application/ld+json">` + payload + `</script>`)
	event, err := ticketJSONLDEventForPage(page, raw)
	if err != nil || event["name"] != "music" {
		t.Fatalf("first matching ticket event = %v, %v", event, err)
	}
}
