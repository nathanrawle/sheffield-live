package ingest

import "testing"

func TestParseJazzAtTheLescarPage(t *testing.T) {
	result := ParseJazzAtTheLescarPage(readFixture(t, "jazz_at_the_lescar.html"))

	if len(result.Errors) != 0 {
		t.Fatalf("errors = %#v, want none", result.Errors)
	}
	if got, want := len(result.Candidates), 3; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}

	first := result.Candidates[0]
	if got, want := first.Summary, "KO Quartet"; got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
	if got, want := first.Location, "The Lescar"; got != want {
		t.Fatalf("location = %q, want %q", got, want)
	}
	if got, want := first.StartAt, "2026-04-15T19:30:00Z"; got != want {
		t.Fatalf("start = %q, want %q", got, want)
	}
	if got, want := first.Status, "Listed"; got != want {
		t.Fatalf("status = %q, want %q", got, want)
	}
	if first.EndAt != "" {
		t.Fatalf("end = %q, want blank", first.EndAt)
	}
	if first.UID != "" {
		t.Fatalf("uid = %q, want blank", first.UID)
	}
	if first.URL != "" {
		t.Fatalf("url = %q, want blank", first.URL)
	}

	if got, want := result.Candidates[1].StartAt, "2026-04-22T19:30:00Z"; got != want {
		t.Fatalf("second start = %q, want %q", got, want)
	}

	if got, want := result.Skips[0].Summary, "Keystones Piano festival at The Samuel Worth Chapel"; got != want {
		t.Fatalf("skip summary = %q, want %q", got, want)
	}
	if got, want := result.Skips[0].Reason, "multiple event dates"; got != want {
		t.Fatalf("skip reason = %q, want %q", got, want)
	}

	exception := result.Candidates[2]
	if got, want := exception.StartAt, "2026-05-21T18:00:00Z"; got != want {
		t.Fatalf("exception start = %q, want %q", got, want)
	}
	if got, want := exception.Description, "Please note - this gig is on a Thursday, start 7pm."; got != want {
		t.Fatalf("exception description = %q, want %q", got, want)
	}
}

func TestParseJazzAtTheLescarSourcePageAppliesLimit(t *testing.T) {
	result := ParseJazzAtTheLescarSourcePage("http://www.jazzatthelescar.com/index.html", readFixture(t, "jazz_at_the_lescar.html"), 2)

	if got, want := len(result.Candidates), 2; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
	if got, want := result.Candidates[0].ImageSourceURL, "http://www.jazzatthelescar.com/ko.jpg"; got != want {
		t.Fatalf("image source url = %q, want %q", got, want)
	}
}

func TestParseJazzAtTheLescarPagePreservesDescriptionBreaks(t *testing.T) {
	result := ParseJazzAtTheLescarPage([]byte(`
		<div class="menu">Doors 8pm, music 8:30pm (unless otherwise stated).</div>
		<div class="art">KO Quartet</div>
		<div class="ttl">15th April / The Lescar / £10</div>
		<div class="dsc">First line<br>Second line<br><br>Next paragraph.</div>
		<div class="footer">Page last updated: 22nd April 2026</div>
	`))

	if got, want := len(result.Candidates), 1; got != want {
		t.Fatalf("candidates = %d, want %d: %#v", got, want, result.Candidates)
	}
	want := "First line\nSecond line\n\nNext paragraph."
	if got := result.Candidates[0].Description; got != want {
		t.Fatalf("description = %q, want %q", got, want)
	}
}

func TestParseJazzAtTheLescarPageFailsWithoutMetadata(t *testing.T) {
	result := ParseJazzAtTheLescarPage([]byte(`<div class="art">KO Quartet</div><div class="ttl">15th April / The Lescar / £10</div><div class="dsc">Desc</div>`))

	if got, want := len(result.Candidates), 0; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Errors), 1; got != want {
		t.Fatalf("errors = %#v, want %d", result.Errors, want)
	}
}

func TestParseJazzAtTheLescarPageRejectsCommentedOutProgramme(t *testing.T) {
	result := ParseJazzAtTheLescarPage([]byte(`
		<div id="menuDoors">Doors 8pm, music 8:30pm (unless otherwise stated).</div>
		<!--
		<div class="art">KO Quartet</div>
		<div class="ttl">15th April / The Lescar / £10</div>
		<div class="dsc">Off the bill.</div>
		-->
		<div class="upd">Page last updated: 14th December 2026</div>
	`))

	if len(result.Candidates) != 0 || len(result.Skips) != 0 || len(result.Errors) != 1 {
		t.Fatalf("expected a missing listings error, got %#v", result)
	}
}

func TestParseJazzAtTheLescarPageIsolatesIncompleteListing(t *testing.T) {
	result := ParseJazzAtTheLescarSourcePage("http://www.jazzatthelescar.com/index.html", []byte(`
		<!-- Doors 6pm, music 7pm. Page last updated: 1st January 2025 -->
		<div id="menuDoors">Doors 8pm, music 8:30pm (unless otherwise stated).</div>
		<div class="art">Unfinished listing</div>
		<div class="ttl">9th December / The Lescar / £10</div>
		<img src="img/other.jpg">
		<div class="dsc">

		<div class="art">Xhosa Cole/Mark Sanders</div>
		<div class="ttl">16th December / The Lescar / <span class=alt>SOLD OUT</span></div>
		<img src="img/xhosa_mark.jpg" class="fwpic">
		<div class="dsc">Our final gig of the year is <b>sold out</b>.</div>
		<div class="upd">Page last updated: 14th December 2026</div>
	`), 10)

	if len(result.Candidates) != 1 || len(result.Errors) != 0 || len(result.Skips) != 1 ||
		result.Skips[0].Reason != "incomplete listing block" {
		t.Fatalf("expected one listing and one skipped block, got %#v", result)
	}
	got := result.Candidates[0]
	if got.Summary != "Xhosa Cole/Mark Sanders" || got.StartAt != "2026-12-16T20:30:00Z" ||
		got.Location != "The Lescar" || got.Description != "Our final gig of the year is **sold out**." ||
		got.ImageSourceURL != "http://www.jazzatthelescar.com/img/xhosa_mark.jpg" {
		t.Fatalf("unexpected listing %#v", got)
	}
}

func TestParseJazzAtTheLescarPageSkipsMultipleDates(t *testing.T) {
	result := ParseJazzAtTheLescarPage([]byte(`
		<div class="menu">Doors 8pm, music 8:30pm (unless otherwise stated).</div>
		<div class="art">Keystones Piano festival at The Samuel Worth Chapel</div>
		<div class="ttl">Saturday 9th, Sunday 10th May / The Samuel Worth Chapel</div>
		<div class="dsc">A special offsite piano festival weekend.</div>
		<div class="footer">Page last updated: 22nd April 2026</div>
	`))

	if got, want := len(result.Candidates), 0; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
	if got, want := result.Skips[0].Reason, "multiple event dates"; got != want {
		t.Fatalf("skip reason = %q, want %q", got, want)
	}
}

func TestParseJazzAtTheLescarPageUsesSingleListingTimeOverride(t *testing.T) {
	result := ParseJazzAtTheLescarPage([]byte(`
		<div class="menu">Doors 8pm, music 8:30pm (unless otherwise stated).</div>
		<div class="art">Emma Coates</div>
		<div class="ttl">THURSDAY 21st May / The Lescar / &pound;10 (&pound;7 NUS)</div>
		<div class="dsc">Please note - this gig is on a Thursday, start 7pm.</div>
		<div class="footer">Page last updated: 22nd April 2026</div>
	`))

	if got, want := len(result.Candidates), 1; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 0; got != want {
		t.Fatalf("skips = %d, want %d", got, want)
	}
	if got, want := result.Candidates[0].StartAt, "2026-05-21T18:00:00Z"; got != want {
		t.Fatalf("start = %q, want %q", got, want)
	}
}

func TestParseJazzAtTheLescarSourcePageFooterYear(t *testing.T) {
	for _, tt := range []struct {
		name, updated, date, music, wantStart string
	}{
		{"next leap day", "14 December 2027", "29th February", "8:30pm", "2028-02-29T20:30:00Z"},
		{"leap footer year", "14 December 2028", "29th February", "8pm", "2028-02-29T20:00:00Z"},
		{"earlier ordinary date", "14 December 2027", "28th February", "8pm", "2027-02-28T20:00:00Z"},
		{"January update", "31 January 2027", "29th February", "8pm", ""},
		{"February update", "28 February 2027", "29th February", "8pm", ""},
		{"next year not leap", "14 December 2026", "29th February", "8pm", ""},
		{"explicit year", "14 December 2027", "29th February 2028", "8pm", ""},
		{"invalid day", "14 December 2027", "30th February", "8pm", ""},
		{"invalid time", "14 December 2027", "29th February", "13pm", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			raw := []byte(`
				<div class="menu">Music ` + tt.music + `</div>
				<div class="art">Quartet</div>
				<div class="ttl">` + tt.date + ` / The Lescar / £10</div>
				<div class="dsc">Live jazz</div>
				<div class="footer">Page last updated: ` + tt.updated + `</div>`)
			result := ParseJazzAtTheLescarSourcePage("", raw, 0)
			if tt.wantStart == "" {
				if len(result.Errors) != 1 || len(result.Candidates) != 0 || len(result.Skips) != 0 {
					t.Fatalf("want one parse error, got %#v", result)
				}
				return
			}
			if len(result.Errors) != 0 || len(result.Skips) != 0 || len(result.Candidates) != 1 ||
				result.Candidates[0].StartAt != tt.wantStart {
				t.Fatalf("want one listing at %s, got %#v", tt.wantStart, result)
			}
		})
	}
}
