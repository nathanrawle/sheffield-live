package ingest

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestUniversityPerformanceVenuesDetailLinksExtractOurEventsOnly(t *testing.T) {
	body := universityPerformanceVenuesListingHTML(
		"/our-events/man-in-the-mirror/",
		"/event/ignored/",
		"https://performancevenues.group.shef.ac.uk/our-events/firth-hall-concert/?ref=listing#tickets",
		"/our-events/man-in-the-mirror/#duplicate",
	)

	got, err := university_performance_venues_detail_links("https://performancevenues.group.shef.ac.uk/whats-on/", body, 10)
	if err != nil {
		t.Fatalf("extract links: %v", err)
	}

	want := []string{
		"https://performancevenues.group.shef.ac.uk/our-events/man-in-the-mirror/",
		"https://performancevenues.group.shef.ac.uk/our-events/firth-hall-concert/",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("links = %#v, want %#v", got, want)
	}
}

func TestUniversityPerformanceVenuesVenueNormalizerAliases(t *testing.T) {
	catalog := mustLoadRepoCatalog(t)
	cases := []struct {
		value string
		want  string
	}{
		{value: "Octagon", want: "octagon-centre"},
		{value: "Octagon Centre", want: "octagon-centre"},
		{value: "The Octagon Centre", want: "octagon-centre"},
		{value: "Firth Hall", want: "firth-hall"},
		{value: "Drama Studio", want: "drama-studio"},
		{value: "Firth Court", want: ""},
	}

	for _, tc := range cases {
		t.Run(tc.value, func(t *testing.T) {
			if got := catalog.VenueSlugForSourceLocation(UniversityOfSheffieldPerformanceVenuesSource, tc.value); got != tc.want {
				t.Fatalf("venue slug = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestParseUniversityPerformanceVenuesDetailPageParsesRecognizedVenueAndMultipleDates(t *testing.T) {
	tests := []struct {
		name           string
		pageURL        string
		title          string
		dates          string
		venue          string
		times          string
		cost           string
		description    string
		ticketURL      string
		wantCandidates int
		wantUIDs       []string
		wantLocations  []string
		wantStarts     []string
	}{
		{
			name:           "single date octagon",
			pageURL:        "https://performancevenues.group.shef.ac.uk/event/man-in-the-mirror/",
			title:          "Man in the Mirror",
			dates:          "Friday 7th August, 2026",
			venue:          "  The Octagon Centre  ",
			times:          "7:30 pm",
			cost:           "£35.75",
			description:    "Join us for a thrilling tribute concert and live music.",
			ticketURL:      "https://performancevenues.gigantic.com/man-in-the-mirror",
			wantCandidates: 1,
			wantUIDs:       []string{"https://performancevenues.gigantic.com/man-in-the-mirror"},
			wantLocations:  []string{"Octagon Centre"},
			wantStarts:     []string{"2026-08-07T18:30:00Z"},
		},
		{
			name:           "multi date firth hall",
			pageURL:        "https://performancevenues.group.shef.ac.uk/event/student-recitals/",
			title:          "Student Recital Series",
			dates:          "Friday 7th August, 2026 & Saturday 8th August, 2026",
			venue:          "Firth Hall",
			times:          "6pm",
			cost:           "Free",
			description:    "A live music recital evening.",
			ticketURL:      "https://performancevenues.gigantic.com/student-recitals",
			wantCandidates: 2,
			wantUIDs: []string{
				"https://performancevenues.gigantic.com/student-recitals|2026-08-07",
				"https://performancevenues.gigantic.com/student-recitals|2026-08-08",
			},
			wantLocations: []string{"Firth Hall", "Firth Hall"},
			wantStarts:    []string{"2026-08-07T17:00:00Z", "2026-08-08T17:00:00Z"},
		},
		{
			name:           "explicit years across new year",
			pageURL:        "https://performancevenues.group.shef.ac.uk/event/new-year/",
			title:          "New Year Concert",
			dates:          "Thursday 31st December, 2026 & Friday 1st January, 2027",
			venue:          "Firth Hall",
			times:          "6pm",
			cost:           "Free",
			description:    "Live music.",
			ticketURL:      "https://performancevenues.gigantic.com/new-year",
			wantCandidates: 2,
			wantUIDs: []string{
				"https://performancevenues.gigantic.com/new-year|2026-12-31",
				"https://performancevenues.gigantic.com/new-year|2027-01-01",
			},
			wantLocations: []string{"Firth Hall", "Firth Hall"},
			wantStarts:    []string{"2026-12-31T18:00:00Z", "2027-01-01T18:00:00Z"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result := ParseUniversityPerformanceVenuesDetailPage(tc.pageURL, universityPerformanceVenuesDetailHTML(tc.title, tc.dates, tc.venue, tc.times, tc.cost, tc.description, tc.ticketURL))
			if got, want := len(result.Errors), 0; got != want {
				t.Fatalf("errors = %#v, want none", result.Errors)
			}
			if got, want := len(result.Skips), 0; got != want {
				t.Fatalf("skips = %#v, want none", result.Skips)
			}
			if got, want := len(result.Candidates), tc.wantCandidates; got != want {
				t.Fatalf("candidates = %d, want %d", got, want)
			}
			for i, candidate := range result.Candidates {
				if got, want := candidate.UID, tc.wantUIDs[i]; got != want {
					t.Fatalf("candidate %d uid = %q, want %q", i, got, want)
				}
				if got, want := candidate.URL, tc.pageURL; got != want {
					t.Fatalf("candidate %d url = %q, want %q", i, got, want)
				}
				if got, want := candidate.Location, tc.wantLocations[i]; got != want {
					t.Fatalf("candidate %d location = %q, want %q", i, got, want)
				}
				if got, want := candidate.LocationRaw, strings.TrimSpace(tc.venue); got != want {
					t.Fatalf("candidate %d location raw = %q, want %q", i, got, want)
				}
				if got, want := candidate.StartAt, tc.wantStarts[i]; got != want {
					t.Fatalf("candidate %d start at = %q, want %q", i, got, want)
				}
				if got, want := candidate.Summary, tc.title; got != want {
					t.Fatalf("candidate %d summary = %q, want %q", i, got, want)
				}
			}
		})
	}
}

func TestUniversityPerformanceVenuesEventArtwork(t *testing.T) {
	const page = "https://performancevenues.group.shef.ac.uk/our-events/student-recitals/"
	const poster = "https://performancevenues.group.shef.ac.uk/wp-content/uploads/student-recitals.png"
	body := string(universityPerformanceVenuesDetailHTML("Student Recitals", "7th August, 2026 & 8th August, 2026", "Firth Hall", "6pm", "Free", "Live music", ""))
	body = strings.Replace(body, "<body>", `<body><header><img src="/logo.svg"></header>`, 1)
	for _, want := range []string{"", poster} {
		if want != "" {
			body = strings.Replace(body, "<head>", `<head><meta property="og:image" content="/wp-content/uploads/student-recitals.png">`, 1)
		}
		result := ParseUniversityPerformanceVenuesDetailPage(page, []byte(body))
		if len(result.Candidates) != 2 {
			t.Fatalf("expected two performances, got %+v", result)
		}
		for _, c := range result.Candidates {
			if c.ImageSourceURL != want {
				t.Fatalf("expected %q on %s, got %q", want, c.StartAt, c.ImageSourceURL)
			}
		}
	}
}

func TestParseUniversityPerformanceVenuesDetailPageSkipsUnknownNonMusicAndInvalidVenueVariants(t *testing.T) {
	tests := []struct {
		name        string
		title       string
		dates       string
		venue       string
		times       string
		cost        string
		description string
		wantReason  string
	}{
		{
			name:        "unknown venue",
			title:       "Unknown Venue Event",
			dates:       "Friday 7th August, 2026",
			venue:       "Firth Court",
			times:       "7:30 pm",
			cost:        "£15",
			description: "Live music at an unrecognized venue.",
			wantReason:  "unsupported venue",
		},
		{
			name:        "ambiguous venue",
			title:       "Ambiguous Venue Event",
			dates:       "Friday 7th August, 2026",
			venue:       "Octagon Centre / Firth Hall",
			times:       "7:30 pm",
			cost:        "£15",
			description: "Live music at two known venues.",
			wantReason:  "ambiguous venue",
		},
		{
			name:        "non music",
			title:       "University Awards Ceremony",
			dates:       "Friday 7th August, 2026",
			venue:       "Drama Studio",
			times:       "7:30 pm",
			cost:        "£15",
			description: "Join us for the annual awards ceremony.",
			wantReason:  "non-music event",
		},
		{
			name:        "generic live wording is not music",
			title:       "Campus Life Live",
			dates:       "Friday 7th August, 2026",
			venue:       "Drama Studio",
			times:       "7:30 pm",
			cost:        "£15",
			description: "A live hosted evening with guests and audience questions.",
			wantReason:  "non-music event",
		},
		{
			name:        "generic tour wording is not music",
			title:       "Octagon Centre Tour",
			dates:       "Friday 7th August, 2026",
			venue:       "Octagon Centre",
			times:       "7:30 pm",
			cost:        "Free",
			description: "Tour the venue after hours with University guides.",
			wantReason:  "non-music event",
		},
		{
			name:        "missing year",
			title:       "Missing Year Event",
			dates:       "Friday 7th August",
			venue:       "Octagon Centre",
			times:       "7:30 pm",
			cost:        "£15",
			description: "Live music.",
			wantReason:  "missing deterministic year",
		},
		{
			name:        "missing time",
			title:       "Missing Time Event",
			dates:       "Friday 7th August, 2026",
			venue:       "Firth Hall",
			times:       "",
			cost:        "£15",
			description: "Live music.",
			wantReason:  "missing event start time",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result := ParseUniversityPerformanceVenuesDetailPage(
				"https://performancevenues.group.shef.ac.uk/event/"+strings.ReplaceAll(strings.ToLower(tc.title), " ", "-")+"/",
				universityPerformanceVenuesDetailHTML(tc.title, tc.dates, tc.venue, tc.times, tc.cost, tc.description, ""),
			)
			if got, want := len(result.Errors), 0; got != want {
				t.Fatalf("errors = %#v, want none", result.Errors)
			}
			if got, want := len(result.Candidates), 0; got != want {
				t.Fatalf("candidates = %d, want %d", got, want)
			}
			if got, want := len(result.Skips), 1; got != want {
				t.Fatalf("skips = %#v, want 1", result.Skips)
			}
			if got, want := result.Skips[0].Reason, tc.wantReason; got != want {
				t.Fatalf("skip reason = %q, want %q", got, want)
			}
		})
	}
}

func TestParseUniversityPerformanceVenuesDetailPageMusicSignal(t *testing.T) {
	for _, tc := range []struct {
		title, description string
		wantMusic          bool
	}{
		{"The North Winds", "The folk band will play songs from their new album.", true},
		{"The North Winds", "Award-winning folk band in concert.", true},
		{"Award-winning Folk Band", "An evening at Firth Hall.", true},
		{"Spring Concert", "Join us for a short talk before the performance.", true},
		{"Spring Concert", "The folk band will perform songs from their new album.", true},
		{"Open Evening", "Award-winning guests will play games.", false},
		{"Award Ceremony", "Featuring live music from the band.", false},
		{"Hamlet", "A play with live music.", false},
		{"Film Screening", "Watch the band's final concert.", false},
		{"Concert Talk", "Hear about the orchestra.", false},
		{"Artist Talk", "Hear about the orchestra's new album.", false},
		{"An Evening With Alice", "A talk about folk music.", false},
	} {
		t.Run(tc.title+"/"+tc.description, func(t *testing.T) {
			raw := universityPerformanceVenuesDetailHTML(tc.title, "7th August, 2026", "Firth Hall", "6pm", "Free", tc.description, "")
			result := ParseUniversityPerformanceVenuesDetailPage("https://performancevenues.group.shef.ac.uk/our-events/spring/", raw)
			if len(result.Errors) != 0 {
				t.Fatalf("errors = %#v", result.Errors)
			}
			if tc.wantMusic {
				if len(result.Candidates) != 1 || len(result.Skips) != 0 {
					t.Fatalf("want one candidate, got %#v", result)
				}
			} else if len(result.Candidates) != 0 || len(result.Skips) != 1 || result.Skips[0].Reason != "non-music event" {
				t.Fatalf("want non-music skip, got %#v", result)
			}
		})
	}
}

func TestParseUniversityPerformanceVenuesDetailPageIgnoresChromeMusicText(t *testing.T) {
	raw := []byte(`
		<html>
			<head><title>Guided Open Evening - Performance Venues</title></head>
			<body>
				<header><a href="/whats-on/">Live music, concerts and choir listings</a></header>
				<h1>Guided Open Evening</h1>
				<p>Explore the building after hours with University staff.</p>
				<section class="event-details">
					<p><strong>Dates:</strong> Friday 7th August, 2026</p>
					<p><strong>Venue:</strong> Octagon Centre</p>
					<p><strong>Times:</strong> 7:30 pm</p>
					<p><strong>Cost:</strong> Free</p>
				</section>
				<footer>Music and concert venue information</footer>
			</body>
		</html>
	`)

	result := ParseUniversityPerformanceVenuesDetailPage("https://performancevenues.group.shef.ac.uk/our-events/guided-open-evening/", raw)
	if got, want := len(result.Errors), 0; got != want {
		t.Fatalf("errors = %#v, want none", result.Errors)
	}
	if got, want := len(result.Candidates), 0; got != want {
		t.Fatalf("candidates = %d, want %d", got, want)
	}
	if got, want := len(result.Skips), 1; got != want {
		t.Fatalf("skips = %#v, want 1", result.Skips)
	}
	if got, want := result.Skips[0].Reason, "non-music event"; got != want {
		t.Fatalf("skip reason = %q, want %q", got, want)
	}
}

func TestParseUniversityPerformanceVenuesDetailPageWeekdayPrefixes(t *testing.T) {
	const page = "https://performancevenues.group.shef.ac.uk/event/student-recitals/"
	const ticket = "https://performancevenues.gigantic.com/student-recitals"
	for _, tc := range []struct {
		dates string
		want  []string
	}{
		{"Fri 7 August, 2026 & Wed 12 August, 2026", []string{"2026-08-07", "2026-08-12"}},
		{"Tue 11 August, 2026", []string{"2026-08-11"}},
		{"Wed 12 August, 2026", []string{"2026-08-12"}},
		{"Thu 13 August, 2026", []string{"2026-08-13"}},
	} {
		t.Run(tc.dates, func(t *testing.T) {
			raw := universityPerformanceVenuesDetailHTML("Student Recitals", tc.dates, "Firth Hall", "6pm", "Free", "Live music recital.", ticket)
			result := ParseUniversityPerformanceVenuesDetailPage(page, raw)
			if len(result.Errors) != 0 || len(result.Skips) != 0 || len(result.Candidates) != len(tc.want) {
				t.Fatalf("got %d candidates, skips %v, errors %v, want dates %v", len(result.Candidates), result.Skips, result.Errors, tc.want)
			}
			for i, date := range tc.want {
				uid := ticket
				if len(tc.want) > 1 {
					uid += "|" + date
				}
				got := result.Candidates[i]
				if got.StartAt != date+"T17:00:00Z" || got.UID != uid {
					t.Errorf("candidate %d: got %s, %q, want %sT17:00:00Z, %q", i, got.StartAt, got.UID, date, uid)
				}
			}
		})
	}
}

func universityPerformanceVenuesListingHTML(links ...string) []byte {
	var b strings.Builder
	b.WriteString("<html><body>")
	for _, link := range links {
		fmt.Fprintf(&b, `<a href="%s">Event</a>`, link)
	}
	b.WriteString("</body></html>")
	return []byte(b.String())
}

func universityPerformanceVenuesDetailHTML(title, dates, venue, times, cost, description, ticketURL string) []byte {
	var b strings.Builder
	b.WriteString("<html><head>")
	fmt.Fprintf(&b, "<title>%s - Performance Venues</title>", title)
	b.WriteString("</head><body>")
	fmt.Fprintf(&b, "<h1>%s</h1>", title)
	if strings.TrimSpace(description) != "" {
		fmt.Fprintf(&b, "<p>%s</p>", description)
	}
	b.WriteString("<section class=\"event-details\">")
	fmt.Fprintf(&b, "<p><strong>Dates:</strong> %s</p>", dates)
	fmt.Fprintf(&b, "<p><strong>Venue:</strong> %s</p>", venue)
	if strings.TrimSpace(times) != "" {
		fmt.Fprintf(&b, "<p><strong>Times:</strong> %s</p>", times)
	}
	fmt.Fprintf(&b, "<p><strong>Cost:</strong> %s</p>", cost)
	b.WriteString("</section>")
	if strings.TrimSpace(ticketURL) != "" {
		fmt.Fprintf(&b, `<a href="%s">Book Now</a>`, ticketURL)
	}
	b.WriteString("</body></html>")
	return []byte(b.String())
}
