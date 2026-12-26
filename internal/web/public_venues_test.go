package web

import (
	"strings"
	"testing"
	"time"

	"sheffield-live/internal/domain"
	"sheffield-live/internal/store"
)

func TestPublicVenueContacts(t *testing.T) {
	venues := []domain.Venue{
		{Slug: "the-washington", Name: "The Washington"},
		{Slug: "foundry", Name: "Foundry", Address: "SHEFFIELD STUDENTS' UNION,\nWESTERN BARNK,\nSheffield,\nSouth Yorkshire,\nS10 2TG,\nUnited Kingdom"},
		{Slug: "o2-academy-2", Name: "O2 Academy 2", Address: "Sheffield, 37-43 Arundel Gate, Sheffield, S1 2PN, United Kingdom"},
		{Slug: "alder", Name: "Alder", Address: "Unit 111, J C Albyn Complex, Percy St, Neepsend, Sheffield S3 8BT, United Kingdom, Sheffield, S3 8BT, GB"},
		{Slug: "hagglers-corner", Name: "Hagglers Corner"},
		{Slug: "drama-studio", Name: "Drama Studio"},
		{Slug: "firth-hall", Name: "Firth Hall"},
		{Slug: "octagon-centre", Name: "Octagon Centre"},
		{Slug: "crookes-club", Name: "Crookes Club"},
		{Slug: "delicious-clam", Name: "Delicious Clam"},
		{Slug: "hallamshire-hotel", Name: "Hallamshire Hotel"},
		{Slug: "network", Name: "Network"},
	}
	for i := range venues {
		venues[i].ValidationState = domain.ValidationStateProvisional
	}
	catalog := store.NewStore(venues, nil)
	server := mustClockedServer(t, catalog)
	directory := renderPath(t, server, "/venues")
	for _, v := range venues {
		t.Run(v.Slug, func(t *testing.T) {
			page := renderPath(t, server, "/venues/"+v.Slug)
			assertContains(t, page, `href="https://`)
			assertContains(t, page, `">Website</a>`)
			assertContains(t, page, `class="address-text">`)
			assertNotContains(t, page, `class="address-text"></p>`)
			assertNotContains(t, page, "BARNK")
			assertContains(t, page, "No upcoming shows listed for this venue.")
		})
	}
	for _, want := range []string{"79 Fitzwilliam Street", "Western Bank", "586 Queens Road", "Shearwood Road", "Firth Court", "Clarkson Street"} {
		assertContains(t, directory, want)
	}
	assertNotContains(t, directory, "BARNK")
	assertNotContains(t, directory, `class="venue-card-action">Upcoming shows`)
	assertContains(t, directory, "View venue")
	if strings.Count(directory, "S3 8BT") != 1 {
		t.Error("Alder should have a single postcode")
	}
	assertNotContains(t, directory, "Sheffield,\n37-43 Arundel Gate")
	if got, _ := catalog.VenueBySlug("the-washington"); got.Website != "" || got.Address != "" {
		t.Errorf("rendering changed original venue: %+v", got)
	}
}

func TestPublicVenueMissingOrEditedContact(t *testing.T) {
	server := mustClockedServer(t, store.NewStore([]domain.Venue{
		{Slug: "unknown", Name: "Unknown", Address: " ", Website: " "},
		{Slug: "unusable", Name: "Unusable", Website: "javascript:alert(1)"},
		{Slug: "the-washington", Name: "The Washington", Address: "New Street", Website: "https://example.test/edited"},
	}, nil))
	for _, slug := range []string{"unknown", "unusable"} {
		page := renderPath(t, server, "/venues/"+slug)
		assertNotContains(t, page, "Website</a>")
		assertNotContains(t, page, "<h2>Address</h2>")
	}
	edited := renderPath(t, server, "/venues/the-washington")
	assertContains(t, edited, "New Street")
	assertContains(t, edited, `href="https://example.test/edited"`)
}

func TestPublicListingFallsBackToWashingtonProgramme(t *testing.T) {
	venue := domain.Venue{Slug: "the-washington", Name: "The Washington"}
	event := domain.Event{
		Slug: "sound", VenueSlug: venue.Slug, Name: "Sound of the Crowd", Start: fixtureLocalTime(2026, time.December, 26, 22, 0),
		SourceURL:          "https://www.google.com/calendar/event?eid=123",
		OfficialListingURL: "https://calendar.google.com/calendar/event?eid=123",
	}
	page := renderPath(t, mustClockedServer(t, store.NewStore([]domain.Venue{venue}, []domain.Event{event})), "/events/sound")
	assertContains(t, page, `href="https://thewashington.pub/events">View venue programme</a>`)
	assertContains(t, page, "79 Fitzwilliam Street")
	assertNotContains(t, page, "google.com/calendar")
	event.OfficialListingURL = "https://example.test/sound"
	page = renderPath(t, mustClockedServer(t, store.NewStore([]domain.Venue{venue}, []domain.Event{event})), "/events/sound")
	assertContains(t, page, `href="https://example.test/sound">View official listing</a>`)
}
