package web

import (
	"strings"
	"testing"
	"time"

	"sheffield-live/internal/domain"
	"sheffield-live/internal/store"
)

func TestEventDetailShowsStatusAndPracticalInformationBeforeDescription(t *testing.T) {
	venue := domain.Venue{Slug: "o2-academy-2", Name: "O2 Academy 2"}
	event := domain.Event{
		Slug: "mallory-knox", Name: "Mallory Knox", VenueSlug: venue.Slug,
		Start: fixtureLocalTime(2027, time.February, 27, 19, 0), PublicationState: domain.PublicationStateProvisional,
		Description: "A long description " + strings.Repeat("goes here ", 150), SourceURL: "https://example.test/show",
	}
	server := mustClockedServer(t, store.NewStore([]domain.Venue{venue}, []domain.Event{event}))
	for _, path := range []string{"/venues/o2-academy-2", "/events?window=all", "/events/mallory-knox"} {
		body := renderPath(t, server, path)
		assertContains(t, body, `<span class="event-status">Unconfirmed</span>`)
	}
	detail := renderPath(t, server, "/events/mallory-knox")
	assertContains(t, detail, "Check the date, time and venue with the organiser")
	for _, info := range []string{"View official listing", "Starts at 19:00", "37-43 Arundel Gate"} {
		assertInOrder(t, detail, []string{info, `class="lede description-copy"`, "A long description"})
	}
	event.PublicationState = domain.PublicationStateReviewed
	event.Status = "POSTPONED"
	detail = renderPath(t, mustClockedServer(t, store.NewStore([]domain.Venue{venue}, []domain.Event{event})), "/events/mallory-knox")
	assertContains(t, detail, `<span class="event-status">Postponed</span>`)
	assertNotContains(t, detail, "Unconfirmed")
	if strings.Count(detail, "Postponed") != 1 {
		t.Fatal("status should appear once")
	}
}

func TestPreviouslyImportedVenueLogoDoesNotReplaceArtwork(t *testing.T) {
	const logo = "http://static1.squarespace.com/static/sidney/S%26M+Vector+Logo-03.png?format=1500w"
	event := domain.Event{Slug: "rust", VenueSlug: "sidney-and-matilda", Name: "Rust", ImageSourceURL: logo, ImageURL: "/media/logo.png"}
	if image := eventImageView(event); image.URL != "" {
		t.Fatalf("card image = %q, want no logo", image.URL)
	}
	images := eventDetailImageViews(event, []store.EventImage{
		{ImageURL: "/media/copied-logo.png", ImageSourceURL: logo},
		{ImageURL: "/media/show.png", ImageSourceURL: "https://example.test/show.png"},
	})
	if len(images) != 1 || images[0].URL != "/media/show.png" || !images[0].Active {
		t.Fatalf("images = %+v, want only show artwork", images)
	}
}
