package web

import (
	"html"
	"net/http"
	"strings"
	"testing"
	"time"

	"sheffield-live/internal/domain"
	"sheffield-live/internal/store"
)

func TestCardIllustrationsAreServedByTheEmbeddedSite(t *testing.T) {
	server := mustClockedServer(t, store.NewStore(nil, nil))
	for _, name := range cardArt {
		t.Run(name, func(t *testing.T) {
			rr := requestPath(t, server, http.MethodGet, "/static/cards/"+name+".svg", nil)
			if rr.Code != http.StatusOK || !strings.HasPrefix(rr.Header().Get("Content-Type"), "image/svg+xml") {
				t.Fatalf("illustration returned %d, %s", rr.Code, rr.Header().Get("Content-Type"))
			}
			assertContains(t, rr.Body.String(), "<svg")
		})
	}
}

func TestEventCardFitsSquareAndPortraitPosters(t *testing.T) {
	venue := domain.Venue{Slug: "croft", Name: "The Croft"}
	event := domain.Event{
		Slug: "show", Name: "Show", VenueSlug: venue.Slug, Start: fixtureLocalTime(2027, time.January, 3, 22, 0),
		ImageURL: "/media/show.jpg", ImageAlt: "Show poster", ImageWidth: 500,
	}
	for _, height := range []int{500, 625} {
		event.ImageHeight = height
		server := mustClockedServer(t, store.NewStore([]domain.Venue{venue}, []domain.Event{event}))
		card := renderPath(t, server, "/events?window=all")
		assertContains(t, card, `class="event-card-backdrop" src="/media/show.jpg" alt="" loading="lazy"`)
		assertContains(t, card, `class="event-card-image" src="/media/show.jpg" alt="Show poster"`)
		assertNotContains(t, renderPath(t, server, "/events/show"), "event-card-backdrop")
	}
}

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
	event := domain.Event{
		Slug: "rust", VenueSlug: "sidney-and-matilda", Name: "Rust",
		ImageSourceURL: logo, ImageURL: "/media/logo.png", ImageWidth: 1080, ImageHeight: 1080,
	}
	if image := eventImageView(event); image.URL != "" {
		t.Fatalf("card image = %q, want no logo", image.URL)
	}
	card := newEventPresenter(nil, nil, time.UTC).Card(event, eventCardLocationFull)
	if card.Image.URL != cardIllustration(event.Slug) || card.Image.Alt != "" || card.FitPoster {
		t.Fatalf("expected decorative artwork for a suppressed venue logo, got %+v", card.Image)
	}
	images := eventDetailImageViews(event, []store.EventImage{
		{ImageURL: "/media/copied-logo.png", ImageSourceURL: logo},
		{ImageURL: "/media/show.png", ImageSourceURL: "https://example.test/show.png"},
	})
	if len(images) != 1 || images[0].URL != "/media/show.png" || !images[0].Active {
		t.Fatalf("images = %+v, want only show artwork", images)
	}
}

func TestEventDateNavigation(t *testing.T) {
	venue := domain.Venue{Slug: "croft", Name: "The Croft", Neighbourhood: "Kelham & Neepsend"}
	shows := []domain.Event{
		{Slug: "last", Name: "Last day", VenueSlug: "croft", Start: fixtureLocalTime(2027, time.January, 3, 22, 0)},
		{Slug: "later", Name: "Later show", VenueSlug: "croft", Start: fixtureLocalTime(2027, time.January, 6, 20, 0)},
		{Slug: "hidden", Name: "Withheld show", VenueSlug: "croft", Start: fixtureLocalTime(2027, time.January, 4, 20, 0), PublicationState: domain.PublicationStateWithheld},
	}
	server := mustClockedServer(t, store.NewStore([]domain.Venue{venue}, shows))
	server.SetClockForTesting(func() time.Time { return fixtureLocalTime(2026, time.December, 26, 14, 0) })
	home := renderPath(t, server, "/")
	assertContains(t, home, "26 Dec 2026 – 3 Jan 2027")
	assertContains(t, home, "Last day")
	assertNotContains(t, home, "Later show")
	assertContains(t, home, `href="/events?window=all#day-2027-01-06">Show later dates`)
	assertNotContains(t, home, "Clear filters")
	all := renderPath(t, server, "/events?window=all")
	assertContains(t, all, `id="day-2027-01-06"`)
	assertContains(t, all, "Later show")
	assertNotContains(t, all, "Withheld show")
	assertNotContains(t, all, "Show later dates")
	empty := html.UnescapeString(renderPath(t, server, "/events?window=tonight&venue=croft&area=Kelham+%26+Neepsend"))
	for _, want := range []string{"Tonight", "26 Dec 2026", "The Croft", "Kelham & Neepsend", "No shows match these filters.", "Clear filters",
		`href="/events?area=Kelham+%26+Neepsend&venue=croft&window=all#day-2027-01-03"`} {
		assertContains(t, empty, want)
	}
}

func TestBoardDatesFollowSheffieldTime(t *testing.T) {
	server := mustClockedServer(t, store.NewStore(nil, nil))
	server.SetClockForTesting(func() time.Time { return time.Date(2026, time.July, 2, 23, 30, 0, 0, time.UTC) })
	for _, tc := range []struct{ path, dates string }{
		{"/events", "3 Jul – 11 Jul 2026"},
		{"/events?window=weekend", "3 Jul – 5 Jul 2026"},
		{"/events?window=week", "3 Jul – 9 Jul 2026"},
		{"/events?window=today", "3 Jul 2026"},
		{"/events?window=all", "All upcoming dates"},
	} {
		assertContains(t, renderPath(t, server, tc.path), tc.dates)
	}
}
