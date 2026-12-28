package sqlite

import (
	"fmt"
	"path/filepath"
	"testing"

	"sheffield-live/internal/domain"
)

func TestLargeCatalogEventRooms(t *testing.T) {
	const eventCount = 32767
	path := filepath.Join(t.TempDir(), "catalog.db")
	st, err := Open(path)
	if err != nil {
		t.Fatalf("open empty store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if _, err := st.db.ExecContext(t.Context(), `
		INSERT INTO sources (name, url) VALUES ('Fixture', 'https://example.test/source');
		WITH RECURSIVE numbers(n) AS (
			SELECT 1
			UNION ALL
			SELECT n + 1 FROM numbers WHERE n < ?
		)
		INSERT INTO events (
			slug, venue_id, source_id, name, start_at, genre, status, description, last_checked_at, origin
		)
		SELECT printf('event-%05d', n), (SELECT MIN(id) FROM venues), (SELECT MIN(id) FROM sources),
			'Fixture Event', '2026-05-20T18:30:00Z', 'Indie', 'Listed', '', '2026-05-20T09:00:00Z', 'live'
		FROM numbers;
		INSERT INTO venue_rooms (venue_id, slug, name, sort_order, validation_state, origin)
		VALUES ((SELECT MIN(id) FROM venues), 'fixture-a', 'Fixture A', 101, 'validated', 'live'),
		       ((SELECT MIN(id) FROM venues), 'fixture-z', 'Fixture Z', 102, 'validated', 'live');
		INSERT INTO event_rooms (event_id, room_id, position)
		SELECT e.id, r.id, CASE r.slug WHEN 'fixture-z' THEN 1 ELSE 2 END
		FROM events e CROSS JOIN venue_rooms r
		WHERE e.slug IN ('event-00001', 'event-32767') AND r.slug IN ('fixture-a', 'fixture-z');
		UPDATE events SET room_text = 'Whole venue' WHERE slug = 'event-16384';
	`, eventCount); err != nil {
		t.Fatalf("populate catalog: %v", err)
	}

	t.Run("list", func(t *testing.T) {
		events, err := st.ListEvents(t.Context())
		if err != nil {
			t.Fatalf("list events: %v", err)
		}
		if len(events) != eventCount {
			t.Fatalf("listed %d events, want %d", len(events), eventCount)
		}
		for i, event := range events {
			if want := fmt.Sprintf("event-%05d", i+1); event.Slug != want {
				t.Fatalf("event %d slug = %q, want %q", i+1, event.Slug, want)
			}
		}
		for _, event := range []domain.Event{events[0], events[eventCount-1]} {
			if rooms := event.Rooms; len(rooms) != 2 || rooms[0].Slug != "fixture-z" || rooms[1].Slug != "fixture-a" {
				t.Errorf("event %q rooms = %+v, want fixture-z then fixture-a", event.Slug, rooms)
			}
		}
		if event := events[16383]; event.RoomText != "Whole venue" || len(event.Rooms) != 0 {
			t.Errorf("event %q has room text %q and rooms %+v, want text-only room evidence", event.Slug, event.RoomText, event.Rooms)
		}
	})

	if err := st.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
	t.Run("reopen", func(t *testing.T) {
		reopened, err := Open(path)
		if err != nil {
			t.Fatalf("reopen populated store: %v", err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("close reopened store: %v", err)
		}
	})
}

func TestRoomSetsConflictIgnoresRoomOrder(t *testing.T) {
	a := []domain.VenueRoom{
		{VenueSlug: "sidney-and-matilda", Slug: "gallery", Name: "Gallery"},
		{VenueSlug: "sidney-and-matilda", Slug: "basement", Name: "Basement"},
	}
	b := []domain.VenueRoom{
		{VenueSlug: "sidney-and-matilda", Slug: "basement", Name: "Basement"},
		{VenueSlug: "sidney-and-matilda", Slug: "gallery", Name: "Gallery"},
	}

	if roomSetsConflict(a, b) {
		t.Fatal("roomSetsConflict returned true for same room set in different order")
	}
}

func TestRoomSetsConflictDetectsDifferentRoomSet(t *testing.T) {
	a := []domain.VenueRoom{
		{VenueSlug: "sidney-and-matilda", Slug: "gallery", Name: "Gallery"},
		{VenueSlug: "sidney-and-matilda", Slug: "basement", Name: "Basement"},
	}
	b := []domain.VenueRoom{
		{VenueSlug: "sidney-and-matilda", Slug: "gallery", Name: "Gallery"},
		{VenueSlug: "sidney-and-matilda", Slug: "factory", Name: "Factory"},
	}

	if !roomSetsConflict(a, b) {
		t.Fatal("roomSetsConflict returned false for different room sets")
	}
}

func TestRoomEvidenceConflictsTreatsBlankEvidenceAsUnknown(t *testing.T) {
	rooms := []domain.VenueRoom{{VenueSlug: "sidney-and-matilda", Slug: "factory", Name: "Factory"}}

	if roomEvidenceConflicts("", nil, "FACTORY", rooms) {
		t.Fatal("blank evidence conflicted with concrete room evidence")
	}
	if roomEvidenceConflicts("", nil, "WHOLE VENUE", nil) {
		t.Fatal("blank evidence conflicted with text-only room evidence")
	}
}

func TestRoomEvidenceConflictsDetectsTextOnlyAgainstConcreteRooms(t *testing.T) {
	rooms := []domain.VenueRoom{{VenueSlug: "sidney-and-matilda", Slug: "factory", Name: "Factory"}}

	if !roomEvidenceConflicts("WHOLE VENUE", nil, "FACTORY", rooms) {
		t.Fatal("text-only room evidence did not conflict with concrete rooms")
	}
	if !roomEvidenceConflicts("FACTORY", rooms, "WHOLE VENUE", nil) {
		t.Fatal("concrete rooms did not conflict with text-only room evidence")
	}
}

func TestRoomEvidenceConflictsComparesTextOnlyEvidence(t *testing.T) {
	if roomEvidenceConflicts("  WHOLE   VENUE  ", nil, "Whole Venue", nil) {
		t.Fatal("equivalent text-only room evidence conflicted")
	}
	if !roomEvidenceConflicts("WHOLE VENUE", nil, "FACTORY", nil) {
		t.Fatal("different text-only room evidence did not conflict")
	}
}

func TestRoomEvidenceConflictsPrefersConcreteRoomSets(t *testing.T) {
	a := []domain.VenueRoom{{VenueSlug: "sidney-and-matilda", Slug: "factory", Name: "Factory"}}
	b := []domain.VenueRoom{{VenueSlug: "sidney-and-matilda", Slug: "factory", Name: "Factory"}}

	if roomEvidenceConflicts("FACTORY", a, "Some other text", b) {
		t.Fatal("same concrete room set conflicted because source text differed")
	}
}
