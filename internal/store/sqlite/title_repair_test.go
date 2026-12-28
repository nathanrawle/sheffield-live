package sqlite

import (
	"context"
	"path/filepath"
	"testing"

	"sheffield-live/internal/domain"
)

func TestTitleRepairFallbackStartInstant(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "repair.db")
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	db := mustRawDB(t, path)
	defer db.Close()

	const source = "The Leadmill manual ingest"
	const feed = "https://leadmill.co.uk/listings/?ical=1"
	sourceID := mustEnsureSourceID(t, st, source, feed)
	otherID := mustEnsureSourceID(t, st, testSupportingSourceName, testSupportingSourceURL)
	insert := func(id int64, slug, start string) {
		t.Helper()
		mustInsertRepairLegacyEvent(t, db, id, slug, "leadmill", "Late Junction at The Leadmill", start, "Test")
	}
	insert(sourceID, "offset", "2026-05-10T19:30:00+01:00")
	insert(sourceID, "nearby", "2026-05-10T18:30:00.000000001Z")
	insert(sourceID, "fraction", " 2026-05-11T00:00:00.123456789+05:30 ")

	result := func(record eventRecord, found, ambiguous bool) string {
		switch {
		case ambiguous:
			return "ambiguous"
		case !found:
			return "missing"
		default:
			return record.Event.Slug
		}
	}
	check := func(start, supporting, authoritative, kind string) {
		t.Helper()
		instant, err := parseRFC3339UTC(start)
		if err != nil {
			t.Fatal(err)
		}
		incoming := domain.Event{Name: "Late Junction", VenueSlug: "leadmill", Start: instant, SourceURL: feed}
		records, err := matchingLiveEventRecordsByCleanTitleTx(ctx, st.db, incoming)
		if err != nil {
			t.Fatal(err)
		}
		if got := result(selectTitleRepairRecord(records, incoming)); got != supporting {
			t.Errorf("supporting at %s got %q, want %q", start, got, supporting)
		}
		record, match, found, ambiguous, err := findAuthoritativeEventForTitleRepairTx(ctx, st.db, sourceID, incoming, "uid:linked")
		if err != nil {
			t.Fatal(err)
		}
		if got := result(record, found, ambiguous); got != authoritative || match != kind {
			t.Errorf("authoritative at %s got %q via %s, want %q via %s", start, got, match, authoritative, kind)
		}
	}

	const utc = "2026-05-10T18:30:00Z"
	const fallback = "same_source_clean_title"
	check(utc, "offset", "offset", fallback)
	check("2026-05-10T18:30:00.123456789Z", "fraction", "fraction", fallback)
	check("2026-05-10T19:30:00.000000001+01:00", "nearby", "nearby", fallback)
	check("2026-05-10T18:30:00.000000002Z", "missing", "missing", fallback)

	insert(otherID, "utc", utc)
	check(utc, "ambiguous", "offset", fallback)
	insert(sourceID, "duplicate", utc)
	check(utc, "ambiguous", "ambiguous", fallback)
	mustInsertAuthoritativeSourceLink(t, db, "nearby", source, feed, "linked")
	check(utc, "ambiguous", "nearby", "authoritative_link")
}
