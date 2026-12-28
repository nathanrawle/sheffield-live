package ingest

import "testing"

func TestOwnedVenueSourceRegistryConsistency(t *testing.T) {
	catalog := mustLoadRepoCatalog(t)
	for _, source := range catalog.Keys() {
		cfg, err := catalog.ConfigForSource(source)
		if err != nil {
			t.Fatalf("config for registered source %q: %v", source, err)
		}
		ownedVenueSlug := cfg.ownedVenueSlug()
		if ownedVenueSlug == "" {
			continue
		}

		reviewStageSourceName := catalog.ReviewStageSourceNameForSource(source)
		if reviewStageSourceName == "" {
			t.Fatalf("review stage source name missing for owned-venue source %q", source)
		}
		if got := catalog.OwnedVenueSlugForReviewStageSourceName(reviewStageSourceName); got != ownedVenueSlug {
			t.Fatalf("owned venue slug for review-stage source %q = %q, want %q", reviewStageSourceName, got, ownedVenueSlug)
		}
	}

	if got, want := catalog.OwnedVenueSlugForReviewStageSourceName("Corporation Sheffield manual ingest"), "corporation"; got != want {
		t.Fatalf("corporation owned venue slug = %q, want %q", got, want)
	}
	if got, want := catalog.OwnedVenueSlugForReviewStageSourceName("Jazz at The Lescar manual ingest"), "lescar"; got != want {
		t.Fatalf("jazz at the lescar owned venue slug = %q, want %q", got, want)
	}
	if got, want := catalog.OwnedVenueSlugForReviewStageSourceName("The Greystones manual ingest"), "greystones"; got != want {
		t.Fatalf("the greystones owned venue slug = %q, want %q", got, want)
	}
	if got, want := catalog.OwnedVenueSlugForReviewStageSourceName("Hallamshire Hotel manual ingest"), "hallamshire-hotel"; got != want {
		t.Fatalf("hallamshire hotel owned venue slug = %q, want %q", got, want)
	}
	if got, want := catalog.OwnedVenueSlugForReviewStageSourceName("Network Sheffield manual ingest"), "network"; got != want {
		t.Fatalf("network sheffield owned venue slug = %q, want %q", got, want)
	}
	if got, want := catalog.OwnedVenueSlugForReviewStageSourceName("Alder manual ingest"), "alder"; got != want {
		t.Fatalf("alder owned venue slug = %q, want %q", got, want)
	}
	if got, want := catalog.OwnedVenueSlugForReviewStageSourceName("Crookes Club manual ingest"), "crookes-club"; got != want {
		t.Fatalf("crookes club owned venue slug = %q, want %q", got, want)
	}
	if got, want := catalog.OwnedVenueSlugForReviewStageSourceName("Delicious Clam manual ingest"), "delicious-clam"; got != want {
		t.Fatalf("delicious clam owned venue slug = %q, want %q", got, want)
	}
	if got, want := catalog.OwnedVenueSlugForReviewStageSourceName("Hagglers Corner manual ingest"), "hagglers-corner"; got != want {
		t.Fatalf("hagglers corner owned venue slug = %q, want %q", got, want)
	}
}
