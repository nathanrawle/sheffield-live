package sqlite

import (
	"strings"

	"sheffield-live/internal/ingest"
)

type ownedVenueSlugsReviewStageSourceNamer interface {
	OwnedVenueSlugsForReviewStageSourceName(sourceName string) []string
}

func sourceMetadataOwnedVenueSlugsForReviewStageSourceName(sourceMetadata ingest.SourceMetadataLookup, sourceName string) []string {
	if sourceMetadata == nil {
		return nil
	}
	if lookup, ok := sourceMetadata.(ownedVenueSlugsReviewStageSourceNamer); ok {
		return lookup.OwnedVenueSlugsForReviewStageSourceName(sourceName)
	}
	if slug := strings.TrimSpace(sourceMetadata.OwnedVenueSlugForReviewStageSourceName(sourceName)); slug != "" {
		return []string{slug}
	}
	return nil
}

func sourceMetadataOwnsReviewStageVenue(sourceMetadata ingest.SourceMetadataLookup, sourceName, venueSlug string) bool {
	venueSlug = strings.TrimSpace(venueSlug)
	if venueSlug == "" {
		return false
	}
	for _, ownedVenueSlug := range sourceMetadataOwnedVenueSlugsForReviewStageSourceName(sourceMetadata, sourceName) {
		if strings.TrimSpace(ownedVenueSlug) == venueSlug {
			return true
		}
	}
	return false
}
