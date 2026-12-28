package sqlite

import (
	"context"
	"strings"
	"unicode"

	"sheffield-live/internal/domain"
	"sheffield-live/internal/eventidentity"
	"sheffield-live/internal/ingest"
	seedstore "sheffield-live/internal/store"
)

func supportingNearTitleGuardMatchesTx(ctx context.Context, q queryer, event domain.Event, sourceMetadata ingest.SourceMetadataLookup) ([]eventRecord, error) {
	if !guardedNearMatchEnabledForEventSource(sourceMetadata, event.SourceName) {
		return nil, nil
	}

	material, ok, err := exactIdentityMaterialForEvent(event)
	if err != nil || !ok {
		return nil, err
	}

	window := guardedNearMatchWindowForEventSource(sourceMetadata, event.SourceName)
	records, err := loadLiveEventRecordsByVenueAndStartWindowTx(ctx, q, material.venueSlug, material.start.Add(-window), material.start.Add(window))
	if err != nil {
		return nil, err
	}

	var matches []eventRecord
	for _, record := range records {
		if nearTitleMatches(material.venueSlug, event.Name, record.Event.Name) {
			matches = append(matches, record)
		}
	}
	return matches, nil
}

func supportingNearTitleGuardMatchesForEvidenceTx(ctx context.Context, q queryer, event domain.Event, evidence seedstore.EventReviewClusterEvidenceSummary, sourceMetadata ingest.SourceMetadataLookup) ([]eventRecord, error) {
	return supportingNearTitleGuardMatchesForEvidenceFingerprintTx(ctx, q, event, evidence.EvidenceFingerprint, evidence.EventID, sourceMetadata)
}

func supportingNearTitleGuardMatchesForEvidenceFingerprintTx(ctx context.Context, q queryer, event domain.Event, evidenceFingerprint string, eventID *int64, sourceMetadata ingest.SourceMetadataLookup) ([]eventRecord, error) {
	matches, err := supportingNearTitleGuardMatchesTx(ctx, q, event, sourceMetadata)
	if err != nil || len(matches) == 0 {
		return matches, err
	}
	filtered := make([]eventRecord, 0, len(matches))
	evidenceFingerprint = strings.TrimSpace(evidenceFingerprint)
	evidenceKey := ""
	if evidenceFingerprint != "" {
		evidenceKey = eventReviewSeparationEndpointKeyEvidence(evidenceFingerprint)
	}
	for _, match := range matches {
		if evidenceKey != "" {
			separated, err := hasActiveEventReviewSeparationBetweenKeysTx(ctx, q, seedstore.EventReviewSeparationEventEndpointKey(match.ID), evidenceKey)
			if err != nil {
				return nil, err
			}
			if separated {
				continue
			}
		}
		if eventID != nil {
			separated, err := hasActiveEventReviewSeparationBetweenKeysTx(ctx, q, seedstore.EventReviewSeparationEventEndpointKey(match.ID), seedstore.EventReviewSeparationEventEndpointKey(*eventID))
			if err != nil {
				return nil, err
			}
			if separated {
				continue
			}
		}
		filtered = append(filtered, match)
	}
	return filtered, nil
}

func hasActiveEventReviewSeparationBetweenKeysTx(ctx context.Context, q queryer, a, b string) (bool, error) {
	a = strings.TrimSpace(a)
	b = strings.TrimSpace(b)
	if a == "" || b == "" || a == b {
		return false, nil
	}
	return hasActiveEventReviewSeparationAmongKeysTx(ctx, q, eventReviewClusterEndpointSet{
		a: {},
		b: {},
	})
}

func nearTitleMatches(venueSlug, incomingTitle, existingTitle string) bool {
	incomingCleanKey := nearTitleCleanMatchKey(incomingTitle, venueSlug)
	existingCleanKey := nearTitleCleanMatchKey(existingTitle, venueSlug)
	if incomingCleanKey != "" && incomingCleanKey == existingCleanKey {
		return true
	}

	incomingVariantKey := nearTitleVariantMatchKey(incomingTitle, venueSlug)
	existingVariantKey := nearTitleVariantMatchKey(existingTitle, venueSlug)
	if nearTitleHeuristicKeyUsable(incomingVariantKey) && incomingVariantKey == existingVariantKey {
		return true
	}

	incomingHeadlinerKey := nearTitleHeadlinerMatchKey(incomingTitle, venueSlug)
	existingHeadlinerKey := nearTitleHeadlinerMatchKey(existingTitle, venueSlug)
	return nearTitleHeuristicKeyUsable(incomingHeadlinerKey) && incomingHeadlinerKey == existingHeadlinerKey
}

func nearTitleCleanMatchKey(title, venueSlug string) string {
	return strings.TrimSpace(eventidentity.NormalizeCleanTitle(ingest.CleanEventTitleForVenue(title, venueSlug)))
}

func nearTitleVariantMatchKey(title, venueSlug string) string {
	return nearTitleAggressiveMatchKey(ingest.CleanEventTitleForVenue(title, venueSlug))
}

func nearTitleHeadlinerMatchKey(title, venueSlug string) string {
	return nearTitleAggressiveMatchKey(nearTitleHeadlinerPrefix(ingest.CleanEventTitleForVenue(title, venueSlug)))
}

func nearTitleAggressiveMatchKey(title string) string {
	title = strings.TrimSpace(title)
	if title == "" {
		return ""
	}

	var builder strings.Builder
	builder.Grow(len(title))
	lastSeparator := false
	for _, r := range title {
		r = unicode.ToLower(r)
		if unicode.IsLetter(r) || unicode.IsNumber(r) {
			builder.WriteRune(r)
			lastSeparator = false
			continue
		}
		if builder.Len() == 0 || lastSeparator {
			continue
		}
		builder.WriteByte('-')
		lastSeparator = true
	}
	return strings.Trim(builder.String(), "-")
}

func nearTitleHeadlinerPrefix(title string) string {
	title = strings.TrimSpace(title)
	if title == "" {
		return ""
	}

	runes := []rune(strings.ToLower(title))
	best := len(runes)
	for i, r := range runes {
		switch r {
		case '&', '+', '/':
			if i < best {
				best = i
			}
		}
	}
	for _, marker := range []string{"with", "featuring", "feat", "ft", "plus", "vs"} {
		if idx := nearTitleWordMarkerIndex(runes, marker); idx >= 0 && idx < best {
			best = idx
		}
	}
	if best == len(runes) {
		return title
	}
	return strings.TrimSpace(string(runes[:best]))
}

func nearTitleWordMarkerIndex(runes []rune, marker string) int {
	markerRunes := []rune(marker)
	if len(markerRunes) == 0 || len(markerRunes) > len(runes) {
		return -1
	}
	for i := 0; i+len(markerRunes) <= len(runes); i++ {
		if i > 0 && nearTitleIsWordRune(runes[i-1]) {
			continue
		}
		after := i + len(markerRunes)
		if after < len(runes) && nearTitleIsWordRune(runes[after]) {
			continue
		}
		matched := true
		for offset, r := range markerRunes {
			if runes[i+offset] != r {
				matched = false
				break
			}
		}
		if matched {
			return i
		}
	}
	return -1
}

func nearTitleHeuristicKeyUsable(key string) bool {
	alnum := 0
	for _, r := range key {
		if !nearTitleIsWordRune(r) {
			continue
		}
		alnum++
		if alnum >= 2 {
			return true
		}
	}
	return false
}

func nearTitleIsWordRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsNumber(r)
}
