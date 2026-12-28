package sqlite

import (
	"strings"

	"sheffield-live/internal/ingest"
	"sheffield-live/internal/review"
)

type reviewSourceIdentityContext struct {
	SourceName            string
	SourceURL             string
	Identities            ingest.SourceIdentitySet
	PrimaryObservationKey string
	CandidateProvenance   string
	Entrypoint            string
}

type reviewSourceIdentityMode int

const (
	reviewSourceIdentitySupporting reviewSourceIdentityMode = iota
	reviewSourceIdentityAuthoritative
)

func reviewSourceIdentityContextForCandidateInput(mode reviewSourceIdentityMode, sourceName, sourceURL, authoritativeSourceName, authoritativeSourceURL, authoritativeSourceEventKey string, candidate review.CandidateInput, entrypoint string) reviewSourceIdentityContext {
	ctx := reviewSourceIdentityContext{
		CandidateProvenance: strings.TrimSpace(candidate.Provenance),
		Entrypoint:          strings.TrimSpace(entrypoint),
	}
	switch mode {
	case reviewSourceIdentityAuthoritative:
		ctx.SourceName = firstNonEmptyReviewString(authoritativeSourceName, sourceName, candidate.SourceName)
		ctx.SourceURL = firstNonEmptyReviewString(authoritativeSourceURL, sourceURL, candidate.SourceURL)
	default:
		ctx.SourceName = firstNonEmptyReviewString(candidate.SourceName, sourceName)
		ctx.SourceURL = firstNonEmptyReviewString(candidate.SourceURL, sourceURL)
	}
	ctx.Identities = reviewCandidateInputSourceIdentities(mode, ctx.SourceURL, authoritativeSourceEventKey, candidate)
	ctx.PrimaryObservationKey = ctx.Identities.PrimaryKey()
	return ctx
}

func reviewCandidateInputSourceIdentities(mode reviewSourceIdentityMode, sourceURL, authoritativeSourceEventKey string, candidate review.CandidateInput) ingest.SourceIdentitySet {
	identities := reviewCandidateSourceIdentities(candidate)
	if len(identities.Keys()) > 0 {
		return identities
	}
	switch mode {
	case reviewSourceIdentityAuthoritative:
		fallback := sourceIdentityInputForCandidateAuthoritativeFallback(candidate, authoritativeSourceEventKey)
		if !candidate.SourceURLSourceIdentityDisabled {
			fallback.SourceURL = strings.TrimSpace(sourceURL)
		}
		return ingest.SourceIdentities(fallback)
	default:
		if candidate.SourceURLSourceIdentityDisabled {
			return ingest.SourceIdentitySet{}
		}
		return ingest.SourceIdentities(ingest.SourceIdentityInput{SourceURL: strings.TrimSpace(sourceURL)})
	}
}

func sourceIdentityInputForCandidateAuthoritativeFallback(candidate review.CandidateInput, authoritativeSourceEventKey string) ingest.SourceIdentityInput {
	input := sourceIdentityInputForKey(authoritativeSourceEventKey)
	if candidate.ExternalIDSourceIdentityDisabled {
		input.ExternalID = ""
	}
	if candidate.SourceURLSourceIdentityDisabled {
		input.SourceURL = ""
	}
	if candidate.CalendarURLSourceIdentityDisabled {
		input.CalendarURL = ""
	}
	return input
}

func reviewCandidateAuthoritativeSourceEventKey(candidate review.CandidateInput, authoritativeSourceEventKey string) string {
	return ingest.SourceIdentities(sourceIdentityInputForCandidateAuthoritativeFallback(candidate, authoritativeSourceEventKey)).PrimaryKey()
}

func firstNonEmptyReviewString(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
