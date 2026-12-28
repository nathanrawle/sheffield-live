package sqlite

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"testing"
	"time"

	"sheffield-live/internal/domain"
	seedstore "sheffield-live/internal/store"
)

func TestEventReviewClusterStagingKeyMigrationFoundation(t *testing.T) {
	_, db := openEventReviewSchemaStore(t)
	defer db.Close()

	var indexSQL string
	if err := db.QueryRow(`
		SELECT sql
		FROM sqlite_master
		WHERE type = 'index'
			AND name = ?
	`, "idx_event_review_clusters_staging_key_version").Scan(&indexSQL); err != nil {
		t.Fatalf("lookup staging key index: %v", err)
	}
	if !strings.Contains(indexSQL, "UNIQUE INDEX") || !strings.Contains(indexSQL, "WHERE staging_key IS NOT NULL") {
		t.Fatalf("index SQL = %q, want unique partial index on staging_key", indexSQL)
	}
}

func TestEventReviewClusterStagingKeyTriggersRejectInvalidPairsAndImmutability(t *testing.T) {
	_, db := openEventReviewSchemaStore(t)
	defer db.Close()

	if _, err := insertEventReviewClusterWithStagingKey(db, string(seedstore.EventReviewClusterStatusOpen), nil, 1, nil, nil, nil, "", ""); err == nil || !strings.Contains(err.Error(), "invalid event review cluster staging key") {
		t.Fatalf("insert null staging key with version error = %v, want staging key trigger", err)
	}
	if _, err := insertEventReviewClusterWithStagingKey(db, string(seedstore.EventReviewClusterStatusOpen), strPtr(" repair-key "), 1, nil, nil, nil, "", ""); err == nil || !strings.Contains(err.Error(), "invalid event review cluster staging key") {
		t.Fatalf("insert untrimmed staging key error = %v, want staging key trigger", err)
	}

	clusterID := insertEventReviewClusterWithStagingKeyOK(t, db, string(seedstore.EventReviewClusterStatusOpen), strPtr("repair-key"), 1, nil, nil, nil, "", "")
	if _, err := db.Exec(`
		UPDATE event_review_clusters
		SET staging_key_version = ?
		WHERE id = ?
	`, 2, clusterID); err == nil || !strings.Contains(err.Error(), "immutable") {
		t.Fatalf("update staging key version error = %v, want immutable trigger", err)
	}
	if _, err := db.Exec(`
		UPDATE event_review_clusters
		SET staging_key = ?
		WHERE id = ?
	`, "repair-key-v2", clusterID); err == nil || !strings.Contains(err.Error(), "immutable") {
		t.Fatalf("update staging key error = %v, want immutable trigger", err)
	}
}

func repairClusterVersion(t *testing.T, db *sql.DB, id int64) int {
	t.Helper()
	var version int
	if err := db.QueryRow("SELECT version FROM event_review_clusters WHERE id = ?", id).Scan(&version); err != nil {
		t.Fatal(err)
	}
	return version
}

func activeRepairEvidenceIDs(t *testing.T, db *sql.DB, runID, clusterID int64) []int64 {
	t.Helper()
	rows, err := db.Query(`
		SELECT evidence_id
		FROM repair_run_event_review_evidence
		JOIN event_review_cluster_evidence USING (cluster_id, evidence_id)
		WHERE repair_run_id = ? AND cluster_id = ? AND active = 1
		ORDER BY evidence_id
	`, runID, clusterID)
	if err != nil {
		t.Fatalf("query active repair evidence: %v", err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan repair evidence ID: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read repair evidence: %v", err)
	}
	return ids
}

func TestStageRepairEventReviewClusterCreatesReusesAndKeepsReviewGroupsEmpty(t *testing.T) {
	ctx := context.Background()
	st, db := openEventReviewSchemaStore(t)
	defer db.Close()
	defer func() {
		if err := st.Close(); err != nil {
			t.Fatalf("close store: %v", err)
		}
	}()

	sourceID := insertStoreTestSource(t, db)
	runID := int64(71)
	insertRepairRunFixture(t, db, runID)
	firstEventID := lookupOrInsertTestEvent(t, db, "repair-cluster-first-action")
	secondEventID := lookupOrInsertTestEvent(t, db, "repair-cluster-second-action")

	input := seedstore.StageRepairEventReviewClusterInput{
		RepairRunID:       runID,
		StagingKey:        "repair-cluster-key",
		StagingKeyVersion: 1,
		ConflictType:      "duplicate_event",
		ConflictReason:    "same title and start time",
		CanonicalEventID:  int64Ptr(firstEventID),
		Evidence: []seedstore.StageRepairEventReviewEvidenceInput{
			{
				SourceID:            sourceID,
				SourceName:          "Fixture source",
				SourceURL:           "https://example.test/repair-a",
				SourceAuthority:     seedstore.SourceAuthoritySupporting,
				EventID:             int64Ptr(firstEventID),
				EvidenceFingerprint: "repair-evidence-a",
				Payload:             `{"payload":"a"}`,
				SourceIdentityKeys:  []string{"repair-source-a", "repair-source-a"},
				ExactIdentityKeys:   []string{"repair-exact-a"},
			},
			{
				SourceID:            sourceID,
				SourceName:          "Fixture source",
				SourceURL:           "https://example.test/repair-b",
				SourceAuthority:     seedstore.SourceAuthoritySupporting,
				EventID:             int64Ptr(secondEventID),
				EvidenceFingerprint: "repair-evidence-b",
				Payload:             `{"payload":"b"}`,
				SourceIdentityKeys:  []string{"repair-source-b"},
				ExactIdentityKeys:   []string{"repair-exact-b"},
			},
		},
		CanonicalChoices: []seedstore.EventReviewChoiceInput{
			{FieldName: "canonical_title", ChoiceKind: seedstore.EventReviewChoiceKindManual, Value: "Canonical Title"},
			{FieldName: "canonical_reason", ChoiceKind: seedstore.EventReviewChoiceKindManual, Value: "Preferred canonical"},
		},
		DraftChoices: []seedstore.EventReviewChoiceInput{
			{FieldName: "draft_title", ChoiceKind: seedstore.EventReviewChoiceKindManual, Value: "Draft Title"},
			{FieldName: "draft_reason", ChoiceKind: seedstore.EventReviewChoiceKindManual, Value: "Needs cleanup"},
		},
		LiveActions: []seedstore.EventReviewLiveActionInput{
			{EventID: firstEventID, Action: seedstore.EventReviewLiveActionKindWithholdDuplicate, Reason: "withhold duplicate"},
			{EventID: secondEventID, Action: seedstore.EventReviewLiveActionKindKeepSeparate, Reason: "keep separate"},
		},
	}

	first, err := st.StageRepairEventReviewCluster(ctx, input)
	if err != nil {
		t.Fatalf("stage repair cluster: %v", err)
	}
	if !first.Created || first.TerminalReused {
		t.Fatalf("first result = %#v, want created open cluster", first)
	}
	if first.Status != seedstore.EventReviewClusterStatusOpen {
		t.Fatalf("status = %q, want open", first.Status)
	}
	firstIDs := activeRepairEvidenceIDs(t, db, runID, first.ClusterID)
	if len(firstIDs) != 2 {
		t.Fatalf("active repair evidence IDs = %v, want two", firstIDs)
	}

	var stagingKey string
	var stagingKeyVersion, version int
	var canonicalEventID sql.NullInt64
	var conflictType, conflictReason string
	if err := db.QueryRow(`
		SELECT staging_key, staging_key_version, version, canonical_event_id, conflict_type, conflict_reason
		FROM event_review_clusters
		WHERE id = ?
	`, first.ClusterID).Scan(&stagingKey, &stagingKeyVersion, &version, &canonicalEventID, &conflictType, &conflictReason); err != nil {
		t.Fatalf("load repair cluster: %v", err)
	}
	if version != 1 {
		t.Fatalf("initial repair cluster version = %d, want 1", version)
	}
	if stagingKey != input.StagingKey || stagingKeyVersion != input.StagingKeyVersion {
		t.Fatalf("staging key = (%q, %d), want (%q, %d)", stagingKey, stagingKeyVersion, input.StagingKey, input.StagingKeyVersion)
	}
	if !canonicalEventID.Valid || canonicalEventID.Int64 != firstEventID {
		t.Fatalf("canonical event id = %#v, want %d", canonicalEventID, firstEventID)
	}
	if conflictType != input.ConflictType || conflictReason != input.ConflictReason {
		t.Fatalf("metadata = (%q, %q), want (%q, %q)", conflictType, conflictReason, input.ConflictType, input.ConflictReason)
	}

	assertRowCounts := func(stage string) {
		t.Helper()
		for _, check := range []struct {
			table string
			want  int
		}{
			{"event_review_evidence", 2},
			{"event_review_identity_keys", 4},
			{"event_review_evidence_identity_keys", 4},
			{"event_review_cluster_identity_keys", 4},
			{"event_review_canonical_choices", 2},
			{"event_review_draft_choices", 2},
			{"event_review_live_actions", 2},
			{"review_groups", 0},
		} {
			if got := mustCount(t, db, check.table); got != check.want {
				t.Fatalf("%s: %s rows = %d, want %d", stage, check.table, got, check.want)
			}
		}
	}
	assertRowCounts("after creation")
	if got := repairRunLinkCount(t, db, runID, first.ClusterID); got != 1 {
		t.Fatalf("repair run cluster links = %d, want 1", got)
	}

	input.LiveActions[0], input.LiveActions[1] = input.LiveActions[1], input.LiveActions[0]
	second, err := st.StageRepairEventReviewCluster(ctx, input)
	if err != nil {
		t.Fatalf("stage repair cluster again: %v", err)
	}
	if second.ClusterID != first.ClusterID {
		t.Fatalf("cluster id = %d, want %d", second.ClusterID, first.ClusterID)
	}
	if v := repairClusterVersion(t, db, second.ClusterID); v != version {
		t.Fatalf("unchanged repair version = %d, want %d", v, version)
	}
	if second.Created || second.TerminalReused {
		t.Fatalf("second result = %#v, want reused open cluster", second)
	}
	if got := activeRepairEvidenceIDs(t, db, runID, second.ClusterID); !slices.Equal(got, firstIDs) {
		t.Fatalf("active repair evidence IDs after reuse = %v, want %v", got, firstIDs)
	}
	assertRowCounts("after reuse")
	if got := repairRunLinkCount(t, db, runID, first.ClusterID); got != 1 {
		t.Fatalf("repair run cluster links after reuse = %d, want 1", got)
	}

	input.DraftChoices[0].Value = "Updated draft"
	edited, err := st.StageRepairEventReviewCluster(ctx, input)
	if err != nil || repairClusterVersion(t, db, edited.ClusterID) != version+1 {
		t.Fatalf("draft edit version = %d, want %d, err = %v", repairClusterVersion(t, db, edited.ClusterID), version+1, err)
	}
	input.LiveActions = input.LiveActions[:1]
	removed, err := st.StageRepairEventReviewCluster(ctx, input)
	if err != nil || repairClusterVersion(t, db, removed.ClusterID) != version+2 {
		t.Fatalf("action removal version = %d, want %d, err = %v", repairClusterVersion(t, db, removed.ClusterID), version+2, err)
	}
}

func TestStageRepairEventReviewClusterRejectsStaleResolutionAfterActionSwap(t *testing.T) {
	ctx := context.Background()
	st, db := openEventReviewSchemaStore(t)
	defer db.Close()

	insertRepairRunFixture(t, db, 71)
	a := lookupOrInsertTestEvent(t, db, "duplicate-a")
	b := lookupOrInsertTestEvent(t, db, "duplicate-b")
	stage := func(keep, withhold int64) seedstore.StageRepairEventReviewClusterResult {
		t.Helper()
		result, err := st.StageRepairEventReviewCluster(ctx, seedstore.StageRepairEventReviewClusterInput{
			RepairRunID:       71,
			StagingKey:        "same-pair",
			StagingKeyVersion: 1,
			ConflictType:      "historical_duplicate",
			ConflictReason:    "historical duplicate review",
			CanonicalEventID:  &keep,
			LiveActions: []seedstore.EventReviewLiveActionInput{
				{EventID: keep, Action: seedstore.EventReviewLiveActionKindKeepSeparate},
				{EventID: withhold, Action: seedstore.EventReviewLiveActionKindWithholdDuplicate},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}

	first := stage(a, b)
	firstVersion := repairClusterVersion(t, db, first.ClusterID)
	submission := seedstore.EventReviewResolutionInput{ClusterID: first.ClusterID, ExpectedVersion: firstVersion}
	swapped := stage(b, a)
	if swapped.ClusterID != first.ClusterID {
		t.Fatalf("restaged cluster = %d, want %d", swapped.ClusterID, first.ClusterID)
	}
	if err := st.ResolveEventReviewCluster(ctx, submission); err == nil || !strings.Contains(err.Error(), "has version") {
		t.Fatalf("stale resolution error = %v, want version mismatch", err)
	}
	for _, slug := range []string{"duplicate-a", "duplicate-b"} {
		state, _, _, _ := mustLoadHistoricalDuplicateEventWithholdState(t, db, slug)
		if state != string(domain.PublicationStateReviewed) {
			t.Fatalf("%s after stale resolution = %s, want reviewed", slug, state)
		}
	}

	detail, ok, err := st.LoadEventReviewCluster(ctx, first.ClusterID)
	if err != nil || !ok {
		t.Fatalf("reload review: ok=%v err=%v", ok, err)
	}
	if detail.Summary.Version != firstVersion+1 || repairClusterVersion(t, db, swapped.ClusterID) != detail.Summary.Version {
		t.Fatalf("versions before=%d restaged=%d reloaded=%d", firstVersion, repairClusterVersion(t, db, swapped.ClusterID), detail.Summary.Version)
	}
	submission.ExpectedVersion = detail.Summary.Version
	if err := st.ResolveEventReviewCluster(ctx, submission); err != nil {
		t.Fatalf("fresh resolution: %v", err)
	}
	stateA, canonical, _, _ := mustLoadHistoricalDuplicateEventWithholdState(t, db, "duplicate-a")
	stateB, _, _, _ := mustLoadHistoricalDuplicateEventWithholdState(t, db, "duplicate-b")
	if stateA != string(domain.PublicationStateWithheld) || !canonical.Valid || canonical.Int64 != b || stateB != string(domain.PublicationStateReviewed) {
		t.Fatalf("got A=%s canonical=%v B=%s, want A withheld in favour of B", stateA, canonical, stateB)
	}
}

func TestStageRepairEventReviewClusterRestageReplacesOmittedRows(t *testing.T) {
	ctx := context.Background()
	st, db := openEventReviewSchemaStore(t)
	defer db.Close()
	defer func() {
		if err := st.Close(); err != nil {
			t.Fatalf("close store: %v", err)
		}
	}()

	sourceID := insertStoreTestSource(t, db)
	runID := int64(72)
	insertRepairRunFixture(t, db, runID)
	firstEventID := lookupOrInsertTestEvent(t, db, "repair-restage-first")
	secondEventID := lookupOrInsertTestEvent(t, db, "repair-restage-second")

	first, err := st.StageRepairEventReviewCluster(ctx, seedstore.StageRepairEventReviewClusterInput{
		RepairRunID:       runID,
		StagingKey:        "repair-restage-key",
		StagingKeyVersion: 1,
		ConflictType:      "duplicate_event",
		ConflictReason:    "first pass",
		Evidence: []seedstore.StageRepairEventReviewEvidenceInput{
			{
				SourceID:            sourceID,
				SourceName:          "Fixture source",
				SourceURL:           "https://example.test/restage-a",
				SourceAuthority:     seedstore.SourceAuthoritySupporting,
				EventID:             int64Ptr(firstEventID),
				EvidenceFingerprint: "restage-shared-fingerprint",
				Payload:             `{"payload":"a"}`,
				SourceIdentityKeys:  []string{"restage-source-a"},
				ExactIdentityKeys:   []string{"restage-exact-a"},
			},
		},
		CanonicalChoices: []seedstore.EventReviewChoiceInput{
			{FieldName: "canonical_title", ChoiceKind: seedstore.EventReviewChoiceKindManual, Value: "Canonical A"},
		},
		DraftChoices: []seedstore.EventReviewChoiceInput{
			{FieldName: "draft_title", ChoiceKind: seedstore.EventReviewChoiceKindManual, Value: "Draft A"},
		},
		LiveActions: []seedstore.EventReviewLiveActionInput{
			{EventID: firstEventID, Action: seedstore.EventReviewLiveActionKindWithholdDuplicate, Reason: "withhold A"},
		},
	})
	if err != nil {
		t.Fatalf("stage first repair cluster: %v", err)
	}

	second, err := st.StageRepairEventReviewCluster(ctx, seedstore.StageRepairEventReviewClusterInput{
		RepairRunID:       runID,
		StagingKey:        "repair-restage-key",
		StagingKeyVersion: 1,
		ConflictType:      "duplicate_event",
		ConflictReason:    "second pass",
		Evidence: []seedstore.StageRepairEventReviewEvidenceInput{
			{
				SourceID:            sourceID,
				SourceName:          "Fixture source",
				SourceURL:           "https://example.test/restage-b",
				SourceAuthority:     seedstore.SourceAuthoritySupporting,
				EventID:             int64Ptr(secondEventID),
				EvidenceFingerprint: "restage-shared-fingerprint",
				Payload:             `{"payload":"b"}`,
				SourceIdentityKeys:  []string{"restage-source-b"},
				ExactIdentityKeys:   []string{"restage-exact-b"},
			},
		},
	})
	if err != nil {
		t.Fatalf("stage second repair cluster: %v", err)
	}
	if second.ClusterID != first.ClusterID {
		t.Fatalf("cluster id = %d, want %d", second.ClusterID, first.ClusterID)
	}

	var activeEvidenceCount int
	if err := db.QueryRow(`
		SELECT COUNT(*)
		FROM event_review_cluster_evidence
		WHERE cluster_id = ?
			AND active = 1
	`, first.ClusterID).Scan(&activeEvidenceCount); err != nil {
		t.Fatalf("count active evidence links: %v", err)
	}
	if activeEvidenceCount != 1 {
		t.Fatalf("active evidence links = %d, want 1", activeEvidenceCount)
	}
	if got := mustCount(t, db, "event_review_evidence"); got != 2 {
		t.Fatalf("event_review_evidence rows = %d, want 2", got)
	}
	var activeEvidenceFingerprint string
	if err := db.QueryRow(`
		SELECT e.evidence_fingerprint
		FROM event_review_cluster_evidence ce
		JOIN event_review_evidence e ON e.id = ce.evidence_id
		WHERE ce.cluster_id = ?
			AND ce.active = 1
	`, first.ClusterID).Scan(&activeEvidenceFingerprint); err != nil {
		t.Fatalf("load active evidence fingerprint: %v", err)
	}
	if activeEvidenceFingerprint == "restage-shared-fingerprint" {
		t.Fatal("active evidence fingerprint should be version-scoped, got original fingerprint")
	}

	var activeIdentityCount int
	if err := db.QueryRow(`
		SELECT COUNT(*)
		FROM event_review_cluster_identity_keys
		WHERE cluster_id = ?
			AND active = 1
	`, first.ClusterID).Scan(&activeIdentityCount); err != nil {
		t.Fatalf("count active identity links: %v", err)
	}
	if activeIdentityCount != 2 {
		t.Fatalf("active identity links = %d, want 2", activeIdentityCount)
	}

	if got := mustCount(t, db, "event_review_canonical_choices"); got != 0 {
		t.Fatalf("canonical choices rows = %d, want 0", got)
	}
	if got := mustCount(t, db, "event_review_draft_choices"); got != 0 {
		t.Fatalf("draft choices rows = %d, want 0", got)
	}
	if got := mustCount(t, db, "event_review_live_actions"); got != 0 {
		t.Fatalf("live actions rows = %d, want 0", got)
	}

	if got := mustCount(t, db, "review_groups"); got != 0 {
		t.Fatalf("review_groups rows = %d, want 0", got)
	}
}

func TestStageRepairEventReviewClusterSameKeyDifferentVersionCreatesDistinctCluster(t *testing.T) {
	ctx := context.Background()
	st, db := openEventReviewSchemaStore(t)
	defer db.Close()
	defer func() {
		if err := st.Close(); err != nil {
			t.Fatalf("close store: %v", err)
		}
	}()

	sourceID := insertStoreTestSource(t, db)
	runOne := int64(81)
	runTwo := int64(82)
	insertRepairRunFixture(t, db, runOne)
	insertRepairRunFixture(t, db, runTwo)

	input := seedstore.StageRepairEventReviewClusterInput{
		StagingKey:     "repair-cluster-key",
		ConflictType:   "duplicate_event",
		ConflictReason: "same start time",
		Evidence: []seedstore.StageRepairEventReviewEvidenceInput{
			{
				SourceID:            sourceID,
				EvidenceFingerprint: "repair-version-a",
			},
		},
	}

	firstInput := input
	firstInput.RepairRunID = runOne
	firstInput.StagingKeyVersion = 1
	first, err := st.StageRepairEventReviewCluster(ctx, firstInput)
	if err != nil {
		t.Fatalf("stage version 1 cluster: %v", err)
	}
	secondInput := input
	secondInput.RepairRunID = runTwo
	secondInput.StagingKeyVersion = 2
	second, err := st.StageRepairEventReviewCluster(ctx, secondInput)
	if err != nil {
		t.Fatalf("stage version 2 cluster: %v", err)
	}

	if first.ClusterID == second.ClusterID {
		t.Fatalf("cluster ids matched: %d", first.ClusterID)
	}
	if got, want := mustCount(t, db, "event_review_clusters"), 2; got != want {
		t.Fatalf("event_review_clusters rows = %d, want %d", got, want)
	}
	if got := mustCount(t, db, "event_review_evidence"); got != 2 {
		t.Fatalf("event_review_evidence rows = %d, want 2", got)
	}
	var activeClusterEvidenceCount int
	if err := db.QueryRow(`
		SELECT COUNT(*)
		FROM event_review_cluster_evidence
		WHERE cluster_id IN (?, ?)
			AND active = 1
	`, first.ClusterID, second.ClusterID).Scan(&activeClusterEvidenceCount); err != nil {
		t.Fatalf("count active cluster evidence rows: %v", err)
	}
	if activeClusterEvidenceCount != 2 {
		t.Fatalf("active cluster evidence rows = %d, want 2", activeClusterEvidenceCount)
	}
}

func TestStageRepairEventReviewClusterTerminalExactReuseLinksTerminalCluster(t *testing.T) {
	ctx := context.Background()
	st, db := openEventReviewSchemaStore(t)
	defer db.Close()
	defer func() {
		if err := st.Close(); err != nil {
			t.Fatalf("close store: %v", err)
		}
	}()

	sourceID := insertStoreTestSource(t, db)
	runID := int64(90)
	insertRepairRunFixture(t, db, runID)
	eventID := lookupOrInsertTestEvent(t, db, "repair-terminal-exact")

	for _, status := range []seedstore.EventReviewClusterStatus{
		seedstore.EventReviewClusterStatusResolved,
		seedstore.EventReviewClusterStatusDiscarded,
		seedstore.EventReviewClusterStatusSuperseded,
	} {
		t.Run(string(status), func(t *testing.T) {
			terminalKey := "repair-terminal-exact-" + string(status)
			repairKey := terminalKey + "-repair"
			var supersededBy *int64
			if status == seedstore.EventReviewClusterStatusSuperseded {
				targetClusterID := insertEventReviewClusterWithStagingKeyOK(t, db, string(seedstore.EventReviewClusterStatusOpen), strPtr(terminalKey+"-target"), 1, nil, nil, nil, "seed-target", "seed target")
				supersededBy = int64Ptr(targetClusterID)
			}
			clusterID := insertEventReviewClusterWithStagingKeyOK(t, db, string(status), strPtr(terminalKey), 1, supersededBy, nil, int64Ptr(eventID), "seed-conflict-type", "seed conflict reason")
			discardReason := ""
			if status == seedstore.EventReviewClusterStatusDiscarded {
				discardReason = "terminal discard reason"
			}
			insertEventReviewResolutionOK(t, db, clusterID, seedstore.EventReviewResolutionStatus(status), `{"cluster":"terminal"}`, discardReason)
			repairInputFingerprint := "terminal-exact-" + string(status)
			repairFingerprint := repairEventReviewEvidenceFingerprint(repairKey, 1, seedstore.StageRepairEventReviewEvidenceInput{
				SourceID:            sourceID,
				SourceName:          "Terminal exact source",
				SourceURL:           "https://example.test/exact",
				SourceAuthority:     seedstore.SourceAuthoritySupporting,
				EventID:             int64Ptr(eventID),
				EvidenceFingerprint: repairInputFingerprint,
			})
			evidenceID := insertEventReviewEvidenceOK(t, db, sourceID, int64Ptr(eventID), repairFingerprint, `{"payload":"seed"}`)
			if _, err := insertEventReviewClusterEvidence(t, db, clusterID, evidenceID, true, time.Date(2026, time.May, 15, 12, 0, 0, 0, time.UTC), nil, "seed evidence"); err != nil {
				t.Fatalf("insert terminal cluster evidence: %v", err)
			}
			identityKeyID := insertEventReviewIdentityKeyOK(t, db, "terminal-exact-identity-"+string(status), seedstore.EventReviewIdentityKeyKindExact, "terminal-exact-identity-"+string(status))
			if _, err := insertEventReviewClusterIdentityKey(t, db, clusterID, identityKeyID, true, time.Date(2026, time.May, 15, 12, 5, 0, 0, time.UTC), nil); err != nil {
				t.Fatalf("insert terminal cluster identity key: %v", err)
			}
			if _, err := insertEventReviewEvidenceIdentityKey(t, db, evidenceID, identityKeyID, nil, seedstore.EventReviewEvidenceIdentityKeyRoleExact); err != nil {
				t.Fatalf("insert terminal evidence identity key: %v", err)
			}
			repairClusterID := insertEventReviewClusterWithStagingKeyOK(t, db, string(seedstore.EventReviewClusterStatusOpen), strPtr(repairKey), 1, nil, nil, nil, "repair-seed-conflict-type", "repair-seed conflict reason")

			beforeClusters := mustCount(t, db, "event_review_clusters")
			beforeEvidence := mustCount(t, db, "event_review_evidence")

			result, err := st.StageRepairEventReviewCluster(ctx, seedstore.StageRepairEventReviewClusterInput{
				RepairRunID:       runID,
				StagingKey:        repairKey,
				StagingKeyVersion: 1,
				ConflictType:      "new-conflict-type",
				ConflictReason:    "new conflict reason",
				CanonicalEventID:  int64Ptr(eventID),
				Evidence: []seedstore.StageRepairEventReviewEvidenceInput{
					{
						SourceID:            sourceID,
						SourceName:          "Terminal exact source",
						SourceURL:           "https://example.test/exact",
						SourceAuthority:     seedstore.SourceAuthoritySupporting,
						EventID:             int64Ptr(eventID),
						EvidenceFingerprint: repairInputFingerprint,
						Payload:             `{"payload":"seed"}`,
						ExactIdentityKeys:   []string{"terminal-exact-identity-" + string(status)},
					},
				},
			})
			if err != nil {
				t.Fatalf("stage terminal exact cluster: %v", err)
			}
			if !result.TerminalReused || result.Created {
				t.Fatalf("terminal exact result = %#v, want terminal reuse only", result)
			}
			if result.ClusterID != clusterID {
				t.Fatalf("result cluster id = %d, want terminal cluster %d", result.ClusterID, clusterID)
			}
			if got := activeRepairEvidenceIDs(t, db, runID, clusterID); len(got) != 1 || got[0] != evidenceID {
				t.Fatalf("terminal repair evidence IDs = %v, want [%d]", got, evidenceID)
			}
			if got := mustCount(t, db, "event_review_clusters"); got != beforeClusters {
				t.Fatalf("event_review_clusters rows = %d, want %d", got, beforeClusters)
			}
			if got := mustCount(t, db, "event_review_evidence"); got != beforeEvidence {
				t.Fatalf("event_review_evidence rows = %d, want %d", got, beforeEvidence)
			}
			if got := repairRunLinkCount(t, db, runID, result.ClusterID); got != 1 {
				t.Fatalf("repair run cluster links = %d, want 1", got)
			}
			if got := repairRunLinkCount(t, db, runID, repairClusterID); got != 0 {
				t.Fatalf("repair staging cluster links = %d, want 0", got)
			}
		})
	}
}

func TestStageRepairEventReviewClusterTerminalSuccessorLinksSuccessorCluster(t *testing.T) {
	ctx := context.Background()
	st, db := openEventReviewSchemaStore(t)
	defer db.Close()
	defer func() {
		if err := st.Close(); err != nil {
			t.Fatalf("close store: %v", err)
		}
	}()

	sourceID := insertStoreTestSource(t, db)
	runID := int64(91)
	insertRepairRunFixture(t, db, runID)
	firstEventID := lookupOrInsertTestEvent(t, db, "repair-terminal-first")
	secondEventID := lookupOrInsertTestEvent(t, db, "repair-terminal-second")

	for _, status := range []seedstore.EventReviewClusterStatus{
		seedstore.EventReviewClusterStatusResolved,
		seedstore.EventReviewClusterStatusDiscarded,
		seedstore.EventReviewClusterStatusSuperseded,
	} {
		t.Run(string(status), func(t *testing.T) {
			clusterKey := "repair-terminal-successor-" + string(status)
			repairKey := clusterKey + "-repair"
			var supersededBy *int64
			if status == seedstore.EventReviewClusterStatusSuperseded {
				targetClusterID := insertEventReviewClusterWithStagingKeyOK(t, db, string(seedstore.EventReviewClusterStatusOpen), strPtr(clusterKey+"-target"), 1, nil, nil, nil, "seed-target", "seed target")
				supersededBy = int64Ptr(targetClusterID)
			}
			clusterID := insertEventReviewClusterWithStagingKeyOK(t, db, string(status), strPtr(clusterKey), 1, supersededBy, nil, int64Ptr(firstEventID), "seed-conflict-type", "seed conflict reason")
			discardReason := ""
			if status == seedstore.EventReviewClusterStatusDiscarded {
				discardReason = "terminal discard reason"
			}
			insertEventReviewResolutionOK(t, db, clusterID, seedstore.EventReviewResolutionStatus(status), `{"cluster":"terminal"}`, discardReason)
			repairInputFingerprint := "terminal-evidence-" + string(status)
			repairFingerprint := repairEventReviewEvidenceFingerprint(repairKey, 1, seedstore.StageRepairEventReviewEvidenceInput{
				SourceID:            sourceID,
				SourceName:          "Mutated source",
				SourceURL:           "https://example.test/mutated",
				SourceAuthority:     seedstore.SourceAuthoritySupporting,
				EventID:             int64Ptr(firstEventID),
				EvidenceFingerprint: repairInputFingerprint,
			})
			evidenceID := insertEventReviewEvidenceOK(t, db, sourceID, int64Ptr(firstEventID), repairFingerprint, `{"payload":"seed"}`)
			if _, err := insertEventReviewClusterEvidence(t, db, clusterID, evidenceID, true, time.Date(2026, time.May, 15, 12, 0, 0, 0, time.UTC), nil, "seed evidence"); err != nil {
				t.Fatalf("insert terminal cluster evidence: %v", err)
			}
			identityKeyID := insertEventReviewIdentityKeyOK(t, db, "terminal-identity-"+string(status), seedstore.EventReviewIdentityKeyKindExact, "terminal-identity-"+string(status))
			if _, err := insertEventReviewClusterIdentityKey(t, db, clusterID, identityKeyID, true, time.Date(2026, time.May, 15, 12, 5, 0, 0, time.UTC), nil); err != nil {
				t.Fatalf("insert terminal cluster identity key: %v", err)
			}
			if _, err := insertEventReviewEvidenceIdentityKey(t, db, evidenceID, identityKeyID, nil, seedstore.EventReviewEvidenceIdentityKeyRoleExact); err != nil {
				t.Fatalf("insert terminal evidence identity key: %v", err)
			}
			if _, err := insertEventReviewCanonicalChoice(t, db, clusterID, "canonical_field", seedstore.EventReviewChoiceKindManual, nil, nil, "seed canonical", time.Date(2026, time.May, 15, 12, 10, 0, 0, time.UTC)); err != nil {
				t.Fatalf("insert terminal canonical choice: %v", err)
			}
			if _, err := insertEventReviewDraftChoice(t, db, clusterID, "draft_field", seedstore.EventReviewChoiceKindManual, nil, nil, "seed draft", time.Date(2026, time.May, 15, 12, 11, 0, 0, time.UTC)); err != nil {
				t.Fatalf("insert terminal draft choice: %v", err)
			}
			if _, err := insertEventReviewLiveAction(t, db, clusterID, firstEventID, string(seedstore.EventReviewLiveActionKindWithholdDuplicate), "seed live action", time.Date(2026, time.May, 15, 12, 12, 0, 0, time.UTC)); err != nil {
				t.Fatalf("insert terminal live action: %v", err)
			}
			repairClusterID := insertEventReviewClusterWithStagingKeyOK(t, db, string(seedstore.EventReviewClusterStatusOpen), strPtr(repairKey), 1, nil, nil, nil, "repair-seed-conflict-type", "repair-seed conflict reason")

			beforeEvidence := mustCount(t, db, "event_review_evidence")
			beforeCanonicalChoices := mustCount(t, db, "event_review_canonical_choices")
			beforeDraftChoices := mustCount(t, db, "event_review_draft_choices")
			beforeLiveActions := mustCount(t, db, "event_review_live_actions")
			beforeClusterCount := mustCount(t, db, "event_review_clusters")
			beforeClusterEvidence := mustCount(t, db, "event_review_cluster_evidence")
			beforeRepairProvenance := mustCount(t, db, "repair_run_event_review_evidence")

			result, err := st.StageRepairEventReviewCluster(ctx, seedstore.StageRepairEventReviewClusterInput{
				RepairRunID:       runID,
				StagingKey:        repairKey,
				StagingKeyVersion: 1,
				ConflictType:      "new-conflict-type",
				ConflictReason:    "new conflict reason",
				CanonicalEventID:  int64Ptr(secondEventID),
				Evidence: []seedstore.StageRepairEventReviewEvidenceInput{
					{
						SourceID:            sourceID,
						SourceName:          "Mutated source",
						SourceURL:           "https://example.test/mutated",
						SourceAuthority:     seedstore.SourceAuthoritySupporting,
						EventID:             int64Ptr(firstEventID),
						EvidenceFingerprint: repairInputFingerprint,
						Payload:             `{"payload":"mutated"}`,
						ExactIdentityKeys:   []string{"terminal-identity-" + string(status)},
					},
				},
				CanonicalChoices: []seedstore.EventReviewChoiceInput{
					{FieldName: "canonical_field", ChoiceKind: seedstore.EventReviewChoiceKindManual, Value: "seed canonical"},
				},
				DraftChoices: []seedstore.EventReviewChoiceInput{
					{FieldName: "draft_field", ChoiceKind: seedstore.EventReviewChoiceKindManual, Value: "seed draft"},
				},
				LiveActions: []seedstore.EventReviewLiveActionInput{
					{EventID: firstEventID, Action: seedstore.EventReviewLiveActionKindWithholdDuplicate, Reason: "seed live action"},
				},
			})
			if err != nil {
				t.Fatalf("stage terminal cluster: %v", err)
			}
			if !result.TerminalReused || result.Created {
				t.Fatalf("terminal result = %#v, want terminal reuse only", result)
			}
			if result.Status != seedstore.EventReviewClusterStatusOpen {
				t.Fatalf("result status = %q, want open successor", result.Status)
			}

			ids := activeRepairEvidenceIDs(t, db, runID, result.ClusterID)
			if len(ids) != 1 || ids[0] == evidenceID {
				t.Fatalf("successor repair evidence IDs = %v, want one revised ID distinct from %d", ids, evidenceID)
			}
			var payload string
			if err := db.QueryRow("SELECT payload FROM event_review_evidence WHERE id = ?", ids[0]).Scan(&payload); err != nil {
				t.Fatalf("load successor evidence: %v", err)
			}
			if payload != `{"payload":"mutated"}` {
				t.Fatalf("successor evidence payload = %q, want mutated payload", payload)
			}
			if got := mustCount(t, db, "event_review_clusters"); got != beforeClusterCount+1 {
				t.Fatalf("event_review_clusters rows = %d, want %d", got, beforeClusterCount+1)
			}
			if got := mustCount(t, db, "event_review_evidence"); got != beforeEvidence+1 {
				t.Fatalf("event_review_evidence rows = %d, want %d", got, beforeEvidence+1)
			}
			if got := mustCount(t, db, "repair_run_event_review_evidence"); got != beforeRepairProvenance+1 {
				t.Fatalf("repair_run_event_review_evidence rows = %d, want %d", got, beforeRepairProvenance+1)
			}
			if got := mustCount(t, db, "event_review_canonical_choices"); got != beforeCanonicalChoices {
				t.Fatalf("event_review_canonical_choices rows = %d, want %d", got, beforeCanonicalChoices)
			}
			if got := mustCount(t, db, "event_review_draft_choices"); got != beforeDraftChoices {
				t.Fatalf("event_review_draft_choices rows = %d, want %d", got, beforeDraftChoices)
			}
			if got := mustCount(t, db, "event_review_live_actions"); got != beforeLiveActions {
				t.Fatalf("event_review_live_actions rows = %d, want %d", got, beforeLiveActions)
			}
			if result.ClusterID == repairClusterID {
				t.Fatalf("result cluster id = %d, want successor cluster not repair cluster %d", result.ClusterID, repairClusterID)
			}
			if got := mustCount(t, db, "event_review_cluster_evidence"); got != beforeClusterEvidence+1 {
				t.Fatalf("event_review_cluster_evidence rows = %d, want %d", got, beforeClusterEvidence+1)
			}
			successorKey := terminalSuccessorStagingKey(clusterID, int64Ptr(clusterID), terminalEvidenceIdentityHashesForInput(seedstore.StageEventReviewEvidenceInput{
				ExactIdentityKeys: []string{"terminal-identity-" + string(status)},
				StagingKey:        eventReviewTestStagingKey(""),
				StagingKeyVersion: 1,
			}), "seed-conflict-type", "seed conflict reason")
			var successorClusterID sql.NullInt64
			if err := db.QueryRow(`
				SELECT id
				FROM event_review_clusters
				WHERE staging_key = ?
					AND staging_key_version = 1
			`, successorKey).Scan(&successorClusterID); err != nil {
				t.Fatalf("load successor cluster: %v", err)
			}
			if result.ClusterID != successorClusterID.Int64 {
				t.Fatalf("result cluster id = %d, want successor %d", result.ClusterID, successorClusterID.Int64)
			}
			var successorStatus string
			var successorPrevious sql.NullInt64
			if err := db.QueryRow(`
				SELECT status, previous_cluster_id
				FROM event_review_clusters
				WHERE id = ?
			`, successorClusterID.Int64).Scan(&successorStatus, &successorPrevious); err != nil {
				t.Fatalf("load successor cluster metadata: %v", err)
			}
			if successorStatus != string(seedstore.EventReviewClusterStatusOpen) {
				t.Fatalf("successor status = %q, want open", successorStatus)
			}
			if !successorPrevious.Valid || successorPrevious.Int64 != clusterID {
				t.Fatalf("successor previous cluster id = %#v, want %d", successorPrevious, clusterID)
			}

			var canonicalEventID sql.NullInt64
			var conflictType, conflictReason string
			if err := db.QueryRow(`
				SELECT canonical_event_id, conflict_type, conflict_reason
				FROM event_review_clusters
				WHERE id = ?
			`, clusterID).Scan(&canonicalEventID, &conflictType, &conflictReason); err != nil {
				t.Fatalf("load terminal cluster metadata: %v", err)
			}
			if !canonicalEventID.Valid || canonicalEventID.Int64 != firstEventID {
				t.Fatalf("canonical event id = %#v, want %d", canonicalEventID, firstEventID)
			}
			if conflictType != "seed-conflict-type" {
				t.Fatalf("conflict type = %q, want unchanged seed value", conflictType)
			}
			if conflictReason != "seed conflict reason" {
				t.Fatalf("conflict reason = %q, want unchanged seed value", conflictReason)
			}
			if got := repairRunLinkCount(t, db, runID, result.ClusterID); got != 1 {
				t.Fatalf("repair run successor links = %d, want 1", got)
			}
			if got := repairRunLinkCount(t, db, runID, repairClusterID); got != 0 {
				t.Fatalf("repair staging cluster links = %d, want 0", got)
			}
			if got := repairRunLinkCount(t, db, runID, clusterID); got != 0 {
				t.Fatalf("repair run terminal links = %d, want 0", got)
			}
		})
	}
}

func TestStageRepairEventReviewClusterRejectsInvalidEvidence(t *testing.T) {
	st, _ := openEventReviewSchemaStore(t)
	defer st.Close()

	for _, tc := range []struct {
		item seedstore.StageRepairEventReviewEvidenceInput
		want string
	}{
		{seedstore.StageRepairEventReviewEvidenceInput{}, "source ID is required"},
		{seedstore.StageRepairEventReviewEvidenceInput{SourceID: 1, EvidenceFingerprint: "  ", EventID: new(int64)}, "evidence fingerprint is required"},
		{seedstore.StageRepairEventReviewEvidenceInput{SourceID: 1, EvidenceFingerprint: "same", EventID: new(int64)}, "event ID must be positive"},
	} {
		_, err := st.StageRepairEventReviewCluster(t.Context(), seedstore.StageRepairEventReviewClusterInput{
			RepairRunID:       1,
			StagingKey:        "repair",
			StagingKeyVersion: 1,
			Evidence: []seedstore.StageRepairEventReviewEvidenceInput{
				{SourceID: 1, EvidenceFingerprint: "same"},
				tc.item,
			},
		})
		if err == nil || err.Error() != tc.want {
			t.Errorf("stage repair cluster error = %v, want %q", err, tc.want)
		}
	}
}

func TestStageRepairEventReviewClusterRejectsInvalidRepairRunID(t *testing.T) {
	ctx := context.Background()
	st, db := openEventReviewSchemaStore(t)
	defer db.Close()
	defer func() {
		if err := st.Close(); err != nil {
			t.Fatalf("close store: %v", err)
		}
	}()

	for _, id := range []int64{0, -1} {
		_, err := st.StageRepairEventReviewCluster(ctx, seedstore.StageRepairEventReviewClusterInput{RepairRunID: id})
		if err == nil || err.Error() != "repair run ID is required" {
			t.Fatalf("repair run ID %d: got %v, want repair run ID is required", id, err)
		}
	}
}

func TestStageEventReviewEvidenceRejectsMissingStagingKey(t *testing.T) {
	ctx := context.Background()
	st, db := openEventReviewSchemaStore(t)
	defer db.Close()
	defer func() {
		if err := st.Close(); err != nil {
			t.Fatalf("close store: %v", err)
		}
	}()

	sourceID := insertStoreTestSource(t, db)
	runID := mustCreateImportRun(t, st, "normal staging key check")
	base := seedstore.StageEventReviewEvidenceInput{
		RunRef:              seedstore.EventReviewRunRef{Kind: seedstore.EventReviewRunKindImport, ID: runID},
		SourceID:            sourceID,
		SourceName:          "Fixture source",
		SourceURL:           "https://example.test/normal",
		SourceAuthority:     seedstore.SourceAuthoritySupporting,
		EvidenceFingerprint: "normal-staging-evidence",
		Payload:             `{"payload":"normal"}`,
	}
	if _, err := st.StageEventReviewEvidence(ctx, base); err == nil || !strings.Contains(err.Error(), "staging key is required") {
		t.Fatalf("stage evidence error = %v, want missing staging key", err)
	}
	base.StagingKey = eventReviewTestStagingKey(base.EvidenceFingerprint)
	if _, err := st.StageEventReviewEvidence(ctx, base); err == nil || !strings.Contains(err.Error(), "staging key version is required") {
		t.Fatalf("stage evidence error = %v, want missing staging key version", err)
	}
}

func repairRunLinkCount(t *testing.T, db *sql.DB, runID, clusterID int64) int {
	t.Helper()
	var count int
	if err := db.QueryRow(`
		SELECT COUNT(*)
		FROM repair_run_event_review_clusters
		WHERE repair_run_id = ?
			AND cluster_id = ?
	`, runID, clusterID).Scan(&count); err != nil {
		t.Fatalf("count links for repair run %d and cluster %d: %v", runID, clusterID, err)
	}
	return count
}

func insertEventReviewClusterWithStagingKey(db *sql.DB, status string, stagingKey *string, stagingKeyVersion int, supersededBy, previous, canonical *int64, conflictType, conflictReason string) (int64, error) {
	return insertEventReviewClusterWithStagingKeyAt(db, status, stagingKey, stagingKeyVersion,
		supersededBy, previous, canonical, conflictType, conflictReason, "2026-05-15T10:00:00Z")
}

func insertEventReviewClusterWithStagingKeyAt(db *sql.DB, status string, stagingKey *string, stagingKeyVersion int, supersededBy, previous, canonical *int64, conflictType, conflictReason, timestamp string) (int64, error) {
	res, err := db.Exec(`
		INSERT INTO event_review_clusters (
			status,
			version,
			staging_key,
			staging_key_version,
			superseded_by_cluster_id,
			previous_cluster_id,
			canonical_event_id,
			conflict_type,
			conflict_reason,
			created_at,
			updated_at
		) VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, status, stagingKey, stagingKeyVersion, supersededBy, previous, canonical, conflictType, conflictReason, timestamp, timestamp)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	return id, nil
}

func insertEventReviewClusterWithStagingKeyOK(t *testing.T, db *sql.DB, status string, stagingKey *string, stagingKeyVersion int, supersededBy, previous, canonical *int64, conflictType, conflictReason string) int64 {
	t.Helper()

	id, err := insertEventReviewClusterWithStagingKey(db, status, stagingKey, stagingKeyVersion, supersededBy, previous, canonical, conflictType, conflictReason)
	if err != nil {
		t.Fatalf("insert cluster %q: %v", status, err)
	}
	return id
}

func strPtr(value string) *string {
	return &value
}

func TestStageRepairEventReviewClusterReplaysClosedSuccessor(t *testing.T) {
	ctx := context.Background()
	st, db := openEventReviewSchemaStore(t)
	defer db.Close()
	defer st.Close()

	sourceID := insertStoreTestSource(t, db)
	eventID := lookupOrInsertTestEvent(t, db, "repair-replay")
	type snapshot struct {
		seedstore.StageRepairEventReviewClusterResult
		Version     int
		EvidenceIDs []int64
	}
	stage := func(runID int64, payload string) snapshot {
		t.Helper()
		insertRepairRunFixture(t, db, runID)

		result, err := st.StageRepairEventReviewCluster(ctx, seedstore.StageRepairEventReviewClusterInput{
			RepairRunID: runID, StagingKey: "repair-replay", StagingKeyVersion: 1,
			ConflictType: "duplicate", ConflictReason: "possible duplicate", CanonicalEventID: &eventID,
			Evidence: []seedstore.StageRepairEventReviewEvidenceInput{{
				SourceID: sourceID, EventID: &eventID,
				SourceName: "Repair", SourceURL: "https://example.test/repair",
				SourceAuthority:     seedstore.SourceAuthoritySupporting,
				EvidenceFingerprint: "stable", ExactIdentityKeys: []string{"same-event"}, Payload: payload,
			}},
		})
		ids := activeRepairEvidenceIDs(t, db, runID, result.ClusterID)
		if err != nil || len(ids) != 1 {
			t.Fatalf("stage run %d: %+v, %v", runID, result, err)
		}
		return snapshot{result, repairClusterVersion(t, db, result.ClusterID), ids}
	}
	resolve := func(id int64) {
		t.Helper()
		if _, err := db.Exec("UPDATE event_review_clusters SET status = 'resolved', version = version + 1 WHERE id = ?", id); err != nil {
			t.Fatal(err)
		}
		insertEventReviewResolutionOK(t, db, id, seedstore.EventReviewResolutionStatusResolved, `{"cluster":"resolved"}`, "")
	}

	original := stage(1, `{"revision":1}`)
	resolve(original.ClusterID)
	successor := stage(2, `{"revision":2}`)
	if successor.Status != seedstore.EventReviewClusterStatusOpen || successor.ClusterID == original.ClusterID || successor.EvidenceIDs[0] == original.EvidenceIDs[0] {
		t.Fatalf("expected a new open successor, got %+v", successor)
	}
	resolve(successor.ClusterID)

	replay := stage(3, `{"revision":2}`)
	if !replay.TerminalReused || replay.ClusterID != successor.ClusterID || replay.Status != seedstore.EventReviewClusterStatusResolved ||
		replay.Version != successor.Version+1 || replay.EvidenceIDs[0] != successor.EvidenceIDs[0] {
		t.Fatalf("expected closed successor %+v and its revision, got %+v", successor, replay)
	}
	for _, table := range []string{"event_review_clusters", "event_review_evidence", "event_review_cluster_evidence", "event_review_cluster_identity_keys"} {
		if count := mustCount(t, db, table); count != 2 {
			t.Fatalf("%s count = %d, want 2", table, count)
		}
	}
	var reason string
	if err := db.QueryRow(`
		SELECT e.link_reason FROM repair_run_event_review_evidence e
		JOIN repair_run_event_review_clusters c USING (repair_run_id, cluster_id)
		WHERE e.repair_run_id = 3 AND e.cluster_id = ? AND e.evidence_id = ?
	`, successor.ClusterID, successor.EvidenceIDs[0]).Scan(&reason); err != nil || reason != "terminal exact replay" {
		t.Fatalf("replay provenance = %q, %v", reason, err)
	}

	changed := stage(4, `{"revision":3}`)
	if changed.Status != seedstore.EventReviewClusterStatusOpen || changed.ClusterID == successor.ClusterID || changed.EvidenceIDs[0] == successor.EvidenceIDs[0] {
		t.Fatalf("expected fresh review for changed material, got %+v", changed)
	}
	var previousID int64
	if err := db.QueryRow("SELECT previous_cluster_id FROM event_review_clusters WHERE id = ?", changed.ClusterID).Scan(&previousID); err != nil || previousID != successor.ClusterID {
		t.Fatalf("new review previous cluster = %d, want %d: %v", previousID, successor.ClusterID, err)
	}
	resolve(changed.ClusterID)
	again := stage(5, `{"revision":3}`)
	if again.ClusterID != changed.ClusterID || again.EvidenceIDs[0] != changed.EvidenceIDs[0] || again.Status != seedstore.EventReviewClusterStatusResolved {
		t.Fatalf("expected replay of the second successor, got %+v", again)
	}
}

func TestStageRepairEventReviewClusterLinksEveryDestination(t *testing.T) {
	for _, tc := range []struct {
		name            string
		status          seedstore.EventReviewClusterStatus
		terminalOnly    bool
		matchStagingKey bool
	}{
		{"mixed resolved", seedstore.EventReviewClusterStatusResolved, false, false},
		{"mixed discarded", seedstore.EventReviewClusterStatusDiscarded, false, false},
		{"mixed superseded", seedstore.EventReviewClusterStatusSuperseded, false, false},
		{"terminal by evidence", seedstore.EventReviewClusterStatusResolved, true, false},
		{"terminal by staging key", seedstore.EventReviewClusterStatusResolved, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st, db := openEventReviewSchemaStore(t)
			defer db.Close()
			defer st.Close()
			sourceID := insertStoreTestSource(t, db)
			run := seedstore.EventReviewRunRef{Kind: seedstore.EventReviewRunKindRepair, ID: 72}
			insertRepairRunFixture(t, db, run.ID)
			key := "predecessor"
			if tc.matchStagingKey {
				key = "repair"
			}
			var target *int64
			if tc.status == seedstore.EventReviewClusterStatusSuperseded {
				target = int64Ptr(insertEventReviewClusterWithStagingKeyOK(t, db, "open", strPtr("target"), 1, nil, nil, nil, "seed", "target"))
			}
			previous := insertEventReviewClusterWithStagingKeyOK(t, db, string(tc.status), &key, 1, target, nil, nil, "seed", "previous")
			reason := ""
			if tc.status == seedstore.EventReviewClusterStatusDiscarded {
				reason = "discarded"
			}
			insertEventReviewResolutionOK(t, db, previous, seedstore.EventReviewResolutionStatus(tc.status), `{"cluster":"terminal"}`, reason)
			input := seedstore.StageRepairEventReviewClusterInput{
				RepairRunID: run.ID, StagingKey: "repair", StagingKeyVersion: 1,
				ConflictType: "repair", ConflictReason: "mixed evidence",
			}
			for _, name := range []string{"first", "second"} {
				item := seedstore.StageRepairEventReviewEvidenceInput{
					SourceID: sourceID, SourceName: "Fixture", SourceURL: "https://example.test/" + name,
					SourceAuthority: seedstore.SourceAuthoritySupporting, EvidenceFingerprint: name,
					Payload: `{"payload":"changed"}`, ExactIdentityKeys: []string{name},
				}
				input.Evidence = append(input.Evidence, item)
				if name == "first" || tc.terminalOnly {
					fp := repairEventReviewEvidenceFingerprint(input.StagingKey, 1, item)
					id := insertEventReviewEvidenceOK(t, db, sourceID, nil, fp, `{"payload":"seed"}`)
					if _, err := insertEventReviewClusterEvidence(t, db, previous, id, true, time.Now().UTC(), nil, "seed"); err != nil {
						t.Fatal(err)
					}
				}
			}
			for attempt := 1; attempt <= 2; attempt++ {
				result, err := st.StageRepairEventReviewCluster(ctx, input)
				if err != nil {
					t.Fatal(err)
				}
				if result.TerminalReused != tc.terminalOnly || result.ClusterID == previous {
					t.Fatalf("attempt %d: unexpected result %#v", attempt, result)
				}
				if got := mustCount(t, db, "repair_run_event_review_evidence"); got != 2 {
					t.Fatalf("attempt %d: got %d evidence links, want 2", attempt, got)
				}
				var destinations, successors int
				if err := db.QueryRow(`
					SELECT COUNT(DISTINCT p.cluster_id), COUNT(DISTINCT CASE WHEN c.previous_cluster_id = ? THEN c.id END)
					FROM repair_run_event_review_evidence p
					JOIN repair_run_event_review_clusters USING (repair_run_id, cluster_id)
					JOIN event_review_clusters c ON c.id = p.cluster_id
					JOIN event_review_cluster_evidence e ON e.cluster_id = p.cluster_id AND e.evidence_id = p.evidence_id
					WHERE p.repair_run_id = ? AND p.cluster_id != ? AND e.active = 1
				`, previous, run.ID, previous).Scan(&destinations, &successors); err != nil {
					t.Fatal(err)
				}
				wantSuccessors := 1
				if tc.terminalOnly {
					wantSuccessors = 2
				}
				if destinations != 2 || successors != wantSuccessors {
					t.Fatalf("attempt %d: got %d linked destinations (%d successors), want 2 (%d successors)", attempt, destinations, successors, wantSuccessors)
				}
				if got := mustCount(t, db, "repair_run_event_review_clusters"); got != 2 {
					t.Fatalf("attempt %d: got %d cluster links, want 2", attempt, got)
				}
				open, err := st.ListOpenEventReviewClusters(ctx)
				if err != nil {
					t.Fatal(err)
				}
				for _, c := range open {
					if target != nil && c.ID == *target {
						continue
					}
					if c.LatestRepairRunID == nil || *c.LatestRepairRunID != run.ID {
						t.Fatalf("cluster %d missing latest repair run %d", c.ID, run.ID)
					}
				}
			}
		})
	}
}
