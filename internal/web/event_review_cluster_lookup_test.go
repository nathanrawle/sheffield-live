package web

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"sheffield-live/internal/store"
)

type clusterLookupStoreStub struct {
	eventReviewOnlyStoreStub
	loadErr error
	loads   int
}

func (s *clusterLookupStoreStub) LoadEventReviewCluster(context.Context, int64) (store.EventReviewClusterDetail, bool, error) {
	s.loads++
	return store.EventReviewClusterDetail{}, false, s.loadErr
}

func requestEventReviewCluster(t *testing.T, stub *clusterLookupStoreStub, method string, form url.Values) (*httptest.ResponseRecorder, []map[string]any) {
	t.Helper()

	var logs bytes.Buffer
	deps := testServerDeps(stub)
	deps.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	server, err := NewServer(deps)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	req := httptest.NewRequest(method, "/admin/event-review/41", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	server.ServeHTTP(rr, req)

	var loadRecords []map[string]any
	decoder := json.NewDecoder(&logs)
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatalf("decode log record: %v", err)
		}
		if record["msg"] == "load event review cluster" {
			loadRecords = append(loadRecords, record)
		}
	}
	return rr, loadRecords
}

func TestAdminEventReviewClusterLookupFailures(t *testing.T) {
	tests := []struct {
		name string
		form url.Values
	}{
		{name: "detail"},
		{name: "save_source_identity_choices", form: url.Values{}},
		{name: "resolve_live_actions", form: url.Values{}},
		{name: "resolve_historical_duplicate_keep_separate", form: url.Values{"kept_event_id": {"1", "2"}}},
		{name: "resolve_historical_duplicate_actions", form: url.Values{
			"historical_event_id": {"1", "2"},
			"historical_action_1": {string(store.EventReviewLiveActionKindKeepSeparate)},
			"historical_action_2": {string(store.EventReviewLiveActionKindKeepSeparate)},
		}},
		{name: "resolve_import_new_listing", form: url.Values{}},
		{name: "resolve_import_selected_candidate", form: url.Values{}},
		{name: "resolve_import_supporting_source", form: url.Values{
			"evidence_id": {"5"}, "target_event_id": {"6"}, "target_basis": {"slug"},
		}},
		{name: "resolve_import_near_title_separate", form: url.Values{
			"evidence_id": {"5"}, "target_event_id": {"6"},
		}},
		{name: "resolve_import_authoritative", form: url.Values{"evidence_id": {"5"}}},
		{name: "resolve_title_repair", form: url.Values{}},
		{name: "resolve_title_slug_conflict", form: url.Values{
			"original_canonical_event_id": {"5"}, "slug_conflict_event_id": {"6"},
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			method := http.MethodGet
			if tc.form != nil {
				method = http.MethodPost
				tc.form.Set("action", tc.name)

				invalid := &clusterLookupStoreStub{loadErr: errors.New("lookup failed")}
				rr, _ := requestEventReviewCluster(t, invalid, method, tc.form)
				if rr.Code != http.StatusBadRequest || rr.Body.String() != "expected version is required\n" || invalid.loads != 0 {
					t.Fatalf("missing version: status = %d, body = %q, loads = %d", rr.Code, rr.Body.String(), invalid.loads)
				}
				tc.form.Set("expected_version", "3")
			}

			failing := &clusterLookupStoreStub{loadErr: errors.New("lookup failed")}
			rr, records := requestEventReviewCluster(t, failing, method, tc.form)
			if rr.Code != http.StatusInternalServerError || rr.Body.String() != "load event review cluster\n" || failing.loads != 1 {
				t.Fatalf("load error: status = %d, body = %q, loads = %d", rr.Code, rr.Body.String(), failing.loads)
			}
			if len(records) != 1 {
				t.Fatalf("load error log records = %d, want 1", len(records))
			}
			for key, want := range map[string]any{
				"level":                   "ERROR",
				"method":                  method,
				"path":                    "/admin/event-review/41",
				"error":                   "lookup failed",
				"event_review_cluster_id": float64(41),
			} {
				if got := records[0][key]; got != want {
					t.Errorf("log field %s = %v, want %v", key, got, want)
				}
			}

			missing := &clusterLookupStoreStub{}
			rr, records = requestEventReviewCluster(t, missing, method, tc.form)
			if rr.Code != http.StatusNotFound || rr.Body.String() != "404 page not found\n" || missing.loads != 1 || len(records) != 0 {
				t.Fatalf("missing cluster: status = %d, body = %q, loads = %d, log records = %d", rr.Code, rr.Body.String(), missing.loads, len(records))
			}
		})
	}
}

func TestAdminEventReviewDiscardAndSupersedeSkipClusterLookup(t *testing.T) {
	for _, form := range []url.Values{
		{"action": {"discard"}, "expected_version": {"3"}, "discard_reason": {"duplicate"}},
		{"action": {"supersede"}, "expected_version": {"3"}, "superseded_by_cluster_id": {"99"}},
	} {
		t.Run(form.Get("action"), func(t *testing.T) {
			stub := &clusterLookupStoreStub{loadErr: errors.New("lookup failed")}
			rr, _ := requestEventReviewCluster(t, stub, http.MethodPost, form)
			if rr.Code != http.StatusSeeOther || stub.loads != 0 {
				t.Fatalf("status = %d, body = %q, loads = %d", rr.Code, rr.Body.String(), stub.loads)
			}
		})
	}
}
