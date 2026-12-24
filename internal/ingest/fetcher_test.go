package ingest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHTTPFetcherSetsUserAgent(t *testing.T) {
	const userAgent = "sheffield-live-test/1.0"
	seen := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.UserAgent()
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	fetcher, err := NewHTTPFetcher(time.Second, userAgent)
	if err != nil {
		t.Fatalf("new fetcher: %v", err)
	}

	if _, err := fetcher.Fetch(context.Background(), server.URL); err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if got := <-seen; got != userAgent {
		t.Fatalf("user-agent = %q, want %q", got, userAgent)
	}
}

func TestHTTPFetcherBoundedBodySetsTruncated(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("abcdef"))
	}))
	defer server.Close()

	fetcher, err := NewHTTPFetcher(time.Second, "sheffield-live-test/1.0")
	if err != nil {
		t.Fatalf("new fetcher: %v", err)
	}
	fetcher.maxBodyBytes = 3

	result, err := fetcher.Fetch(context.Background(), server.URL)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if !result.Truncated {
		t.Fatal("truncated = false, want true")
	}
	if got, want := string(result.Body), "abc"; got != want {
		t.Fatalf("body = %q, want %q", got, want)
	}
}

func TestHTTPFetcherReturnsNon2xxBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
		_, _ = w.Write([]byte("short and stout"))
	}))
	defer server.Close()

	fetcher, err := NewHTTPFetcher(time.Second, "sheffield-live-test/1.0")
	if err != nil {
		t.Fatalf("new fetcher: %v", err)
	}

	result, err := fetcher.Fetch(context.Background(), server.URL)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if got, want := result.StatusCode, http.StatusTeapot; got != want {
		t.Fatalf("status = %d, want %d", got, want)
	}
	if got, want := string(result.Body), "short and stout"; got != want {
		t.Fatalf("body = %q, want %q", got, want)
	}
}

func TestHTTPFetcherRedirectPreservesUserAgent(t *testing.T) {
	const userAgent = "sheffield-live-test/1.0"
	seen := make(chan string, 1)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.UserAgent()
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirect.Close()

	fetcher, err := NewHTTPFetcher(time.Second, userAgent)
	if err != nil {
		t.Fatalf("new fetcher: %v", err)
	}

	result, err := fetcher.Fetch(context.Background(), redirect.URL)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if got := <-seen; got != userAgent {
		t.Fatalf("redirected user-agent = %q, want %q", got, userAgent)
	}
	if !strings.HasPrefix(result.FinalURL, target.URL) {
		t.Fatalf("final URL = %q, want prefix %q", result.FinalURL, target.URL)
	}
}

func TestHTTPFetcherRetriesOnlyShortTransientResponses(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		after      string
		nextStatus int
		attempts   int
	}{
		{"service recovered", 503, "0", 200, 2},
		{"gateway still down", 502, "0", 502, 2},
		{"gateway timed out", 504, "0", 200, 2},
		{"rate limit with explicit wait", 429, "0", 200, 2},
		{"rate limit without guidance", 429, "", 200, 1},
		{"long wait", 503, "60", 200, 1},
		{"invalid wait", 503, "unknown", 200, 1},
		{"not found", 404, "0", 200, 1},
		{"access denied", 403, "0", 200, 1},
		{"accepted challenge", 202, "0", 200, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.UserAgent() != "test-ingest" || r.Method != http.MethodGet {
					t.Errorf("unexpected request %s %q", r.Method, r.UserAgent())
				}
				if calls.Add(1) == 1 {
					if tc.after != "" {
						w.Header().Set("Retry-After", tc.after)
					}
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte("first"))
					return
				}
				w.WriteHeader(tc.nextStatus)
				_, _ = w.Write([]byte("second"))
			}))
			defer srv.Close()
			fetcher, err := NewHTTPFetcher(2*time.Second, "test-ingest")
			if err != nil {
				t.Fatal(err)
			}
			got, err := fetcher.Fetch(context.Background(), srv.URL)
			wantCode, wantBody := tc.status, "first"
			if tc.attempts == 2 {
				wantCode, wantBody = tc.nextStatus, "second"
			}
			if err != nil || int(calls.Load()) != tc.attempts || got.StatusCode != wantCode || string(got.Body) != wantBody {
				t.Fatalf("calls %d, response %d %q, err %v", calls.Load(), got.StatusCode, got.Body, err)
			}
		})
	}
}

func TestHTTPFetcherLongDelayPreservesOriginalResponse(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Retry-After", "2")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("down"))
	}))
	defer srv.Close()
	f, err := NewHTTPFetcher(time.Second, "test")
	if err != nil {
		t.Fatal(err)
	}
	got, err := f.Fetch(context.Background(), srv.URL)
	if err != nil || calls.Load() != 1 || got.StatusCode != 503 || string(got.Body) != "down" {
		t.Fatalf("calls %d, response %d %q, err %v", calls.Load(), got.StatusCode, got.Body, err)
	}
}

func TestRetryDelayHonoursHTTPDateAndBounds(t *testing.T) {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		header string
		delay  time.Duration
		retry  bool
	}{
		{"", time.Second, true},
		{now.Add(time.Second).Format(http.TimeFormat), time.Second, true},
		{now.Add(time.Minute).Format(http.TimeFormat), time.Minute, false},
		{"-5", 0, false},
		{"9999999999999999999", 0, false},
	} {
		got, ok := retryDelay(503, tc.header, now)
		if ok != tc.retry || got != tc.delay {
			t.Errorf("Retry-After %q: %s, %v", tc.header, got, ok)
		}
	}
}
