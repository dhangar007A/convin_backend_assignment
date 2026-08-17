package ingest_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/store"
	"github.com/convin/webhook-ingest/internal/testutil"
)

// eventJSON builds a well-formed call-completion payload.
func eventJSON(eventID, callID, accountID string) string {
	return fmt.Sprintf(`{
	  "event_id":      %q,
	  "call_id":       %q,
	  "account_id":    %q,
	  "status":        "completed",
	  "duration_sec":  143,
	  "recording_url": "https://recordings.example.com/%s.wav",
	  "occurred_at":   "2026-08-13T09:12:00Z"
	}`, eventID, callID, accountID, callID)
}

func post(t *testing.T, url, body string) *http.Response {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestWebhookStoresEventAndCall(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	exists, err := st.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if !exists {
		t.Fatal("expected the event to be stored")
	}

	var gotAccount string
	row := st.Pool().QueryRow(ctx, `SELECT account_id FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&gotAccount); err != nil {
		t.Fatalf("expected a call record for %s: %v", callID, err)
	}
	if gotAccount != accountID {
		t.Fatalf("call belongs to %q, want %q", gotAccount, accountID)
	}
}

func TestDuplicateDeliveryIsIgnored(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	for i := 0; i < 3; i++ {
		if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
			t.Fatalf("delivery %d: got %d, want 200", i, resp.StatusCode)
		}
	}

	var n int
	row := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE event_id = $1`, eventID)
	if err := row.Scan(&n); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if n != 1 {
		t.Fatalf("stored %d copies of %s, want 1", n, eventID)
	}

	assertSingleDelivery(t, st, srv.URL, eventID, callID, accountID, 143)
}

func TestConcurrentDuplicateDelivery(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	body := eventJSON(eventID, callID, accountID)

	const n = 24
	codes := make([]int, n)
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			resp, err := http.Post(srv.URL+"/webhooks/calls", "application/json", strings.NewReader(body))
			if err != nil {
				t.Errorf("post %d: %v", i, err)
				return
			}
			defer func() { _ = resp.Body.Close() }()
			_, _ = io.Copy(io.Discard, resp.Body)
			codes[i] = resp.StatusCode
		}(i)
	}
	wg.Wait()

	for i, code := range codes {
		if code < 200 || code >= 300 {
			t.Errorf("delivery %d: got %d, want 2xx", i, code)
		}
	}

	assertSingleDelivery(t, st, srv.URL, eventID, callID, accountID, 143)
}

func TestRecordingProcessedAfterHTTPReturns(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	waitRecordingProcessed(t, st, callID)
}

func TestShutdownWaitsForRecordingWork(t *testing.T) {
	h := testutil.NewHarness(t)
	eventID, callID, accountID := testutil.IDs(t, h.Store)

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, h.Server.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := h.Service.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	var processed bool
	row := h.Store.Pool().QueryRow(context.Background(),
		`SELECT recording_processed FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&processed); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !processed {
		t.Fatal("graceful shutdown returned before the in-flight recording was marked processed")
	}
}

func TestPendingRecordingRecoveredOnStart(t *testing.T) {
	st := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	evt := store.Event{
		EventID: eventID, CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 10,
		RecordingURL: "https://recordings.example.com/" + callID + ".wav",
		Payload:      []byte(`{}`),
	}
	if err := st.UpsertCall(ctx, evt); err != nil {
		t.Fatalf("UpsertCall: %v", err)
	}

	svc := testutil.NewService(t, st)
	if err := svc.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	waitRecordingProcessed(t, st, callID)
}

func TestDurableStatsRestoredOnStart(t *testing.T) {
	st := testutil.NewStore(t)
	_, _, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	if err := st.IncrementAccountStats(ctx, accountID, 42); err != nil {
		t.Fatalf("IncrementAccountStats: %v", err)
	}

	svc := testutil.NewService(t, st)
	if err := svc.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	got := svc.Stats(accountID)
	if got.CallCount != 1 || got.TotalDurationSec != 42 {
		t.Fatalf("got %+v, want CallCount=1 TotalDurationSec=42 after restart", got)
	}
}

func assertSingleDelivery(t *testing.T, st *store.Store, baseURL, eventID, callID, accountID string, durationSec int64) {
	t.Helper()
	ctx := context.Background()

	var events int
	if err := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE event_id = $1`, eventID).Scan(&events); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if events != 1 {
		t.Fatalf("stored %d event rows for %s, want 1", events, eventID)
	}

	var calls int
	if err := st.Pool().QueryRow(ctx, `SELECT count(*) FROM calls WHERE call_id = $1`, callID).Scan(&calls); err != nil {
		t.Fatalf("count calls: %v", err)
	}
	if calls != 1 {
		t.Fatalf("stored %d call rows for %s, want 1", calls, callID)
	}

	got, err := st.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if got.CallCount != 1 || got.TotalDurationSec != durationSec {
		t.Fatalf("durable stats %+v, want CallCount=1 TotalDurationSec=%d", got, durationSec)
	}

	callCount, total := getStats(t, baseURL, accountID)
	if callCount != 1 || total != durationSec {
		t.Fatalf("stats endpoint call_count=%d total_duration_sec=%d, want 1 and %d", callCount, total, durationSec)
	}
}

func getStats(t *testing.T, baseURL, accountID string) (callCount, totalDuration int64) {
	t.Helper()
	resp, err := http.Get(baseURL + "/accounts/" + accountID + "/stats")
	if err != nil {
		t.Fatalf("get stats: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stats status %d, want 200", resp.StatusCode)
	}
	var body struct {
		CallCount        int64 `json:"call_count"`
		TotalDurationSec int64 `json:"total_duration_sec"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	return body.CallCount, body.TotalDurationSec
}

func waitRecordingProcessed(t *testing.T, st *store.Store, callID string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		var processed bool
		err := st.Pool().QueryRow(context.Background(),
			`SELECT recording_processed FROM calls WHERE call_id = $1`, callID).Scan(&processed)
		if err == nil && processed {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("call %s was not marked recording_processed within 2s", callID)
}
