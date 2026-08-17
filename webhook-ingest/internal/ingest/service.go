// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

// recordingWork stands in for downloading and transcoding a recording.
const recordingWork = 50 * time.Millisecond

// Service ingests webhook deliveries.
type Service struct {
	store *store.Store
	cache *stats.Cache
	rdb   *redis.Client
	log   *slog.Logger

	bg     context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New builds a Service.
func New(s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) *Service {
	bg, cancel := context.WithCancel(context.Background())
	return &Service{store: s, cache: c, rdb: rdb, log: log, bg: bg, cancel: cancel}
}

// Stats returns the cached totals for an account.
func (s *Service) Stats(accountID string) stats.AccountStats {
	return s.cache.Get(accountID)
}

// Start restores the in-memory stats cache from Postgres and resumes
// recordings that were accepted but not finished. Failures are returned so
// the process does not serve an empty view of durable totals.
func (s *Service) Start(ctx context.Context) error {
	all, err := s.store.AllAccountStats(ctx)
	if err != nil {
		return err
	}
	loaded := make(map[string]stats.AccountStats, len(all))
	for id, st := range all {
		loaded[id] = stats.AccountStats{
			CallCount:        st.CallCount,
			TotalDurationSec: st.TotalDurationSec,
		}
	}
	s.cache.Replace(loaded)

	pending, err := s.store.PendingRecordings(ctx)
	if err != nil {
		return err
	}
	for _, rec := range pending {
		s.enqueueRecording(rec)
	}
	return nil
}

// Shutdown waits for in-flight recording work up to ctx. If the deadline
// expires, remaining jobs are cancelled so shutdown cannot block forever.
func (s *Service) Shutdown(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		s.cancel()
		return nil
	case <-ctx.Done():
		s.cancel()
		return ctx.Err()
	}
}

// Ingest stores a delivery and kicks off processing. Processing runs
// asynchronously so the provider gets a fast acknowledgement.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}
	inserted, err := s.store.ApplyEvent(ctx, rec)
	if err != nil {
		return err
	}
	if !inserted {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}
	s.cache.Record(rec.AccountID, rec.DurationSec)

	// Recordings are slow to fetch, so that part does not block the provider.
	if rec.RecordingURL != "" {
		s.enqueueRecording(rec)
	}

	return nil
}

func (s *Service) enqueueRecording(rec store.Event) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.processRecording(s.bg, rec); err != nil {
			s.log.Error("recording processing failed",
				"event_id", rec.EventID,
				"call_id", rec.CallID,
				"err", err)
		}
	}()
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecording(ctx context.Context, rec store.Event) error {
	timer := time.NewTimer(recordingWork)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.store.MarkRecordingProcessed(ctx, rec.CallID)
}
