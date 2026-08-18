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

	wg       sync.WaitGroup
	stopOnce sync.Once
	stop     chan struct{}
}

// New builds a Service.
func New(s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) *Service {
	return &Service{store: s, cache: c, rdb: rdb, log: log, stop: make(chan struct{})}
}

// Stats returns the cached totals for an account.
func (s *Service) Stats(accountID string) stats.AccountStats {
	return s.cache.Get(accountID)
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

	dup, err := s.store.IngestEvent(ctx, rec)
	if err != nil {
		return err
	}
	if dup {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}

	s.cache.Record(rec.AccountID, rec.DurationSec)

	// Recordings are slow to fetch, so that part does not block the provider.
	// Use a background context so the work survives after the HTTP response.
	if rec.RecordingURL != "" {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			if err := s.processRecording(rec); err != nil {
				s.log.Error("recording processing failed",
					"call_id", rec.CallID,
					"err", err,
				)
			}
		}()
	}

	return nil
}

// Shutdown waits for all in-flight recording jobs to finish, bounded by ctx.
func (s *Service) Shutdown(ctx context.Context) {
	s.stopOnce.Do(func() { close(s.stop) })

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.log.Info("all recording jobs finished")
	case <-ctx.Done():
		s.log.Warn("shutdown timeout, some recording jobs may be lost")
	}
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done. It uses a background context so it is not tied to the
// HTTP request lifetime.
func (s *Service) processRecording(rec store.Event) error {
	// Respect shutdown signals: if stop is closed, skip work.
	select {
	case <-s.stop:
		return nil
	default:
	}

	time.Sleep(recordingWork)
	return s.store.MarkRecordingProcessed(context.Background(), rec.CallID)
}
