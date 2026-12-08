// Package storage provides idempotency storage implementations
package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"gorm.io/gorm"
)

const (
	// Redis key prefixes
	keyProcessed  = "sqs:processed:"
	keyProcessing = "sqs:processing:"

	// TTL values
	processingTTL = 5 * time.Minute    // Lock expires after 5 minutes
	processedTTL  = 7 * 24 * time.Hour // Keep processed keys for 7 days

	// bookkeepingTimeout bounds the Redis/database calls that record the outcome
	// of a message. They run on a context that is not cancelled together with
	// the consumer, so a shutdown that starts while a message is finishing does
	// not leave a stale processing lock or a missing processed record behind.
	bookkeepingTimeout = 5 * time.Second
)

// ErrAlreadyProcessing is returned by MarkProcessing when another consumer
// holds the processing lock for the key. It is the only MarkProcessing error
// that means "someone else has it"; any other error is a storage failure.
var ErrAlreadyProcessing = errors.New("event is already being processed")

// bookkeepingContext returns a context that keeps the values of ctx but is not
// cancelled with it, bounded by bookkeepingTimeout.
func bookkeepingContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(context.WithoutCancel(ctx), bookkeepingTimeout)
}

// ProcessedEvent represents a processed event record in the database
type ProcessedEvent struct {
	IdempotencyKey string    `gorm:"primaryKey;size:64"`
	EventType      string    `gorm:"size:100;not null"`
	Service        string    `gorm:"size:50;not null"`
	ProcessedAt    time.Time `gorm:"not null;index"`
}

// TableName returns the table name for ProcessedEvent
func (ProcessedEvent) TableName() string {
	return "processed_events"
}

// IdempotencyStore provides idempotency checking using Redis and database
type IdempotencyStore struct {
	redis  *redis.Client
	db     *gorm.DB
	logger zerolog.Logger
}

// NewIdempotencyStore creates a new idempotency store
func NewIdempotencyStore(redisClient *redis.Client, db *gorm.DB, logger zerolog.Logger) *IdempotencyStore {
	return &IdempotencyStore{
		redis:  redisClient,
		db:     db,
		logger: logger,
	}
}

// IsProcessed checks if an event has already been processed
// Uses Redis as fast path, database as slow path
func (s *IdempotencyStore) IsProcessed(ctx context.Context, idempotencyKey string) (bool, error) {
	// Fast path: Check Redis first
	exists, err := s.redis.Exists(ctx, keyProcessed+idempotencyKey).Result()
	if err != nil {
		s.logger.Warn().
			Str("key", idempotencyKey).
			Err(err).
			Msg("Redis check failed, falling back to database")
	} else if exists > 0 {
		return true, nil
	}

	// Slow path: Check database
	var count int64
	if err := s.db.WithContext(ctx).Model(&ProcessedEvent{}).
		Where("idempotency_key = ?", idempotencyKey).
		Count(&count).Error; err != nil {
		return false, fmt.Errorf("database check failed: %w", err)
	}

	if count > 0 {
		// Populate Redis cache for next time
		s.redis.Set(ctx, keyProcessed+idempotencyKey, "1", processedTTL)
		return true, nil
	}

	return false, nil
}

// MarkProcessing marks an event as currently being processed
// This prevents duplicate processing by concurrent consumers
func (s *IdempotencyStore) MarkProcessing(ctx context.Context, idempotencyKey string) error {
	// Use SetNX for atomic check-and-set
	set, err := s.redis.SetNX(ctx, keyProcessing+idempotencyKey, "1", processingTTL).Result()
	if err != nil {
		return fmt.Errorf("failed to set processing lock: %w", err)
	}
	if !set {
		return ErrAlreadyProcessing
	}
	return nil
}

// ProcessingTTL returns how long the processing lock for the key will still be
// held. It returns 0 when there is no lock and a negative duration when the
// lock exists without an expiry.
func (s *IdempotencyStore) ProcessingTTL(ctx context.Context, idempotencyKey string) (time.Duration, error) {
	ttl, err := s.redis.PTTL(ctx, keyProcessing+idempotencyKey).Result()
	if err != nil {
		return 0, fmt.Errorf("failed to read processing lock ttl: %w", err)
	}
	// go-redis passes Redis' -2 (no key) and -1 (no expiry) through as raw durations.
	switch ttl {
	case -2:
		return 0, nil
	case -1:
		return -1, nil
	}
	return ttl, nil
}

// MarkProcessed marks an event as successfully processed.
// It runs on a context that is not cancelled with ctx: the work is already
// done, so the record must be written even if the consumer is shutting down.
func (s *IdempotencyStore) MarkProcessed(ctx context.Context, idempotencyKey, eventType, service string) error {
	ctx, cancel := bookkeepingContext(ctx)
	defer cancel()

	// Store in Redis
	if err := s.redis.Set(ctx, keyProcessed+idempotencyKey, "1", processedTTL).Err(); err != nil {
		s.logger.Warn().
			Str("key", idempotencyKey).
			Err(err).
			Msg("Failed to set Redis processed key")
	}

	// Store in database for durability
	event := ProcessedEvent{
		IdempotencyKey: idempotencyKey,
		EventType:      eventType,
		Service:        service,
		ProcessedAt:    time.Now(),
	}
	if err := s.db.WithContext(ctx).Create(&event).Error; err != nil {
		// Ignore duplicate key errors (already processed)
		s.logger.Debug().
			Str("key", idempotencyKey).
			Err(err).
			Msg("Event already in database")
	}

	// Clear processing lock
	s.redis.Del(ctx, keyProcessing+idempotencyKey)

	return nil
}

// ClearProcessing removes the processing lock.
// It runs on a context that is not cancelled with ctx, so the lock is released
// on failure and shutdown paths too; otherwise a redelivered message would find
// a stale lock for up to the lock TTL.
func (s *IdempotencyStore) ClearProcessing(ctx context.Context, idempotencyKey string) error {
	ctx, cancel := bookkeepingContext(ctx)
	defer cancel()
	return s.redis.Del(ctx, keyProcessing+idempotencyKey).Err()
}

// Cleanup removes old processed event records from the database
func (s *IdempotencyStore) Cleanup(ctx context.Context, olderThanDays int) (int64, error) {
	cutoff := time.Now().AddDate(0, 0, -olderThanDays)
	result := s.db.WithContext(ctx).
		Where("processed_at < ?", cutoff).
		Delete(&ProcessedEvent{})

	if result.Error != nil {
		return 0, fmt.Errorf("cleanup failed: %w", result.Error)
	}

	s.logger.Info().
		Int64("deleted", result.RowsAffected).
		Int("older_than_days", olderThanDays).
		Msg("Cleaned up processed events")

	return result.RowsAffected, nil
}

// AutoMigrate creates or updates the processed_events table
func (s *IdempotencyStore) AutoMigrate() error {
	return s.db.AutoMigrate(&ProcessedEvent{})
}
