package sqsmessaging

import (
	"context"
	"errors"
	"fmt"
	"net"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/our-edu/go-sqs-messaging/internal/contracts"
	"github.com/our-edu/go-sqs-messaging/internal/storage"
	"github.com/our-edu/go-sqs-messaging/pkg/envelope"
)

// runConsumerLoop is the main consumer loop that processes messages from a single queue.
func (c *Client) runConsumerLoop(ctx context.Context, queueName string, opts *consumerOptions) error {
	var stats consumerStats
	stats.queueName = queueName
	consecutiveErrors := 0

	for {
		select {
		case <-ctx.Done():
			c.logger.Info().
				Int("total_processed", stats.totalProcessed).
				Int("success", stats.success).
				Int("validation_errors", stats.validationErrors).
				Int("transient_errors", stats.transientErrors).
				Int("permanent_errors", stats.permanentErrors).
				Msg("Consumer shutting down")
			return ctx.Err()
		default:
		}

		// Receive messages
		messages, err := c.consumer.ReceiveMessages(ctx, opts.maxMessages, opts.waitTime)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			consecutiveErrors++
			c.logger.Error().Err(err).Msg("Failed to receive messages")
			if opts.onError != nil {
				opts.onError(err)
			}

			// Check if queue doesn't exist (e.g., LocalStack restarted)
			if isNonExistentQueueErr(err) && opts.createIfNotExists {
				c.logger.Warn().
					Str("queue", queueName).
					Msg("Queue does not exist, attempting to recreate")

				// Clear cache and recreate queue
				if clearErr := c.resolver.ClearCache(ctx); clearErr != nil {
					c.logger.Warn().Err(clearErr).Msg("Failed to clear queue cache")
				}

				if _, createErr := c.resolver.CreateQueueWithDLQ(ctx, queueName); createErr != nil {
					c.logger.Error().Err(createErr).Msg("Failed to recreate queue")
				} else {
					// Re-set the queue URL in consumer
					if setErr := c.consumer.SetQueue(ctx, queueName); setErr != nil {
						c.logger.Error().Err(setErr).Msg("Failed to set queue after recreation")
					} else {
						c.logger.Info().Str("queue", queueName).Msg("Queue recreated successfully")
					}
				}
			}

			// Apply backoff delay before retrying
			delay := calculateBackoffDelay(
				consecutiveErrors,
				opts.errorBackoff.initialDelay,
				opts.errorBackoff.maxDelay,
				opts.errorBackoff.multiplier,
			)
			if delay > 0 {
				c.logger.Debug().
					Dur("backoff_delay", delay).
					Int("consecutive_errors", consecutiveErrors).
					Msg("Waiting before retry")
				if err := waitWithBackoff(ctx, delay); err != nil {
					return err
				}
			}
			continue
		}

		// Reset consecutive errors on successful receive
		consecutiveErrors = 0

		if len(messages) == 0 {
			continue
		}

		c.logger.Debug().Int("count", len(messages)).Msg("Received messages")

		maxConc := max(opts.maxConcurrency, 1)

		sem := make(chan struct{}, maxConc)
		var wg sync.WaitGroup

		// Process each message concurrently
		for _, msg := range messages {
			wg.Add(1)
			sem <- struct{}{}

			go func(m contracts.Message) {
				defer wg.Done()
				defer func() { <-sem }()
				c.handleOne(ctx, m, opts, c.consumer, &stats, queueName, queueName)
			}(msg)
		}

		wg.Wait()

		// Check error rates periodically
		c.checkErrorRates(&stats)
	}
}

type consumerStats struct {
	mu               sync.Mutex
	queueName        string
	totalProcessed   int
	success          int
	validationErrors int
	transientErrors  int
	permanentErrors  int
}

const (
	// heldRetryPadding is added to the remaining lifetime of another consumer's
	// processing lock before the message is retried.
	heldRetryPadding = time.Second
	// heldRetryFallback is used when the remaining lock lifetime is unknown.
	heldRetryFallback = 5 * time.Second
	// maxVisibilityTimeout is the SQS upper bound for a visibility timeout.
	maxVisibilityTimeout = 12 * time.Hour
	// ackTimeout bounds each delete / visibility call made after a message was
	// handled. They run on a context that is not cancelled with the consumer,
	// so a message finished during shutdown is still acknowledged.
	ackTimeout = 10 * time.Second
)

// idempotencyStore is the part of the idempotency storage the consumer uses.
type idempotencyStore interface {
	IsProcessed(ctx context.Context, idempotencyKey string) (bool, error)
	MarkProcessing(ctx context.Context, idempotencyKey string) error
	ProcessingTTL(ctx context.Context, idempotencyKey string) (time.Duration, error)
	MarkProcessed(ctx context.Context, idempotencyKey, eventType, service string) error
	ClearProcessing(ctx context.Context, idempotencyKey string) error
	Cleanup(ctx context.Context, olderThanDays int) (int64, error)
}

// queueOps are the per-message SQS calls of the processing path.
// The single-queue consumer uses the SQS driver consumer; the multi-queue
// consumer uses urlQueueOps for its own queue URL.
type queueOps interface {
	ChangeVisibilityTimeout(ctx context.Context, receiptHandle string, timeout int) error
	DeleteMessage(ctx context.Context, receiptHandle string) error
}

// urlQueueOps performs the per-message SQS calls against a fixed queue URL.
type urlQueueOps struct {
	c   *Client
	url string
}

func (q urlQueueOps) ChangeVisibilityTimeout(ctx context.Context, receiptHandle string, timeout int) error {
	return q.c.changeVisibilityTimeoutWithURL(ctx, q.url, receiptHandle, timeout)
}

func (q urlQueueOps) DeleteMessage(ctx context.Context, receiptHandle string) error {
	return q.c.deleteMessageWithURL(ctx, q.url, receiptHandle)
}

// retryLaterError is the cause of the TransientError returned when another
// consumer holds the processing lock of a message. The message is not deleted;
// it becomes visible again after retryAfter.
type retryLaterError struct {
	retryAfter time.Duration
}

func (e *retryLaterError) Error() string {
	return fmt.Sprintf("processing lock held, retry in %s", e.retryAfter)
}

func (e *retryLaterError) Unwrap() error {
	return ErrMessageInProgress
}

// handlerOutcome is what the handler goroutine reports back.
type handlerOutcome struct {
	err      error
	panicked bool
}

// handleOne runs one received message through processing and acknowledgement.
// metricsQueue labels metrics; ctxQueue is what the handler sees as the queue name.
func (c *Client) handleOne(ctx context.Context, m contracts.Message, opts *consumerOptions, q queueOps, stats *consumerStats, metricsQueue, ctxQueue string) {
	// Safety net for panics outside the handler (e.g. user callbacks).
	// The message is not deleted, so it is retried after its visibility timeout.
	defer func() {
		if r := recover(); r != nil {
			c.logger.Error().
				Str("message_id", m.MessageID).
				Interface("panic", r).
				Str("stack", string(debug.Stack())).
				Msg("Panic while handling message, message kept for retry")
		}
	}()

	stats.mu.Lock()
	stats.totalProcessed++
	stats.mu.Unlock()

	pubMsg := Message{
		MessageID:     m.MessageID,
		ReceiptHandle: m.ReceiptHandle,
		Body:          m.Body,
		Attributes:    m.Attributes,
	}

	if opts.onMessageStart != nil {
		opts.onMessageStart(pubMsg)
	}

	processErr := c.processMessage(ctx, m, opts, q, metricsQueue, ctxQueue)

	if opts.onMessageEnd != nil {
		opts.onMessageEnd(pubMsg, processErr)
	}

	c.handleProcessResult(ctx, q, m, processErr, stats, opts)
}

// processMessage parses, de-duplicates and handles one message.
// A nil result means the message may be deleted: it was handled now or it had
// already been processed before.
func (c *Client) processMessage(ctx context.Context, msg contracts.Message, opts *consumerOptions, q queueOps, metricsQueue, ctxQueue string) error {
	body := msg.Body
	receiptHandle := msg.ReceiptHandle

	// Parse envelope
	env, err := envelope.ParseEnvelopeFromMessage(body)
	if err != nil {
		return NewValidationError("invalid envelope", err)
	}

	// Validate envelope
	if err := env.Validate(); err != nil {
		return NewValidationError("envelope validation failed", err)
	}

	eventType := env.GetEventType()
	idempotencyKey := env.GetIdempotencyKey()

	c.logger.Debug().
		Str("event_type", eventType).
		Str("idempotency_key", idempotencyKey).
		Str("trace_id", env.GetTraceID()).
		Msg("Processing message")

	// Check idempotency if store is configured
	if c.idempotencyStore != nil {
		processed, err := c.idempotencyStore.IsProcessed(ctx, idempotencyKey)
		if err != nil {
			return NewTransientError("idempotency check failed", err)
		}
		if processed {
			c.logger.Info().
				Str("idempotency_key", idempotencyKey).
				Msg("Message already processed, skipping")
			return nil
		}

		// Mark as processing
		if err := c.idempotencyStore.MarkProcessing(ctx, idempotencyKey); err != nil {
			if !errors.Is(err, storage.ErrAlreadyProcessing) {
				return NewTransientError("failed to take processing lock", err)
			}
			// Someone else holds the lock: a live consumer working on a duplicate,
			// or a consumer that died mid-message and left the lock behind. Either
			// way the message is kept and retried once the lock is gone; the retry
			// then sees "already processed" (deleted) or takes the lock itself.
			retryAfter := c.heldLockRetryDelay(ctx, idempotencyKey)
			c.logger.Info().
				Str("event_type", eventType).
				Str("idempotency_key", idempotencyKey).
				Str("message_id", msg.MessageID).
				Dur("retry_after", retryAfter).
				Msg("Message is being processed by another consumer, retrying later")
			return NewTransientError("message is being processed by another consumer", &retryLaterError{retryAfter: retryAfter})
		}
		// ClearProcessing runs on a context that is not cancelled with ctx.
		defer c.idempotencyStore.ClearProcessing(ctx, idempotencyKey)
	}

	// Change visibility timeout based on event type configuration (before processing starts)
	if timeout, exists := c.config.GetEventTimeout(eventType); exists {
		if err := q.ChangeVisibilityTimeout(ctx, receiptHandle, timeout); err != nil {
			c.logger.Warn().
				Str("event_type", eventType).
				Int("timeout", timeout).
				Err(err).
				Msg("Failed to change visibility timeout for event")
		} else {
			c.logger.Debug().
				Str("event_type", eventType).
				Int("timeout", timeout).
				Msg("Changed visibility timeout for event")
		}
	} else if c.config.IsLongRunningEvent(eventType) {
		// Fallback to legacy long-running events (5 minutes)
		q.ChangeVisibilityTimeout(ctx, receiptHandle, 300)
	}

	// Get handler
	handler, ok := c.eventRegistry.GetHandler(eventType)
	if !ok {
		return NewPermanentError("no handler registered for event type: "+eventType, nil)
	}

	// Create context with message metadata
	handlerCtx := context.WithValue(ctx, ContextKeySourceService, env.Service)
	handlerCtx = context.WithValue(handlerCtx, ContextKeyEventType, eventType)
	handlerCtx = context.WithValue(handlerCtx, ContextKeyTraceID, env.GetTraceID())
	handlerCtx = context.WithValue(handlerCtx, ContextKeyMessageID, msg.MessageID)
	handlerCtx = context.WithValue(handlerCtx, ContextKeyQueueName, ctxQueue)

	// Apply handler timeout if configured
	if opts.handlerTimeout > 0 {
		var cancel context.CancelFunc
		handlerCtx, cancel = context.WithTimeout(handlerCtx, opts.handlerTimeout)
		defer cancel()
	}

	// Execute handler. A panic in the handler is recovered here: it would
	// otherwise kill the whole process (HTTP server and every other worker).
	startTime := time.Now()
	outcome := make(chan handlerOutcome, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				c.logger.Error().
					Str("event_type", eventType).
					Str("idempotency_key", idempotencyKey).
					Str("message_id", msg.MessageID).
					Interface("panic", r).
					Str("stack", string(debug.Stack())).
					Msg("Handler panicked, message kept for retry")
				outcome <- handlerOutcome{err: fmt.Errorf("panic: %v", r), panicked: true}
			}
		}()
		outcome <- handlerOutcome{err: handler(handlerCtx, env.Payload)}
	}()

	select {
	case out := <-outcome:
		if out.panicked {
			return NewTransientError("handler panicked", out.err)
		}
		if out.err != nil {
			// Classify the error
			if isTransientErr(out.err) {
				return NewTransientError("handler failed", out.err)
			}
			return NewPermanentError("handler failed", out.err)
		}
	case <-handlerCtx.Done():
		c.logger.Error().
			Str("event_type", eventType).
			Str("idempotency_key", idempotencyKey).
			Str("message_id", msg.MessageID).
			Str("timeout_duration", opts.handlerTimeout.String()).
			Msg("Handler timeout exceeded")
		return NewTransientError("handler timeout exceeded", handlerCtx.Err())
	}
	duration := time.Since(startTime)

	// Record metrics using unified provider
	c.metricsProvider.ObserveProcessingDuration(ctx, metricsQueue, eventType, float64(duration.Milliseconds()))
	c.metricsProvider.IncMessagesSuccess(ctx, metricsQueue, eventType)

	// Mark as processed (runs on a context that is not cancelled with ctx)
	if c.idempotencyStore != nil {
		if err := c.idempotencyStore.MarkProcessed(ctx, idempotencyKey, eventType, env.Service); err != nil {
			c.logger.Warn().
				Str("idempotency_key", idempotencyKey).
				Err(err).
				Msg("Failed to mark as processed")
		}
	}

	c.logger.Info().
		Str("event_type", eventType).
		Dur("duration", duration).
		Msg("Message processed successfully")

	return nil
}

// heldLockRetryDelay returns how long to wait before retrying a message whose
// processing lock is held by another consumer: the lock's remaining lifetime
// plus a small padding, or a short fallback when that is unknown.
func (c *Client) heldLockRetryDelay(ctx context.Context, idempotencyKey string) time.Duration {
	ttl, err := c.idempotencyStore.ProcessingTTL(ctx, idempotencyKey)
	if err != nil || ttl <= 0 {
		return heldRetryFallback
	}
	return ttl + heldRetryPadding
}

// visibilitySeconds converts a delay to a valid SQS visibility timeout in seconds.
func visibilitySeconds(d time.Duration) int {
	if d > maxVisibilityTimeout {
		d = maxVisibilityTimeout
	}
	secs := int((d + time.Second - 1) / time.Second)
	if secs < 1 {
		secs = 1
	}
	return secs
}

// ackContext returns a context for one call that acknowledges a handled
// message. It is not cancelled with ctx, so a message that finished while the
// consumer is shutting down is still deleted instead of being redelivered.
// It is created right before the call, so slow callbacks do not use it up.
func ackContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), ackTimeout)
}

// ackDelete deletes a handled message on its own ack context.
func ackDelete(ctx context.Context, q queueOps, receiptHandle string) error {
	actx, cancel := ackContext(ctx)
	defer cancel()
	return q.DeleteMessage(actx, receiptHandle)
}

// ackChangeVisibility changes a handled message's visibility on its own ack context.
func ackChangeVisibility(ctx context.Context, q queueOps, receiptHandle string, seconds int) error {
	actx, cancel := ackContext(ctx)
	defer cancel()
	return q.ChangeVisibilityTimeout(actx, receiptHandle, seconds)
}

func (c *Client) handleProcessResult(ctx context.Context, q queueOps, msg contracts.Message, err error, stats *consumerStats, opts *consumerOptions) {
	receiptHandle := msg.ReceiptHandle
	messageID := msg.MessageID

	if err == nil {
		stats.mu.Lock()
		stats.success++
		stats.mu.Unlock()
		// Delete successful message
		if deleteErr := ackDelete(ctx, q, receiptHandle); deleteErr != nil {
			c.logger.Error().
				Str("message_id", messageID).
				Err(deleteErr).
				Msg("Failed to delete message")
		}
		return
	}

	// Processing lock held elsewhere: keep the message, retry after the lock is gone.
	// Not a failure, so onError is not called.
	var later *retryLaterError
	if errors.As(err, &later) {
		seconds := visibilitySeconds(later.retryAfter)
		if visErr := ackChangeVisibility(ctx, q, receiptHandle, seconds); visErr != nil {
			c.logger.Warn().
				Str("message_id", messageID).
				Int("retry_after_seconds", seconds).
				Err(visErr).
				Msg("Failed to delay message, it will be retried after its current visibility timeout")
		}
		return
	}

	switch ClassifyError(err) {
	case ErrorTypeValidation:
		stats.mu.Lock()
		stats.validationErrors++
		stats.mu.Unlock()
		c.logger.Warn().
			Str("message_id", messageID).
			Err(err).
			Msg("Validation error, deleting message")

		// Call onError callback
		if opts.onError != nil {
			opts.onError(err)
		}

		// Delete message and handle any deletion errors
		if deleteErr := ackDelete(ctx, q, receiptHandle); deleteErr != nil {
			c.logger.Error().
				Str("message_id", messageID).
				Err(deleteErr).
				Msg("Failed to delete message after validation error")
			if opts.onError != nil {
				opts.onError(deleteErr)
			}
		}
		c.metricsProvider.IncValidationErrors(ctx, stats.queueName, "")

	case ErrorTypeTransient:
		stats.mu.Lock()
		stats.transientErrors++
		stats.mu.Unlock()
		c.logger.Warn().
			Str("message_id", messageID).
			Err(err).
			Msg("Transient error, leaving for retry")

		// Call onError callback
		if opts.onError != nil {
			opts.onError(err)
		}

		// Don't delete - will be retried or sent to DLQ
		c.metricsProvider.IncTransientErrors(ctx, stats.queueName, "")

	case ErrorTypePermanent:
		stats.mu.Lock()
		stats.permanentErrors++
		stats.mu.Unlock()
		c.logger.Error().
			Str("message_id", messageID).
			Err(err).
			Msg("Permanent error, deleting message")

		// Call onError callback
		if opts.onError != nil {
			opts.onError(err)
		}

		// Delete message and handle any deletion errors
		if deleteErr := ackDelete(ctx, q, receiptHandle); deleteErr != nil {
			c.logger.Error().
				Str("message_id", messageID).
				Err(deleteErr).
				Msg("Failed to delete message after permanent error")
			if opts.onError != nil {
				opts.onError(deleteErr)
			}
		}
		c.metricsProvider.IncPermanentErrors(ctx, stats.queueName, "")

	default:
		c.logger.Error().
			Str("message_id", messageID).
			Err(err).
			Msg("Unknown error")

		// Call onError callback for unknown errors too
		if opts.onError != nil {
			opts.onError(err)
		}
	}
}

func (c *Client) checkErrorRates(stats *consumerStats) {
	if stats.totalProcessed < 100 {
		return // Need enough samples
	}

	validationRate := float64(stats.validationErrors) / float64(stats.totalProcessed) * 100
	transientRate := float64(stats.transientErrors) / float64(stats.totalProcessed) * 100

	if validationRate > 1.0 {
		c.logger.Warn().
			Float64("rate_percent", validationRate).
			Int("validation_errors", stats.validationErrors).
			Int("total", stats.totalProcessed).
			Msg("High validation error rate")
	}

	if transientRate > 10.0 {
		c.logger.Warn().
			Float64("rate_percent", transientRate).
			Int("transient_errors", stats.transientErrors).
			Int("total", stats.totalProcessed).
			Msg("High transient error rate")
	}
}

// calculateBackoffDelay calculates the delay for exponential backoff
func calculateBackoffDelay(consecutiveErrors int, initialDelay, maxDelay time.Duration, multiplier float64) time.Duration {
	if consecutiveErrors <= 0 {
		return 0
	}

	delay := initialDelay
	for i := 1; i < consecutiveErrors; i++ {
		delay = time.Duration(float64(delay) * multiplier)
		if delay > maxDelay {
			return maxDelay
		}
	}
	return delay
}

// waitWithBackoff waits for the calculated backoff delay, respecting context cancellation
func waitWithBackoff(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func isTransientErr(err error) bool {
	// Check for network errors
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}

	// Check for common transient error messages
	errMsg := strings.ToLower(err.Error())
	transientPatterns := []string{
		"connection",
		"timeout",
		"temporary",
		"unavailable",
		"retry",
		"throttl",
	}
	for _, pattern := range transientPatterns {
		if strings.Contains(errMsg, pattern) {
			return true
		}
	}
	return false
}

// isNonExistentQueueErr checks if the error is due to a non-existent queue
func isNonExistentQueueErr(err error) bool {
	if err == nil {
		return false
	}
	errMsg := err.Error()
	return strings.Contains(errMsg, "NonExistentQueue") ||
		strings.Contains(errMsg, "queue does not exist")
}

// queueConsumer represents a consumer for a single queue in the multi-consumer setup
type queueConsumer struct {
	queueName string
	queueURL  string
}

// runMultiConsumerLoop starts multiple goroutines to consume from multiple queues.
// It uses a worker pool pattern where each worker polls one queue.
func (c *Client) runMultiConsumerLoop(ctx context.Context, queueNames []string, opts *consumerOptions) error {
	var wg sync.WaitGroup
	errChan := make(chan error, len(queueNames))

	// Create a context that we can cancel if any consumer fails fatally
	consumerCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Resolve all queue URLs upfront
	queueConsumers := make([]queueConsumer, 0, len(queueNames))
	for _, queueName := range queueNames {
		url, err := c.resolver.Resolve(consumerCtx, queueName)
		if err != nil {
			return fmt.Errorf("failed to resolve queue %s: %w", queueName, err)
		}
		queueConsumers = append(queueConsumers, queueConsumer{
			queueName: queueName,
			queueURL:  url,
		})
	}

	// Start a worker for each queue
	for i := range queueConsumers {
		wg.Add(1)
		go func(qc *queueConsumer) {
			defer wg.Done()

			err := c.runSingleQueueConsumer(consumerCtx, qc, opts)
			if err != nil && err != context.Canceled {
				errChan <- fmt.Errorf("queue %s consumer error: %w", qc.queueName, err)
			}
		}(&queueConsumers[i])

		c.logger.Info().
			Str("queue", queueConsumers[i].queueName).
			Str("url", queueConsumers[i].queueURL).
			Msg("Started queue consumer worker")
	}

	// Wait for all workers to finish or context cancellation
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// All workers finished
		close(errChan)
		// Collect any errors
		var errs []error
		for err := range errChan {
			errs = append(errs, err)
		}
		if len(errs) > 0 {
			return fmt.Errorf("multi-consumer errors: %v", errs)
		}
		return nil
	case <-ctx.Done():
		c.logger.Info().Msg("Multi-consumer shutting down")
		cancel() // Signal all workers to stop
		<-done   // Wait for cleanup
		return ctx.Err()
	}
}

// runSingleQueueConsumer handles consuming from a single queue in the multi-consumer setup
func (c *Client) runSingleQueueConsumer(ctx context.Context, qc *queueConsumer, opts *consumerOptions) error {
	var stats consumerStats
	stats.queueName = qc.queueName
	consecutiveErrors := 0

	for {
		select {
		case <-ctx.Done():
			c.logger.Info().
				Str("queue", qc.queueName).
				Int("total_processed", stats.totalProcessed).
				Int("success", stats.success).
				Int("validation_errors", stats.validationErrors).
				Int("transient_errors", stats.transientErrors).
				Int("permanent_errors", stats.permanentErrors).
				Msg("Queue consumer shutting down")
			return ctx.Err()
		default:
		}

		// Receive messages from this queue
		messages, err := c.receiveMessagesFromURL(ctx, qc.queueURL, opts.maxMessages, opts.waitTime)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			consecutiveErrors++
			c.logger.Error().
				Str("queue", qc.queueName).
				Err(err).
				Msg("Failed to receive messages")
			if opts.onError != nil {
				opts.onError(err)
			}

			// Check if queue doesn't exist (e.g., LocalStack restarted)
			if isNonExistentQueueErr(err) && opts.createIfNotExists {
				c.logger.Warn().
					Str("queue", qc.queueName).
					Msg("Queue does not exist, attempting to recreate")

				// Clear cache and recreate queue
				if clearErr := c.resolver.ClearCache(ctx); clearErr != nil {
					c.logger.Warn().Err(clearErr).Msg("Failed to clear queue cache")
				}

				if newURL, createErr := c.resolver.CreateQueueWithDLQ(ctx, qc.queueName); createErr != nil {
					c.logger.Error().Err(createErr).Msg("Failed to recreate queue")
				} else {
					// Update the queue URL
					qc.queueURL = newURL
					c.logger.Info().
						Str("queue", qc.queueName).
						Str("url", newURL).
						Msg("Queue recreated successfully")
				}
			}

			// Apply backoff delay before retrying
			delay := calculateBackoffDelay(
				consecutiveErrors,
				opts.errorBackoff.initialDelay,
				opts.errorBackoff.maxDelay,
				opts.errorBackoff.multiplier,
			)
			if delay > 0 {
				c.logger.Debug().
					Str("queue", qc.queueName).
					Dur("backoff_delay", delay).
					Int("consecutive_errors", consecutiveErrors).
					Msg("Waiting before retry")
				if err := waitWithBackoff(ctx, delay); err != nil {
					return err
				}
			}
			continue
		}

		// Reset consecutive errors on successful receive
		consecutiveErrors = 0

		if len(messages) == 0 {
			continue
		}

		c.logger.Debug().
			Str("queue", qc.queueName).
			Int("count", len(messages)).
			Msg("Received messages")

		maxConc := max(opts.maxConcurrency, 1)

		sem := make(chan struct{}, maxConc)
		var wg sync.WaitGroup

		// Process each message concurrently
		for _, msg := range messages {
			wg.Add(1)
			sem <- struct{}{}

			q := urlQueueOps{c: c, url: qc.queueURL}
			go func(m contracts.Message) {
				defer wg.Done()
				defer func() { <-sem }()
				// Metrics and the handler's queue name use the queue URL here (unchanged behaviour).
				c.handleOne(ctx, m, opts, q, &stats, q.url, q.url)
			}(msg)
		}

		wg.Wait()

		// Check error rates periodically
		c.checkErrorRates(&stats)
	}
}

// receiveMessagesFromURL receives messages from a specific queue URL
func (c *Client) receiveMessagesFromURL(ctx context.Context, queueURL string, maxMessages, waitTime int) ([]contracts.Message, error) {
	if maxMessages > 10 {
		maxMessages = 10
	}

	result, err := c.sqsClient.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:              aws.String(queueURL),
		MaxNumberOfMessages:   int32(maxMessages),
		WaitTimeSeconds:       int32(waitTime),
		VisibilityTimeout:     int32(c.config.SQS.VisibilityTimeout),
		MessageAttributeNames: []string{"All"},
		AttributeNames:        []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameAll},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to receive messages: %w", err)
	}

	messages := make([]contracts.Message, len(result.Messages))
	for i, msg := range result.Messages {
		messages[i] = contracts.Message{
			MessageID:         aws.ToString(msg.MessageId),
			ReceiptHandle:     aws.ToString(msg.ReceiptHandle),
			Body:              aws.ToString(msg.Body),
			Attributes:        msg.Attributes,
			MessageAttributes: c.convertMessageAttributes(msg.MessageAttributes),
		}
	}

	return messages, nil
}

// deleteMessageWithURL deletes a message from a specific queue URL
func (c *Client) deleteMessageWithURL(ctx context.Context, queueURL, receiptHandle string) error {
	_, err := c.sqsClient.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(queueURL),
		ReceiptHandle: aws.String(receiptHandle),
	})
	if err != nil {
		return fmt.Errorf("failed to delete message: %w", err)
	}
	return nil
}

// changeVisibilityTimeoutWithURL changes the visibility timeout for a message
func (c *Client) changeVisibilityTimeoutWithURL(ctx context.Context, queueURL, receiptHandle string, timeout int) error {
	_, err := c.sqsClient.ChangeMessageVisibility(ctx, &sqs.ChangeMessageVisibilityInput{
		QueueUrl:          aws.String(queueURL),
		ReceiptHandle:     aws.String(receiptHandle),
		VisibilityTimeout: int32(timeout),
	})
	if err != nil {
		return fmt.Errorf("failed to change visibility timeout: %w", err)
	}
	return nil
}

// convertMessageAttributes converts SQS message attributes to contracts format
func (c *Client) convertMessageAttributes(attrs map[string]sqstypes.MessageAttributeValue) map[string]contracts.MessageAttribute {
	result := make(map[string]contracts.MessageAttribute)
	for k, v := range attrs {
		result[k] = contracts.MessageAttribute{
			DataType: aws.ToString(v.DataType),
			Value:    aws.ToString(v.StringValue),
		}
	}
	return result
}
