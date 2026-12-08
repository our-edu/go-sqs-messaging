package sqsmessaging

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"

	"github.com/our-edu/go-sqs-messaging/internal/contracts"
	"github.com/our-edu/go-sqs-messaging/internal/messaging"
	"github.com/our-edu/go-sqs-messaging/internal/metrics"
	"github.com/our-edu/go-sqs-messaging/internal/storage"
	"github.com/our-edu/go-sqs-messaging/pkg/config"
	"github.com/our-edu/go-sqs-messaging/pkg/envelope"
)

const testEventType = "session.created"

// fakeQueue records the SQS calls of the processing path.
type fakeQueue struct {
	mu                sync.Mutex
	deletes           []string
	visibilityChanges []int
	ctxErrAtCall      []error
	timeLeftAtCall    []time.Duration
}

func (q *fakeQueue) record(ctx context.Context) {
	q.ctxErrAtCall = append(q.ctxErrAtCall, ctx.Err())
	left := time.Duration(-1)
	if dl, ok := ctx.Deadline(); ok {
		left = time.Until(dl)
	}
	q.timeLeftAtCall = append(q.timeLeftAtCall, left)
}

func (q *fakeQueue) ChangeVisibilityTimeout(ctx context.Context, receiptHandle string, timeout int) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.visibilityChanges = append(q.visibilityChanges, timeout)
	q.record(ctx)
	return nil
}

func (q *fakeQueue) DeleteMessage(ctx context.Context, receiptHandle string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.deletes = append(q.deletes, receiptHandle)
	q.record(ctx)
	return nil
}

// testStore uses the real Redis-backed lock (MarkProcessing, ProcessingTTL,
// ClearProcessing) on miniredis and fakes the database-backed parts.
type testStore struct {
	*storage.IdempotencyStore
	mu             sync.Mutex
	processed      map[string]bool
	markProcessing error // when set, returned instead of taking the lock
	isProcessedErr error
}

func (s *testStore) IsProcessed(ctx context.Context, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isProcessedErr != nil {
		return false, s.isProcessedErr
	}
	return s.processed[key], nil
}

func (s *testStore) MarkProcessing(ctx context.Context, key string) error {
	if s.markProcessing != nil {
		return s.markProcessing
	}
	return s.IdempotencyStore.MarkProcessing(ctx, key)
}

func (s *testStore) MarkProcessed(ctx context.Context, key, eventType, service string) error {
	s.mu.Lock()
	s.processed[key] = true
	s.mu.Unlock()
	return s.IdempotencyStore.ClearProcessing(ctx, key)
}

type testEnv struct {
	client *Client
	store  *testStore
	mr     *miniredis.Miniredis
	queue  *fakeQueue
	stats  *consumerStats
	opts   *consumerOptions
}

func newTestEnv(t *testing.T, handler contracts.EventHandler) *testEnv {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		rc.Close()
		mr.Close()
	})

	registry := messaging.NewEventRegistry()
	if handler != nil {
		registry.Register(testEventType, handler)
	}
	store := &testStore{
		IdempotencyStore: storage.NewIdempotencyStore(rc, nil, zerolog.Nop()),
		processed:        map[string]bool{},
	}
	c := &Client{
		config:           config.DefaultConfig(),
		logger:           zerolog.Nop(),
		metricsProvider:  metrics.NewNoopProvider(),
		eventRegistry:    registry,
		idempotencyStore: store,
	}
	return &testEnv{
		client: c,
		store:  store,
		mr:     mr,
		queue:  &fakeQueue{},
		stats:  &consumerStats{queueName: "test-queue"},
		opts:   &consumerOptions{},
	}
}

func testMessage(t *testing.T, receipt string) (contracts.Message, string) {
	t.Helper()
	env := envelope.Wrap(testEventType, map[string]any{"session_id": "abc"}, "new-timetable")
	body, err := env.ToJSON()
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	return contracts.Message{MessageID: "m-" + receipt, ReceiptHandle: receipt, Body: body}, env.GetIdempotencyKey()
}

// deliver runs one message the way both consumer loops do.
func (e *testEnv) deliver(ctx context.Context, m contracts.Message) {
	e.client.handleOne(ctx, m, e.opts, e.queue, e.stats, "test-queue", "test-queue")
}

func processingKey(key string) string { return "sqs:processing:" + key }

// A lock left behind by a consumer that died mid-message must not get the
// redelivered message deleted: it is kept and retried after the lock expires.
func TestProcessing_HeldLock_KeepsMessageAndDelaysIt(t *testing.T) {
	calls := 0
	e := newTestEnv(t, func(ctx context.Context, p map[string]any) error { calls++; return nil })
	m, key := testMessage(t, "r1")

	if err := e.mr.Set(processingKey(key), "1"); err != nil {
		t.Fatal(err)
	}
	e.mr.SetTTL(processingKey(key), 3*time.Minute)

	err := e.client.processMessage(context.Background(), m, e.opts, e.queue, "q", "q")
	if !IsTransientError(err) || !errors.Is(err, ErrMessageInProgress) {
		t.Fatalf("want transient ErrMessageInProgress, got %v", err)
	}
	e.client.handleProcessResult(context.Background(), e.queue, m, err, e.stats, e.opts)

	if calls != 0 {
		t.Fatalf("handler ran %d times while the lock was held", calls)
	}
	if len(e.queue.deletes) != 0 {
		t.Fatalf("message deleted while another consumer held the lock: %v", e.queue.deletes)
	}
	if len(e.queue.visibilityChanges) != 1 {
		t.Fatalf("want one visibility change, got %v", e.queue.visibilityChanges)
	}
	if got := e.queue.visibilityChanges[0]; got < 180 || got > 182 {
		t.Fatalf("want visibility ~ remaining lock TTL (181s), got %d", got)
	}
	if !e.mr.Exists(processingKey(key)) {
		t.Fatal("the other consumer's lock must not be cleared")
	}
	if e.stats.transientErrors != 0 {
		t.Fatalf("a held lock is not a failure, transientErrors = %d", e.stats.transientErrors)
	}

	// After the lock expires the retry is processed and deleted.
	e.mr.FastForward(3*time.Minute + time.Second)
	e.deliver(context.Background(), m)
	if calls != 1 || len(e.queue.deletes) != 1 {
		t.Fatalf("retry after lock expiry: handler calls=%d deletes=%v", calls, e.queue.deletes)
	}
}

// A lock without a readable TTL still keeps the message (short fallback delay).
func TestProcessing_HeldLockWithoutTTL_UsesFallbackDelay(t *testing.T) {
	e := newTestEnv(t, func(ctx context.Context, p map[string]any) error { return nil })
	m, key := testMessage(t, "r1")
	if err := e.mr.Set(processingKey(key), "1"); err != nil { // no expiry
		t.Fatal(err)
	}
	e.deliver(context.Background(), m)
	if len(e.queue.deletes) != 0 {
		t.Fatalf("message deleted: %v", e.queue.deletes)
	}
	if len(e.queue.visibilityChanges) != 1 || e.queue.visibilityChanges[0] != int(heldRetryFallback/time.Second) {
		t.Fatalf("want fallback visibility %v, got %v", heldRetryFallback, e.queue.visibilityChanges)
	}
}

// Only "already processed" deletes a message without running the handler.
func TestProcessing_AlreadyProcessed_Deletes(t *testing.T) {
	calls := 0
	e := newTestEnv(t, func(ctx context.Context, p map[string]any) error { calls++; return nil })
	m, key := testMessage(t, "r1")
	e.store.processed[key] = true

	e.deliver(context.Background(), m)

	if calls != 0 {
		t.Fatalf("handler ran for an already processed message")
	}
	if len(e.queue.deletes) != 1 || len(e.queue.visibilityChanges) != 0 {
		t.Fatalf("want one delete and no visibility change, got deletes=%v vis=%v", e.queue.deletes, e.queue.visibilityChanges)
	}
}

// A Redis failure while taking the lock is a storage error, not "someone else
// has it": the message must be kept for retry.
func TestProcessing_LockStorageError_KeepsMessage(t *testing.T) {
	calls := 0
	e := newTestEnv(t, func(ctx context.Context, p map[string]any) error { calls++; return nil })
	e.store.markProcessing = errors.New("dial tcp: connection refused")
	m, _ := testMessage(t, "r1")

	e.deliver(context.Background(), m)

	if calls != 0 || len(e.queue.deletes) != 0 {
		t.Fatalf("handler calls=%d deletes=%v, want 0 and none", calls, e.queue.deletes)
	}
	if e.stats.transientErrors != 1 {
		t.Fatalf("want a transient error, got stats %+v", e.stats)
	}
}

func TestProcessing_Success_DeletesAndReleasesLock(t *testing.T) {
	e := newTestEnv(t, func(ctx context.Context, p map[string]any) error { return nil })
	m, key := testMessage(t, "r1")

	e.deliver(context.Background(), m)

	if len(e.queue.deletes) != 1 {
		t.Fatalf("want delete, got %v", e.queue.deletes)
	}
	if !e.store.processed[key] {
		t.Fatal("not marked processed")
	}
	if e.mr.Exists(processingKey(key)) {
		t.Fatal("processing lock not released")
	}
}

// A panicking handler must not kill the process: the panic is recovered, the
// message is kept, the lock is released and the next delivery is processed.
func TestProcessing_HandlerPanic_RecoveredAndRetried(t *testing.T) {
	calls := 0
	e := newTestEnv(t, func(ctx context.Context, p map[string]any) error {
		calls++
		if calls == 1 {
			var m map[string]int
			m["boom"] = 1 // nil map write panics
		}
		return nil
	})
	m, key := testMessage(t, "r1")

	err := e.client.processMessage(context.Background(), m, e.opts, e.queue, "q", "q")
	if !IsTransientError(err) {
		t.Fatalf("want transient error after panic, got %v", err)
	}
	e.client.handleProcessResult(context.Background(), e.queue, m, err, e.stats, e.opts)

	if len(e.queue.deletes) != 0 {
		t.Fatalf("message deleted after a panic: %v", e.queue.deletes)
	}
	if e.mr.Exists(processingKey(key)) {
		t.Fatal("processing lock left behind after a panic")
	}

	// Redelivery is processed normally.
	e.deliver(context.Background(), m)
	if calls != 2 || len(e.queue.deletes) != 1 {
		t.Fatalf("retry after panic: calls=%d deletes=%v", calls, e.queue.deletes)
	}
}

// A panic outside the handler (here a user callback) is contained too.
func TestProcessing_CallbackPanic_Contained(t *testing.T) {
	e := newTestEnv(t, func(ctx context.Context, p map[string]any) error { return nil })
	e.opts.onMessageStart = func(Message) { panic("callback bug") }
	m, _ := testMessage(t, "r1")

	e.deliver(context.Background(), m) // must not panic

	if len(e.queue.deletes) != 0 {
		t.Fatalf("message deleted after a panic: %v", e.queue.deletes)
	}
}

// A handler that fails releases the lock even when the consumer's context
// was cancelled meanwhile (shutdown), so the redelivery is not blocked.
func TestProcessing_FailureDuringShutdown_ReleasesLock(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	e := newTestEnv(t, func(hctx context.Context, p map[string]any) error {
		cancel()
		return errors.New("upstream unavailable")
	})
	m, key := testMessage(t, "r1")

	e.deliver(ctx, m)

	if e.mr.Exists(processingKey(key)) {
		t.Fatal("processing lock left behind after a failure during shutdown")
	}
	if len(e.queue.deletes) != 0 {
		t.Fatalf("failed message deleted: %v", e.queue.deletes)
	}
}

// A message whose handler finished just as shutdown started is still deleted,
// on a context that is not cancelled.
func TestProcessing_SuccessDuringShutdown_StillDeleted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	e := newTestEnv(t, func(hctx context.Context, p map[string]any) error { return nil })
	e.opts.onMessageEnd = func(Message, error) { cancel() }
	m, _ := testMessage(t, "r1")

	e.deliver(ctx, m)

	if len(e.queue.deletes) != 1 {
		t.Fatalf("want delete, got %v", e.queue.deletes)
	}
	if e.queue.ctxErrAtCall[0] != nil {
		t.Fatalf("delete ran on a cancelled context: %v", e.queue.ctxErrAtCall[0])
	}
}

func TestVisibilitySeconds(t *testing.T) {
	cases := []struct {
		in   time.Duration
		want int
	}{
		{0, 1},
		{-time.Second, 1},
		{1500 * time.Millisecond, 2},
		{181 * time.Second, 181},
		{24 * time.Hour, 43200},
	}
	for _, c := range cases {
		if got := visibilitySeconds(c.in); got != c.want {
			t.Errorf("visibilitySeconds(%v) = %d, want %d", c.in, got, c.want)
		}
	}
}

// onError (v1.0.0 behaviour) is called for a recovered panic, but not for a
// message that is only waiting for another consumer's lock.
func TestProcessing_OnError_PanicReportedHeldLockNot(t *testing.T) {
	e := newTestEnv(t, func(ctx context.Context, p map[string]any) error { panic("boom") })
	var reported []error
	e.opts.onError = func(err error) { reported = append(reported, err) }

	m, key := testMessage(t, "r1")
	e.deliver(context.Background(), m)
	if len(reported) != 1 || !IsTransientError(reported[0]) {
		t.Fatalf("want one transient onError for the panic, got %v", reported)
	}

	reported = nil
	if err := e.mr.Set(processingKey(key), "1"); err != nil {
		t.Fatal(err)
	}
	e.mr.SetTTL(processingKey(key), time.Minute)
	e.deliver(context.Background(), m)
	if len(reported) != 0 {
		t.Fatalf("held lock must not be reported as an error, got %v", reported)
	}
}

// A slow onError callback must not use up the time of the delete that follows it.
func TestProcessing_SlowOnError_DeleteGetsFullAckTime(t *testing.T) {
	e := newTestEnv(t, func(ctx context.Context, p map[string]any) error {
		return NewValidationError("bad payload", nil)
	})
	e.opts.onError = func(error) { time.Sleep(300 * time.Millisecond) }
	m, _ := testMessage(t, "r1")

	e.deliver(context.Background(), m)

	if len(e.queue.deletes) != 1 {
		t.Fatalf("want delete after validation error, got %v", e.queue.deletes)
	}
	if left := e.queue.timeLeftAtCall[0]; left < ackTimeout-200*time.Millisecond {
		t.Fatalf("delete started with %v of its %v window left; the callback used it up", left, ackTimeout)
	}
}
