package stockhold_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	stockholdv1 "stockhold/gen/stockhold/v1"
	"stockhold/internal/grpcapi"
	"stockhold/internal/outbox"
	"stockhold/internal/stockhold"
)

func testStore(t *testing.T) *stockhold.Store {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to a dedicated database ending in _test")
	}
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("TEST_DATABASE_URL must be a PostgreSQL connection URL")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil || !strings.HasSuffix(config.ConnConfig.Database, "_test") {
		t.Fatal("TEST_DATABASE_URL must point to a dedicated *_test database")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	admin, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := "stockhold_test_" + strings.ToLower(rand.Text())
	identifier := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+identifier); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+identifier+" CASCADE"); err != nil {
			t.Errorf("remove test schema: %v", err)
		}
	})
	params := u.Query()
	params.Del("options")
	params.Set("search_path", schema)
	params.Set("application_name", schema)
	u.RawQuery = params.Encode()
	t.Setenv("TEST_DATABASE_URL", u.String())
	probe := openTestPool(t, ctx)
	var actualSchema string
	if err := probe.QueryRow(ctx, "SELECT current_schema()").Scan(&actualSchema); err != nil || actualSchema != schema {
		t.Fatalf("test connection must use its isolated schema: %q, %v", actualSchema, err)
	}
	s, err := stockhold.Open(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestReservationLifecycle(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	if _, err := s.CreateItem(ctx, "CAM-01", "Camera", 10); err != nil {
		t.Fatal(err)
	}
	r, replay, err := s.Reserve(ctx, "CAM-01", 4, time.Minute, "order-0001", now)
	if err != nil || replay {
		t.Fatalf("reserve: %v, replay=%v", err, replay)
	}
	again, replay, err := s.Reserve(ctx, "cam-01", 4, time.Minute, "order-0001", now)
	if err != nil || !replay || again.ID != r.ID || !again.ExpiresAt.Equal(r.ExpiresAt) {
		t.Fatalf("replay: %+v, %v", again, err)
	}
	if _, _, err := s.Reserve(ctx, "CAM-01", 5, time.Minute, "order-0001", now); !errors.Is(err, stockhold.ErrConflict) {
		t.Fatalf("key conflict: %v", err)
	}
	item, err := s.GetItem(ctx, "CAM-01")
	if err != nil || item.Available != 6 || item.OnHand != 10 {
		t.Fatalf("after hold: %+v, %v", item, err)
	}
	confirmed, err := s.Transition(ctx, r.ID, "confirm", now)
	if err != nil || confirmed.Status != "confirmed" {
		t.Fatalf("confirm: %+v, %v", confirmed, err)
	}
	if _, err := s.Transition(ctx, r.ID, "confirm", now); err != nil {
		t.Fatalf("repeat confirm: %v", err)
	}
	if _, err := s.Transition(ctx, r.ID, "cancel", now); !errors.Is(err, stockhold.ErrConflict) {
		t.Fatalf("cancel confirmed: %v", err)
	}
	item, _ = s.GetItem(ctx, "CAM-01")
	if item.Available != 6 || item.OnHand != 6 {
		t.Fatalf("after confirm: %+v", item)
	}
	if _, _, err := s.Reserve(ctx, "CAM-01", 7, time.Minute, "order-0002", now); !errors.Is(err, stockhold.ErrInsufficient) {
		t.Fatalf("oversell: %v", err)
	}
	item, replay, err = s.Restock(ctx, "CAM-01", 3, "receipt-0001")
	if err != nil || replay || item.Available != 9 || item.OnHand != 9 {
		t.Fatalf("restock: %+v, replay=%v, %v", item, replay, err)
	}
	_, replay, err = s.Restock(ctx, "CAM-01", 3, "receipt-0001")
	if err != nil || !replay {
		t.Fatalf("restock replay: %v, replay=%v", err, replay)
	}
	if _, _, err := s.Restock(ctx, "CAM-01", 4, "receipt-0001"); !errors.Is(err, stockhold.ErrConflict) {
		t.Fatalf("restock key conflict: %v", err)
	}
	r2, _, err := s.Reserve(ctx, "CAM-01", 2, time.Minute, "order-0003", now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Transition(ctx, r2.ID, "cancel", now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Transition(ctx, r2.ID, "cancel", now); err != nil {
		t.Fatal(err)
	}
	item, _ = s.GetItem(ctx, "CAM-01")
	if item.Available != 9 || item.OnHand != 9 {
		t.Fatalf("after cancel: %+v", item)
	}
}

func TestConcurrentReservationsAndExpiry(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	if _, err := s.CreateItem(ctx, "SKU-01", "Widget", 100); err != nil {
		t.Fatal(err)
	}
	const attempts = 40
	var wg sync.WaitGroup
	results := make(chan error, attempts)
	for i := range attempts {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _, err := s.Reserve(ctx, "SKU-01", 3, 10*time.Minute, fmt.Sprintf("hold-%08d", i), now)
			results <- err
		}(i)
	}
	wg.Wait()
	close(results)
	accepted, rejected := 0, 0
	for err := range results {
		switch {
		case err == nil:
			accepted++
		case errors.Is(err, stockhold.ErrInsufficient):
			rejected++
		default:
			t.Fatalf("unexpected concurrent error: %v", err)
		}
	}
	if accepted != 33 || rejected != 7 {
		t.Fatalf("accepted=%d rejected=%d", accepted, rejected)
	}
	item, err := s.GetItem(ctx, "SKU-01")
	if err != nil || item.Available != 1 || item.OnHand != 100 {
		t.Fatalf("stock after race: %+v, %v", item, err)
	}
	n, err := s.ExpirePending(ctx, now.Add(11*time.Minute), 100)
	if err != nil || n != 33 {
		t.Fatalf("expired=%d, %v", n, err)
	}
	item, _ = s.GetItem(ctx, "SKU-01")
	if item.Available != 100 || item.OnHand != 100 {
		t.Fatalf("stock after expiry: %+v", item)
	}
}

func TestConcurrentSameKeyAndExpiredConfirm(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	if _, err := s.CreateItem(ctx, "SKU-02", "Widget", 3); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	ids := make(chan string, 20)
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, _, err := s.Reserve(ctx, "SKU-02", 2, time.Minute, "shared-key-001", now)
			if err != nil {
				ids <- "ERROR:" + err.Error()
				return
			}
			ids <- r.ID
		}()
	}
	wg.Wait()
	close(ids)
	first := ""
	for id := range ids {
		if first == "" {
			first = id
		}
		if id != first {
			t.Fatalf("different results for same key: %s vs %s", first, id)
		}
	}
	item, _ := s.GetItem(ctx, "SKU-02")
	if item.Available != 1 {
		t.Fatalf("same key reserved more than once: %+v", item)
	}
	if _, err := s.Transition(ctx, first, "confirm", now.Add(2*time.Minute)); !errors.Is(err, stockhold.ErrExpired) {
		t.Fatalf("late confirm: %v", err)
	}
	item, _ = s.GetItem(ctx, "SKU-02")
	if item.Available != 3 {
		t.Fatalf("expired stock not restored: %+v", item)
	}
}

func TestConcurrentExpiryBatchesLockItemsInTheSameOrder(t *testing.T) {
	s := testStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	p := openTestPool(t, ctx)
	now := time.Now().UTC()
	for _, sku := range []string{"LOCK-A", "LOCK-B"} {
		if _, err := s.CreateItem(ctx, sku, sku, 2); err != nil {
			t.Fatal(err)
		}
	}
	for i, sku := range []string{"LOCK-A", "LOCK-B", "LOCK-B", "LOCK-A"} {
		key := fmt.Sprintf("expiry-batch-%d", i)
		start := now.Add(time.Duration(i-10) * time.Second)
		if _, _, err := s.Reserve(ctx, sku, 1, time.Second, key, start); err != nil {
			t.Fatal(err)
		}
	}
	firstItem, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer firstItem.Rollback(ctx)
	secondItem, err := p.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer secondItem.Rollback(ctx)
	if _, err := firstItem.Exec(ctx, `SELECT sku FROM items WHERE sku='LOCK-A' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	if _, err := secondItem.Exec(ctx, `SELECT sku FROM items WHERE sku='LOCK-B' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for worker := 1; worker <= 2; worker++ {
		go func() {
			n, err := s.ExpirePending(ctx, now, 2)
			if err == nil && n != 2 {
				err = fmt.Errorf("expired %d reservations, want 2", n)
			}
			results <- err
		}()
		// Wait for this worker to lock its reservation rows and reach the item update.
		for {
			var waiting int
			err := p.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
				WHERE datname=current_database() AND wait_event_type='Lock'
				AND query LIKE 'UPDATE items SET available=available+%'`).Scan(&waiting)
			if err != nil {
				t.Fatal(err)
			}
			if waiting == worker {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if err := firstItem.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := secondItem.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	for _, sku := range []string{"LOCK-A", "LOCK-B"} {
		item, err := s.GetItem(ctx, sku)
		if err != nil || item.Available != 2 || item.OnHand != 2 {
			t.Fatalf("stock after concurrent expiry: %+v, %v", item, err)
		}
	}
}

func TestReadExpiryAndMissingResources(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	now := time.Now().UTC().Add(time.Hour)
	if _, err := s.CreateItem(ctx, "READ-01", "Reader", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateItem(ctx, "READ-01", "Reader", 2); !errors.Is(err, stockhold.ErrExists) {
		t.Fatalf("duplicate item: %v", err)
	}
	r, _, err := s.Reserve(ctx, "READ-01", 1, time.Second, "read-expire-001", now.Add(-2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	current, err := s.GetReservation(ctx, r.ID, now)
	if err != nil || current.Status != "expired" {
		t.Fatalf("expired read: %+v, %v", current, err)
	}
	current, err = s.GetReservation(ctx, r.ID, now)
	if err != nil || current.Status != "expired" {
		t.Fatalf("repeated read: %+v, %v", current, err)
	}
	item, _ := s.GetItem(ctx, "READ-01")
	if item.Available != 2 {
		t.Fatalf("stock not returned: %+v", item)
	}
	if _, err := s.GetReservation(ctx, "00000000-0000-4000-8000-000000000000", now); !errors.Is(err, stockhold.ErrNotFound) {
		t.Fatalf("missing reservation: %v", err)
	}
	if _, err := s.GetItem(ctx, "NONE-01"); !errors.Is(err, stockhold.ErrNotFound) {
		t.Fatalf("missing item: %v", err)
	}
	if _, _, err := s.Restock(ctx, "NONE-01", 1, "missing-restock-001"); !errors.Is(err, stockhold.ErrNotFound) {
		t.Fatalf("missing restock: %v", err)
	}
	if _, _, err := s.Reserve(ctx, "NONE-01", 1, time.Minute, "missing-reserve-001", now); !errors.Is(err, stockhold.ErrNotFound) {
		t.Fatalf("missing reserve: %v", err)
	}
}

func TestConfirmationWaitsPastDeadline(t *testing.T) {
	for _, source := range []struct{ name, query string }{
		{"reservation", "SELECT id FROM reservations WHERE id=$1 FOR UPDATE"},
		{"inventory", "SELECT sku FROM items WHERE sku=$1 FOR NO KEY UPDATE"},
	} {
		t.Run(source.name, func(t *testing.T) {
			testConfirmationWaitsPastDeadline(t, source.name, source.query)
		})
	}
}

func testConfirmationWaitsPastDeadline(t *testing.T, source, lockQuery string) {
	t.Helper()
	s := testStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	if _, err := s.CreateItem(ctx, "LOCK-01", "Locked item", 1); err != nil {
		t.Fatal(err)
	}
	r, _, err := s.Reserve(ctx, "LOCK-01", 1, 2*time.Second, "lock-deadline-001", time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	pool := openTestPool(t, ctx)
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	argument := r.ID
	if source == "inventory" {
		argument = r.SKU
	}
	if _, err := lock.Exec(ctx, lockQuery, argument); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := s.Transition(ctx, r.ID, "confirm", time.Time{}); done <- err }()
	var blocked bool
	for time.Now().Before(r.ExpiresAt) {
		if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE application_name = current_setting('application_name') AND wait_event_type = 'Lock')`).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !blocked || !time.Now().Before(r.ExpiresAt) {
		t.Fatal("confirmation did not contend for the lock before the deadline")
	}
	if wait := time.Until(r.ExpiresAt.Add(100 * time.Millisecond)); wait > 0 {
		time.Sleep(wait)
	}
	if err := lock.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, stockhold.ErrExpired) {
			t.Fatalf("confirmation after deadline: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("confirmation remained blocked")
	}
	item, _ := s.GetItem(ctx, "LOCK-01")
	if item.Available != 1 || item.OnHand != 1 {
		t.Fatalf("stock after deadline: %+v", item)
	}
}

func TestExpiredReservationReplayReleasesStockOnce(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	now := time.Now().UTC()
	const sku = "RETRY-01"
	const key = "retry-expiry-001"
	if _, err := s.CreateItem(ctx, sku, "Test item", 3); err != nil {
		t.Fatal(err)
	}
	first, _, err := s.Reserve(ctx, sku, 2, time.Minute, key, now)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		r, replayed, err := s.Reserve(ctx, sku, 2, time.Minute, key, now.Add(2*time.Minute))
		if err != nil || !replayed || r.ID != first.ID || r.Status != "expired" {
			t.Fatalf("expired replay: %+v, replay=%v, error=%v", r, replayed, err)
		}
	}
	if _, err := s.Transition(ctx, first.ID, "confirm", now.Add(2*time.Minute)); !errors.Is(err, stockhold.ErrExpired) {
		t.Fatalf("confirm expired reservation: %v", err)
	}
	item, err := s.GetItem(ctx, sku)
	if err != nil || item.Available != 3 || item.OnHand != 3 {
		t.Fatalf("stock after expiry: %+v, %v", item, err)
	}
	if pending, err := s.PendingOutbox(ctx); err != nil || pending != 3 {
		t.Fatalf("outbox must contain one expiration: pending=%d, error=%v", pending, err)
	}
}

func TestGRPCFlowAndValidation(t *testing.T) {
	s := testStore(t)
	listener := bufconn.Listen(1 << 20)
	server := grpcapi.New(s, "local-test-api-key-123", slog.New(slog.NewTextHandler(io.Discard, nil)))
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	connection, err := grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	client := stockholdv1.NewStockholdServiceClient(connection)
	ctx := context.Background()
	_, err = client.GetItem(ctx, &stockholdv1.GetItemRequest{Sku: "RPC-01"})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing auth: %v", err)
	}
	health, err := grpc_health_v1.NewHealthClient(connection).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil || health.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("health: %+v, %v", health, err)
	}
	_, err = grpc_health_v1.NewHealthClient(connection).Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "unknown"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("unknown health service: %v", err)
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "x-api-key", "local-test-api-key-123")
	_, err = client.CreateItem(ctx, &stockholdv1.CreateItemRequest{
		Sku: "rpc-01", Name: "Invalid\x00name", Quantity: 2,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid item name: %v", err)
	}
	item, err := client.CreateItem(ctx, &stockholdv1.CreateItemRequest{Sku: "rpc-01", Name: "Sensor", Quantity: 2})
	if err != nil || item.GetSku() != "RPC-01" {
		t.Fatalf("create: %+v, %v", item, err)
	}
	_, err = client.Reserve(ctx, &stockholdv1.ReserveRequest{Sku: "RPC-01", Quantity: 2, TtlSeconds: 0, IdempotencyKey: "rpc-invalid-001"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid TTL: %v", err)
	}
	_, err = client.Reserve(ctx, &stockholdv1.ReserveRequest{Sku: "RPC-01", Quantity: 3, TtlSeconds: 60, IdempotencyKey: "rpc-overstock-001"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("oversell: %v", err)
	}
	request := &stockholdv1.ReserveRequest{Sku: "RPC-01", Quantity: 2, TtlSeconds: 60, IdempotencyKey: "rpc-order-001"}
	reserved, err := client.Reserve(ctx, request)
	if err != nil || reserved.GetReplayed() {
		t.Fatalf("reserve: %+v, %v", reserved, err)
	}
	again, err := client.Reserve(ctx, request)
	if err != nil || !again.GetReplayed() || again.GetReservation().GetId() != reserved.GetReservation().GetId() {
		t.Fatalf("replay: %+v, %v", again, err)
	}
	id := reserved.GetReservation().GetId()
	read, err := client.GetReservation(ctx, &stockholdv1.GetReservationRequest{Id: id})
	if err != nil || read.GetStatus() != stockholdv1.ReservationStatus_RESERVATION_STATUS_PENDING {
		t.Fatalf("read: %+v, %v", read, err)
	}
	confirmed, err := client.Confirm(ctx, &stockholdv1.ChangeReservationRequest{Id: id})
	if err != nil || confirmed.GetStatus() != stockholdv1.ReservationStatus_RESERVATION_STATUS_CONFIRMED {
		t.Fatalf("confirm: %+v, %v", confirmed, err)
	}
	item, err = client.GetItem(ctx, &stockholdv1.GetItemRequest{Sku: "RPC-01"})
	if err != nil || item.GetOnHand() != 0 || item.GetAvailable() != 0 {
		t.Fatalf("stock after confirm: %+v, %v", item, err)
	}
	restocked, err := client.Restock(ctx, &stockholdv1.RestockRequest{Sku: "RPC-01", Quantity: 3, IdempotencyKey: "rpc-restock-001"})
	if err != nil || restocked.GetReplayed() {
		t.Fatalf("restock: %+v, %v", restocked, err)
	}
	restocked, err = client.Restock(ctx, &stockholdv1.RestockRequest{Sku: "RPC-01", Quantity: 3, IdempotencyKey: "rpc-restock-001"})
	if err != nil || !restocked.GetReplayed() || restocked.GetItem().GetAvailable() != 3 {
		t.Fatalf("restock replay: %+v, %v", restocked, err)
	}
	_, err = client.GetReservation(ctx, &stockholdv1.GetReservationRequest{Id: "bad-id"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid ID: %v", err)
	}
}

func TestOutboxEventsAndLeases(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	if _, err := s.CreateItem(ctx, "EVENT-01", "Event item", 5); err != nil {
		t.Fatal(err)
	}
	r, _, err := s.Reserve(ctx, "EVENT-01", 2, time.Minute, "event-order-001", now)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Reserve(ctx, "EVENT-01", 2, time.Minute, "event-order-001", now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Transition(ctx, r.ID, "confirm", now); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Restock(ctx, "EVENT-01", 1, "event-restock-001"); err != nil {
		t.Fatal(err)
	}
	pending, err := s.PendingOutbox(ctx)
	if err != nil || pending != 4 {
		t.Fatalf("pending=%d, %v", pending, err)
	}
	seen := map[string]bool{}
	for sequence := int64(1); sequence <= 4; sequence++ {
		events, err := s.ClaimOutbox(ctx, now.Add(time.Second), 10, 30*time.Second)
		if err != nil || len(events) != 1 {
			t.Fatalf("claimed=%d at sequence %d, %v", len(events), sequence, err)
		}
		event := events[0]
		if event.Sequence != sequence {
			t.Fatalf("sequence=%d want=%d", event.Sequence, sequence)
		}
		if sequence == 1 {
			blocked, err := s.ClaimOutbox(ctx, now.Add(time.Second), 10, 30*time.Second)
			if err != nil || len(blocked) != 0 {
				t.Fatalf("later event bypassed first lease: %d, %v", len(blocked), err)
			}
		}
		var payload map[string]any
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			t.Fatal(err)
		}
		if payload["event_id"] != event.ID || payload["type"] != event.Type || payload["aggregate_sequence"] != float64(sequence) {
			t.Fatalf("bad event payload: %+v", payload)
		}
		seen[event.Type] = true
		if err := s.MarkPublished(ctx, event.ID, event.Token, now.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	for _, eventType := range []string{"stock.item_created", "reservation.created", "reservation.confirmed", "stock.restocked"} {
		if !seen[eventType] {
			t.Fatalf("missing %s event", eventType)
		}
	}
	pending, err = s.PendingOutbox(ctx)
	if err != nil || pending != 0 {
		t.Fatalf("pending after ack=%d, %v", pending, err)
	}
}

type flakyPublisher struct {
	failures int
	ids      []string
}

type blockingPublisher struct{ started chan struct{} }

func (p blockingPublisher) Publish(ctx context.Context, _ stockhold.OutboxEvent) error {
	close(p.started)
	<-ctx.Done()
	return ctx.Err()
}

func TestOutboxReleasesLeaseOnShutdown(t *testing.T) {
	s := testStore(t)
	ctx := t.Context()
	if _, err := s.CreateItem(ctx, "SHUTDOWN-01", "Shutdown probe", 1); err != nil {
		t.Fatal(err)
	}
	worker, cancel := context.WithCancel(ctx)
	defer cancel()
	publisher := blockingPublisher{started: make(chan struct{})}
	dispatcher := &outbox.Dispatcher{Store: s, Publisher: publisher, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	done := make(chan error, 1)
	go func() {
		_, err := dispatcher.DispatchOnce(worker)
		done <- err
	}()
	select {
	case <-publisher.started:
		cancel()
	case <-time.After(5 * time.Second):
		t.Fatal("publisher did not start")
	}
	if err := <-done; err != nil {
		t.Fatalf("record canceled attempt: %v", err)
	}
	pool := openTestPool(t, ctx)
	var released bool
	var lastError string
	if err := pool.QueryRow(ctx, `SELECT locked_until IS NULL AND lock_token IS NULL, last_error
		FROM outbox_events WHERE aggregate_key='SHUTDOWN-01'`).Scan(&released, &lastError); err != nil {
		t.Fatal(err)
	}
	if !released || lastError != context.Canceled.Error() {
		t.Fatalf("shutdown retained lease or lost retry information: released=%v error=%q", released, lastError)
	}
}

func (p *flakyPublisher) Publish(_ context.Context, event stockhold.OutboxEvent) error {
	p.ids = append(p.ids, event.ID)
	if p.failures > 0 {
		p.failures--
		return errors.New("broker unavailable")
	}
	return nil
}

func TestOutboxRetryAndLeaseRecovery(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	if _, err := s.CreateItem(ctx, "RETRY-01", "Retry item", 2); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Reserve(ctx, "RETRY-01", 1, time.Minute, "retry-order-001", now); err != nil {
		t.Fatal(err)
	}
	publisher := &flakyPublisher{failures: 1}
	dispatcher := &outbox.Dispatcher{Store: s, Publisher: publisher, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	n, err := dispatcher.DispatchOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("failed dispatch: n=%d err=%v", n, err)
	}
	n, err = dispatcher.DispatchOnce(ctx)
	if err != nil || n != 0 {
		t.Fatalf("retry ignored delay: n=%d err=%v", n, err)
	}
	pool, err := pgxpool.New(ctx, os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, `UPDATE outbox_events SET available_at=now()-interval '1 second' WHERE published_at IS NULL`); err != nil {
		t.Fatal(err)
	}
	n, err = dispatcher.DispatchOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("retried dispatch: n=%d err=%v", n, err)
	}
	if len(publisher.ids) != 2 || publisher.ids[0] != publisher.ids[1] {
		t.Fatalf("event ID changed across retry: %+v", publisher.ids)
	}
	n, err = dispatcher.DispatchOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("next event did not follow retry: n=%d err=%v", n, err)
	}
	pending, err := s.PendingOutbox(ctx)
	if err != nil || pending != 0 {
		t.Fatalf("pending=%d, %v", pending, err)
	}
	if _, _, err := s.Reserve(ctx, "RETRY-01", 1, time.Minute, "retry-order-002", now); err != nil {
		t.Fatal(err)
	}
	first, err := s.ClaimOutbox(ctx, now.Add(time.Second), 1, time.Second)
	if err != nil || len(first) != 1 {
		t.Fatalf("first lease: %d, %v", len(first), err)
	}
	second, err := s.ClaimOutbox(ctx, now.Add(3*time.Second), 1, time.Second)
	if err != nil || len(second) != 1 || second[0].ID != first[0].ID {
		t.Fatalf("reclaimed lease: %+v, %v", second, err)
	}
	if err := s.MarkPublished(ctx, first[0].ID, first[0].Token, now.Add(3*time.Second)); !errors.Is(err, stockhold.ErrConflict) {
		t.Fatalf("old lease accepted: %v", err)
	}
	if err := s.MarkPublished(ctx, second[0].ID, second[0].Token, now.Add(3*time.Second)); err != nil {
		t.Fatal(err)
	}
}

func TestOutboxRecordsLongUnicodeErrorsAndReleasesLease(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	p := openTestPool(t, ctx)
	if _, err := s.CreateItem(ctx, "BROKER-01", "Sensor", 1); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Add(time.Second)
	events, err := s.ClaimOutbox(ctx, now, 1, 30*time.Second)
	if err != nil || len(events) != 1 {
		t.Fatalf("claim: %v, %v", events, err)
	}
	event := events[0]
	next := now.Add(time.Second)
	message := "\x00" + strings.Repeat("a", 495) + "\U0001F680 after the byte limit"
	if err := s.MarkFailed(ctx, event.ID, event.Token, next, errors.New(message)); err != nil {
		t.Fatal(err)
	}
	var stored string
	if err := p.QueryRow(ctx, `SELECT last_error FROM outbox_events WHERE id=$1`, event.ID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if want := "\uFFFD" + strings.Repeat("a", 495); stored != want {
		t.Fatalf("unexpected stored error: %q", stored)
	}
	events, err = s.ClaimOutbox(ctx, next, 1, 30*time.Second)
	if err != nil || len(events) != 1 || events[0].ID != event.ID || events[0].Token == event.Token {
		t.Fatalf("reclaim at retry time: %v, %v", events, err)
	}
}

func openTestPool(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()
	p, err := pgxpool.New(ctx, os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func TestKafkaDelivery(t *testing.T) {
	brokers := os.Getenv("TEST_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("set TEST_KAFKA_BROKERS to verify delivery through a Kafka-compatible broker")
	}
	s := testStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	sku := fmt.Sprintf("KAFKA-%d", time.Now().UnixNano())
	if _, err := s.CreateItem(ctx, sku, "Broker test item", 4); err != nil {
		t.Fatal(err)
	}
	publisher := outbox.NewKafkaPublisher(brokers)
	defer publisher.Close()
	dispatcher := &outbox.Dispatcher{Store: s, Publisher: publisher, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := dispatcher.DispatchOnce(ctx); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		pending, err := s.PendingOutbox(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			break
		}
		// A new topic can exist before the broker can publish to its leader.
		select {
		case <-ctx.Done():
			t.Fatalf("broker did not acknowledge outbox event: %v", ctx.Err())
		case <-ticker.C:
		}
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: strings.Split(brokers, ","), Topic: stockhold.EventsTopic,
		GroupID:     fmt.Sprintf("stockhold-test-%d", time.Now().UnixNano()),
		StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 1 << 20,
	})
	defer reader.Close()
	for {
		message, err := reader.ReadMessage(ctx)
		if err != nil {
			t.Fatalf("read published event: %v", err)
		}
		if string(message.Key) != sku {
			continue
		}
		var payload map[string]any
		if err := json.Unmarshal(message.Value, &payload); err != nil {
			t.Fatal(err)
		}
		if payload["type"] != "stock.item_created" || payload["sku"] != sku || payload["aggregate_sequence"] != float64(1) {
			t.Fatalf("unexpected broker payload: %+v", payload)
		}
		if id, ok := payload["event_id"].(string); !ok || id == "" {
			t.Fatal("event ID missing from broker payload")
		}
		return
	}
}
