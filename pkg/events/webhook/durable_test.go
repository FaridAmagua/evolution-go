package webhook_producer

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func testProducer(db *gorm.DB) *durableProducer {
	sum := sha256.Sum256([]byte("synthetic-key"))
	block, _ := aes.NewCipher(sum[:])
	aead, _ := cipher.NewGCM(block)
	return &durableProducer{db: db, aead: aead, client: &http.Client{Timeout: time.Second}}
}
func testDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("EVOGO_WEBHOOK_TEST_DSN")
	if dsn == "" {
		t.Skip("requires disposable local PostgreSQL")
	}
	u, err := url.Parse(dsn)
	if err != nil || u.Hostname() != "127.0.0.1" || u.Path != "/evogo_webhook_test" {
		t.Fatal("refusing non-test database")
	}
	admin, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	schema := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if err = admin.Exec("CREATE SCHEMA " + schema).Error; err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	db, err := gorm.Open(postgres.Open(u.String()), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err = db.AutoMigrate(&Delivery{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool, _ := db.DB()
		_ = pool.Close()
		_ = admin.Exec("DROP SCHEMA " + schema + " CASCADE").Error
		pool, _ = admin.DB()
		_ = pool.Close()
	})
	return db
}
func TestDurableWebhookRestartAndResponseLoss(t *testing.T) {
	db := testDB(t)
	p := testProducer(db)
	var calls, actions atomic.Int32
	var seen sync.Map
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		id := body["id"]
		if _, loaded := seen.LoadOrStore(id, true); !loaded {
			actions.Add(1)
		}
		if calls.Load() == 1 {
			conn, _, _ := w.(http.Hijacker).Hijack()
			_ = conn.Close()
			return
		}
		w.WriteHeader(200)
	}))
	defer receiver.Close()
	payload := []byte(`{"event":"Message","id":"synthetic-1","instanceToken":"synthetic-private-token","data":{"Info":{"ID":"synthetic-1"}}}`)
	p.global = receiver.URL
	if err := p.Produce("instance.message", payload, receiver.URL, "synthetic-instance"); err != nil {
		t.Fatal(err)
	}
	if err := p.Produce("instance.message", payload, receiver.URL, "synthetic-instance"); err != nil {
		t.Fatal(err)
	}
	var rows []Delivery
	db.Find(&rows)
	if len(rows) != 1 {
		t.Fatalf("duplicate destinations/message created %d rows", len(rows))
	}
	if bytes.Contains(rows[0].Payload, []byte("synthetic-private-token")) {
		t.Fatal("plaintext persisted")
	}
	if err := p.dispatchOne(); err != nil {
		t.Fatal(err)
	}
	var row Delivery
	db.First(&row, "id = ?", rows[0].ID)
	if row.State != "queued" || row.Attempts != 1 || len(row.Payload) == 0 {
		t.Fatal("ambiguous webhook response was discarded")
	}
	// New producer, same persisted queue/key: receiver has already recorded the ID.
	restarted := testProducer(db)
	db.Model(&Delivery{}).Where("id = ?", row.ID).Update("available_at", time.Now().Add(-time.Second))
	if err := restarted.dispatchOne(); err != nil {
		t.Fatal(err)
	}
	if err := restarted.dispatchOne(); err != nil {
		t.Fatal(err)
	}
	var final Delivery
	db.First(&final, "id = ?", row.ID)
	if final.State != "done" || len(final.Payload) != 0 || calls.Load() != 2 || actions.Load() != 1 {
		t.Fatalf("bad recovery: state=%s requests=%d actions=%d", final.State, calls.Load(), actions.Load())
	}
}
func TestDurableWebhookLeaseAndExpiredClaim(t *testing.T) {
	db := testDB(t)
	p := testProducer(db)
	var calls atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		close(entered)
		<-release
		w.WriteHeader(200)
	}))
	defer receiver.Close()
	payload := []byte(`{"event":"Message","data":{"Info":{"ID":"lease-test"}}}`)
	if err := p.Produce("instance.message", payload, receiver.URL, "synthetic-instance"); err != nil {
		t.Fatal(err)
	}
	var row Delivery
	db.First(&row)
	// Simulated crash: an expired claim must be taken by a new worker.
	expired := time.Now().Add(-time.Second)
	db.Model(&row).Updates(map[string]any{"locked_until": expired, "lease": "dead-worker"})
	done := make(chan error, 1)
	go func() { done <- p.dispatchOne() }()
	<-entered
	if err := testProducer(db).dispatchOne(); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatal("two workers sent the same live lease")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
func TestConnectionObservationsAreNotPermanentlyDeduplicated(t *testing.T) {
	if deliveryKey("i", "https://example.invalid", []byte(`{"event":"Connected"}`)) == deliveryKey("i", "https://example.invalid", []byte(`{"event":"Connected"}`)) {
		t.Fatal("new connection observation incorrectly deduplicated")
	}
}
