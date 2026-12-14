package webhook_producer

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Payloads contain private messages and instance credentials: encrypt before SQL.
type Delivery struct {
	ID          string `gorm:"type:uuid;primaryKey"`
	DedupeKey   string `gorm:"uniqueIndex;size:64"`
	InstanceID  string `gorm:"index;size:64"`
	Destination []byte
	Payload     []byte
	State       string `gorm:"index:delivery_due;size:24"`
	Attempts    int
	AvailableAt time.Time `gorm:"index:delivery_due"`
	LockedUntil *time.Time
	Lease       string `gorm:"size:36"`
	LastError   string `gorm:"size:80"`
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

func (Delivery) TableName() string { return "webhook_deliveries" }

type durableProducer struct {
	db     *gorm.DB
	global string
	aead   cipher.AEAD
	client *http.Client
	logger *logger_wrapper.LoggerManager
}

func NewDurableWebhookProducer(db *gorm.DB, global, key string, logger *logger_wrapper.LoggerManager) (producer_interfaces.Producer, error) {
	if len(key) < 16 {
		return nil, fmt.Errorf("durable webhook encryption requires a configured global API key")
	}
	sum := sha256.Sum256([]byte("evolution-go/webhook-outbox/v1/" + key))
	block, err := aes.NewCipher(sum[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if err = db.AutoMigrate(&Delivery{}); err != nil {
		return nil, err
	}
	p := &durableProducer{db: db, global: global, aead: aead, logger: logger,
		client: &http.Client{Timeout: 120 * time.Second, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}}
	for i := 0; i < 4; i++ {
		go p.loop()
	}
	return p, nil
}
func (p *durableProducer) seal(value []byte) ([]byte, error) {
	nonce := make([]byte, p.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	return p.aead.Seal(nonce, nonce, value, nil), nil
}
func (p *durableProducer) open(value []byte) ([]byte, error) {
	n := p.aead.NonceSize()
	if len(value) < n {
		return nil, fmt.Errorf("invalid encrypted delivery")
	}
	return p.aead.Open(nil, value[:n], value[n:], nil)
}
func (p *durableProducer) CreateGlobalQueues() error { return nil }

func deliveryKey(instance, destination string, payload []byte) string {
	var event struct {
		Event string `json:"event"`
		Data  struct {
			Info struct {
				ID string `json:"ID"`
			} `json:"Info"`
		} `json:"data"`
	}
	_ = json.Unmarshal(payload, &event)
	identity := uuid.NewString() // Connection events with identical bodies are genuine new observations.
	if (event.Event == "Message" || event.Event == "SendMessage") && event.Data.Info.ID != "" {
		identity = event.Event + "/" + event.Data.Info.ID
	}
	sum := sha256.Sum256([]byte(instance + "\x00" + destination + "\x00" + identity))
	return hex.EncodeToString(sum[:])
}
func (p *durableProducer) Produce(_ string, payload []byte, destination, instance string) error {
	encrypted, err := p.seal(payload)
	if err != nil {
		return err
	}
	destinations := map[string]bool{}
	for _, target := range []string{p.global, destination} {
		if target != "" {
			destinations[target] = true
		}
	}
	return p.db.Transaction(func(tx *gorm.DB) error {
		for target := range destinations {
			u, err := url.Parse(target)
			if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil {
				return fmt.Errorf("invalid webhook destination")
			}
			endpoint, err := p.seal([]byte(target))
			if err != nil {
				return err
			}
			row := Delivery{ID: uuid.NewString(), DedupeKey: deliveryKey(instance, target, payload), InstanceID: instance,
				Destination: endpoint, Payload: encrypted, State: "queued", AvailableAt: time.Now()}
			if err = tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "dedupe_key"}}, DoNothing: true}).Create(&row).Error; err != nil {
				return err
			}
		}
		return nil
	})
}
func (p *durableProducer) loop() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for range ticker.C {
		if err := p.dispatchOne(); err != nil {
			p.logger.GetLogger("webhook-outbox").LogError("Durable webhook dispatcher unavailable; entries retained")
		}
	}
}
func (p *durableProducer) dispatchOne() error {
	var job Delivery
	lease := uuid.NewString()
	err := p.db.Transaction(func(tx *gorm.DB) error {
		query := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Where("state = ? AND available_at <= ? AND (locked_until IS NULL OR locked_until < ?)", "queued", time.Now(), time.Now()).
			Order("created_at,id").Limit(1).Find(&job)
		if query.Error != nil {
			return query.Error
		}
		if query.RowsAffected == 0 {
			return gorm.ErrRecordNotFound
		}
		// Lease exceeds the bounded HTTP timeout. A process death leaves the entry recoverable.
		until := time.Now().Add(3 * time.Minute)
		return tx.Model(&Delivery{}).Where("id = ?", job.ID).Updates(map[string]interface{}{"lease": lease, "locked_until": until, "attempts": job.Attempts + 1}).Error
	})
	if err == gorm.ErrRecordNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	target, decodeErr := p.open(job.Destination)
	body, bodyErr := p.open(job.Payload)
	code := "delivery_unconfirmed"
	success := false
	if decodeErr == nil && bodyErr == nil {
		req, err := http.NewRequest("POST", string(target), bytes.NewReader(body))
		if err == nil {
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Evolution-Delivery-ID", job.ID)
			response, err := p.client.Do(req)
			if err == nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 65536))
				_ = response.Body.Close()
				success = response.StatusCode >= 200 && response.StatusCode < 300
				code = fmt.Sprintf("http_%d", response.StatusCode)
			}
		}
	} else {
		code = "payload_decryption_failed"
	}
	updates := map[string]interface{}{"lease": "", "locked_until": nil, "last_error": code}
	if success {
		updates["state"] = "done"
		updates["payload"] = nil
		updates["destination"] = nil
		updates["last_error"] = ""
	} else if job.Attempts+1 >= 20 || decodeErr != nil || bodyErr != nil {
		updates["state"] = "needs_review"
		p.logger.GetLogger(job.InstanceID).LogError("Webhook delivery requires review id=%s; encrypted entry retained", job.ID)
	} else {
		delay := time.Duration(1<<min(job.Attempts, 10)) * 10 * time.Second
		if delay > time.Hour {
			delay = time.Hour
		}
		updates["available_at"] = time.Now().Add(delay)
	}
	return p.db.Model(&Delivery{}).Where("id = ? AND lease = ?", job.ID, lease).Updates(updates).Error
}
