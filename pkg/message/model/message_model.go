package message_model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

type Message struct {
	Id        string          `json:"id" gorm:"type:uuid;primaryKey"`
	MessageID string          `json:"message_id" gorm:"unique"`
	InstanceID string `json:"instance_id" gorm:"index"`
	DeliveredAt *time.Time `json:"delivered_at,omitempty"`
	ReadAt *time.Time `json:"read_at,omitempty"`
	Timestamp string          `json:"timestamp"`
	Status    string          `json:"status"`
	Source    string          `json:"source"`
	Referral  json.RawMessage `json:"referral,omitempty" gorm:"type:jsonb"`
}

func (m *Message) BeforeCreate(tx *gorm.DB) (err error) {
	m.Id = uuid.New().String()
	return
}
