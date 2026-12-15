package instance_model

import "time"

// Diagnostic metadata only: no phone, token, QR or webhook payload.
type ConnectionEvent struct {
 ID string `json:"id" gorm:"type:uuid;primaryKey"`
 InstanceID string `json:"instance_id" gorm:"type:uuid;index:connection_event_instance_time"`
 Connected bool `json:"connected"`
 Kind string `json:"kind"`
 ReasonCode string `json:"reason_code"`
 ObservedAt time.Time `json:"observed_at" gorm:"index:connection_event_instance_time"`
 ProcessStartedAt time.Time `json:"process_started_at"`
 RecoveryMs *int64 `json:"recovery_ms,omitempty"`
}
