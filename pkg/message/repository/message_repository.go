package message_repository

import (
	message_model "github.com/evolution-foundation/evolution-go/pkg/message/model"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type MessageRepository interface {
	InsertMessage(message message_model.Message) error
	GetMessageByID(messageID string) (*message_model.Message, error)
	DeleteAllMessages() (int64, error)
	GetLatestMessageID(source string) (string, string, error)
}

type messageRepository struct {
	db *gorm.DB
}

func messageUpdateColumns(message message_model.Message) []string {
	updates := []string{"timestamp", "status", "source"}
	if len(message.Referral) > 0 {
		updates = append(updates, "referral")
	}

	return updates
}

func (m *messageRepository) InsertMessage(message message_model.Message) error {
	updates:=clause.AssignmentColumns(messageUpdateColumns(message))
	// Late Delivered/Received events must never downgrade a recipient Read receipt.
	for n:=range updates {if updates[n].Column.Name=="status" {updates[n].Value=gorm.Expr("CASE WHEN messages.status = 'Read' THEN messages.status WHEN messages.status = 'Delivered' AND excluded.status = 'Received' THEN messages.status ELSE excluded.status END")}}
	updates=append(updates,clause.Assignment{Column:clause.Column{Name:"instance_id"},Value:gorm.Expr("CASE WHEN messages.instance_id = '' OR messages.instance_id IS NULL THEN excluded.instance_id ELSE messages.instance_id END")},clause.Assignment{Column:clause.Column{Name:"delivered_at"},Value:gorm.Expr("COALESCE(messages.delivered_at, excluded.delivered_at)")},clause.Assignment{Column:clause.Column{Name:"read_at"},Value:gorm.Expr("COALESCE(messages.read_at, excluded.read_at)")})
	return m.db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "message_id"}},
		DoUpdates: updates,
		Where: clause.Where{Exprs:[]clause.Expression{gorm.Expr("messages.instance_id = excluded.instance_id OR messages.instance_id IS NULL OR messages.instance_id = ''")}},
	}).Create(&message).Error
}

func (m *messageRepository) GetMessageByID(messageID string) (*message_model.Message, error) {
	var message message_model.Message
	err := m.db.Where("message_id = ?", messageID).First(&message).Error
	if err != nil {
		if err == gorm.ErrRecordNotFound {
			return nil, nil
		}
		return nil, err
	}

	return &message, nil
}

func (m *messageRepository) DeleteAllMessages() (int64, error) {
	result := m.db.Exec("DELETE FROM messages")
	return result.RowsAffected, result.Error
}

func (m *messageRepository) GetLatestMessageID(source string) (string, string, error) {
	var message message_model.Message
	err := m.db.Where("source = ?", source).Order("timestamp DESC").First(&message).Error
	if err != nil {
		if err == gorm.ErrRecordNotFound {
			return "", "", nil
		}
		return "", "", err
	}

	return message.MessageID, message.Timestamp, nil
}

func NewMessageRepository(db *gorm.DB) MessageRepository {
	return &messageRepository{db: db}
}
