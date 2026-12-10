// Package events — публикация событий жизненного цикла take в NATS.
// Один subject, событие различается полем "event" в JSON.
package events

import (
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/nats-io/nats.go"
)

// Имена событий (поле "event" в payload).
const (
	EventTakeProcessing = "take.processing"
	EventTakeReady      = "take.ready"
	EventTakeFailed     = "take.failed"
)

const connectTimeout = 5 * time.Second

// Publisher — обёртка над nats.Conn. Один экземпляр на сервис,
// безопасен для конкурентного использования.
type Publisher struct {
	conn    *nats.Conn
	subject string
}

// Connect устанавливает соединение. Переподключение — на совести
// клиента (бесконечные ретраи), публикация при разрыве вернёт ошибку.
func Connect(url, subject string) (*Publisher, error) {
	if url == "" || subject == "" {
		return nil, errors.New("nats config is incomplete: url and subject are required")
	}
	conn, err := nats.Connect(url,
		nats.Timeout(connectTimeout),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
	)
	if err != nil {
		return nil, err
	}
	return &Publisher{conn: conn, subject: subject}, nil
}

// TakeProcessing — обработка take началась.
func (p *Publisher) TakeProcessing(cassetteID, takeID, userID string) {
	p.publish(TakeProcessing{
		Event:      EventTakeProcessing,
		CassetteID: cassetteID,
		TakeID:     takeID,
		UserID:     userID,
		Timestamp:  time.Now().UTC(),
	})
}

// TakeReady — take обработан и доступен в S3.
func (p *Publisher) TakeReady(cassetteID, takeID, userID, manifestKey string, durationSec, lufs float64, uploadedBytes, actualS3Bytes int64) {
	p.publish(TakeReady{
		Event:         EventTakeReady,
		CassetteID:    cassetteID,
		TakeID:        takeID,
		UserID:        userID,
		ManifestKey:   manifestKey,
		DurationSec:   durationSec,
		Lufs:          lufs,
		Peaks:         []float64{}, // пики посчитаем позже, пока всегда пусто
		UploadedBytes: uploadedBytes,
		ActualS3Bytes: actualS3Bytes,
		Timestamp:     time.Now().UTC(),
	})
}

// TakeFailed — обработка take не удалась.
func (p *Publisher) TakeFailed(cassetteID, takeID, userID, errorCode, errorMessage string, reservedBytes int64) {
	p.publish(TakeFailed{
		Event:         EventTakeFailed,
		CassetteID:    cassetteID,
		TakeID:        takeID,
		UserID:        userID,
		ErrorCode:     errorCode,
		ErrorMessage:  errorMessage,
		ReservedBytes: reservedBytes,
		Timestamp:     time.Now().UTC(),
	})
}

// Close закрывает соединение. Вызывается один раз при остановке сервиса.
func (p *Publisher) Close() {
	p.conn.Close()
}

// publish — единая точка отправки. Событие — уведомление, а не команда:
// ошибка публикации не должна валить обработку, пишем в лог.
func (p *Publisher) publish(v any) {
	data, err := json.Marshal(v)
	if err != nil {
		log.Printf("events: marshal %+v: %v", v, err)
		return
	}
	if err := p.conn.Publish(p.subject, data); err != nil {
		log.Printf("events: publish to %s: %v", p.subject, err)
	}
}
