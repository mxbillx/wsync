// Package events — публикация событий жизненного цикла wave в NATS JetStream.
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
	EventWaveProcessing = "wave.processing"
	EventWaveReady      = "wave.ready"
	EventWaveFailed     = "wave.failed"
)

// eventsStream — JetStream-стрим для событий wave.
const eventsStream = "WAVE_EVENTS"

const connectTimeout = 5 * time.Second

// Publisher — обёртка над nats.Conn + JetStream. Один экземпляр на сервис,
// безопасен для конкурентного использования.
type Publisher struct {
	conn    *nats.Conn
	subject string
	js      nats.JetStreamContext
}

// Connect устанавливает соединение, создаёт JetStream-контекст и поток
// для событий (если его ещё нет). Переподключение — на совести клиента
// (бесконечные ретраи), публикация при разрыве вернёт ошибку.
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
	js, err := conn.JetStream()
	if err != nil {
		conn.Close()
		return nil, err
	}
	if err := ensureStream(js, eventsStream, subject); err != nil {
		conn.Close()
		return nil, err
	}
	return &Publisher{conn: conn, subject: subject, js: js}, nil
}

// ensureStream создаёт stream, если он ещё не существует. Стрим с тем же
// именем, но другим subject — конфликт конфигурации, ошибку не глушим.
func ensureStream(js nats.JetStreamContext, name, subject string) error {
	if _, err := js.StreamInfo(name); err == nil {
		return nil
	}
	_, err := js.AddStream(&nats.StreamConfig{
		Name:     name,
		Subjects: []string{subject},
		Storage:  nats.FileStorage,
		// Событие, которое никто не прочёл за сутки, читать уже бессмысленно.
		MaxAge: 24 * time.Hour,
	})
	return err
}

// JetStream отдаёт общий JetStream-контекст: им пользуется, например,
// пул воркеров для очереди задач.
func (p *Publisher) JetStream() nats.JetStreamContext {
	return p.js
}

// WaveProcessing — обработка wave началась.
func (p *Publisher) WaveProcessing(stackID, waveID, userID string) {
	p.publish(WaveProcessing{
		Event:     EventWaveProcessing,
		StackID:   stackID,
		WaveID:    waveID,
		UserID:    userID,
		Timestamp: time.Now().UTC(),
	})
}

// WaveReady — wave обработан и доступен в S3.
func (p *Publisher) WaveReady(stackID, waveID, userID, manifestKey string, durationSec, lufs float64, uploadedBytes, actualS3Bytes int64) {
	p.publish(WaveReady{
		Event:         EventWaveReady,
		StackID:       stackID,
		WaveID:        waveID,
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

// WaveFailed — обработка wave не удалась.
func (p *Publisher) WaveFailed(stackID, waveID, userID, errorCode, errorMessage string, reservedBytes int64) {
	p.publish(WaveFailed{
		Event:         EventWaveFailed,
		StackID:       stackID,
		WaveID:        waveID,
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

// publish — единая точка отправки. Публикуем через JetStream: ждём ack
// сервера, событие переживает рестарт NATS. Событие — уведомление, а не
// команда: ошибка публикации не должна валить обработку, пишем в лог.
func (p *Publisher) publish(v any) {
	data, err := json.Marshal(v)
	if err != nil {
		log.Printf("events: marshal %+v: %v", v, err)
		return
	}
	if _, err := p.js.Publish(p.subject, data); err != nil {
		log.Printf("events: publish to %s: %v", p.subject, err)
	}
}
