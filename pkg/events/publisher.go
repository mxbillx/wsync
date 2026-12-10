// Package events — публикация событий жизненного цикла wave в NATS JetStream.
// Один subject, событие различается полем "event" в JSON.
package events

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Имена событий (поле "event" в payload).
const (
	EventWaveProcessing = "wave.processing"
	EventWaveReady      = "wave.ready"
	EventWaveFailed     = "wave.failed"
)

// eventsStream — JetStream-стрим для событий wave.
const eventsStream = "WAVE_EVENTS"

const (
	connectTimeout = 5 * time.Second
	publishTimeout = 5 * time.Second
)

// Publisher — обёртка над nats.Conn + JetStream. Один экземпляр на сервис,
// безопасен для конкурентного использования.
type Publisher struct {
	conn    *nats.Conn
	subject string
	js      jetstream.JetStream
}

// Connect устанавливает соединение, создаёт JetStream-контекст и поток
// для событий (если его ещё нет). token — токен авторизации NATS (--auth);
// пустая строка — подключение без авторизации. Переподключение — на совести
// клиента (бесконечные ретраи), публикация при разрыве вернёт ошибку.
func Connect(url, token, subject string) (*Publisher, error) {
	if url == "" || subject == "" {
		return nil, errors.New("nats config is incomplete: url and subject are required")
	}
	opts := []nats.Option{
		nats.Timeout(connectTimeout),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
	}
	if token != "" {
		opts = append(opts, nats.Token(token))
	}
	conn, err := nats.Connect(url, opts...)
	if err != nil {
		return nil, err
	}
	// Новый JetStream API (вместо legacy nats.JetStreamContext): корректно
	// переживает реконнекты и пересоздание консьюмеров.
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), connectTimeout)
	defer cancel()
	if err := ensureStream(ctx, js, eventsStream, subject); err != nil {
		conn.Close()
		return nil, err
	}
	return &Publisher{conn: conn, subject: subject, js: js}, nil
}

// ensureStream создаёт stream, если он ещё не существует (CreateOrUpdate
// идемпотентен). Стрим с тем же именем, но другим subject — конфликт
// конфигурации, ошибку не глушим.
func ensureStream(ctx context.Context, js jetstream.JetStream, name, subject string) error {
	_, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     name,
		Subjects: []string{subject},
		Storage:  jetstream.FileStorage,
		// Событие, которое никто не прочёл за сутки, читать уже бессмысленно.
		MaxAge: 24 * time.Hour,
	})
	return err
}

// JetStream отдаёт общий JetStream: им пользуется, например,
// пул воркеров для очереди задач.
// Conn отдаёт чистое соединение для подписок вне стримов (advisory-события).
func (p *Publisher) Conn() *nats.Conn {
	return p.conn
}

func (p *Publisher) JetStream() jetstream.JetStream {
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

// Close дожидается отправки неотправленного и закрывает соединение.
// Вызывается один раз при остановке сервиса — после pool.Stop().
func (p *Publisher) Close() {
	p.conn.Drain()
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
	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
	defer cancel()
	if _, err := p.js.Publish(ctx, p.subject, data); err != nil {
		log.Printf("events: publish to %s: %v", p.subject, err)
	}
}
