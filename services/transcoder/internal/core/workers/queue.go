// JetStream-очередь задач: HTTP-хендлер публикует Job в стрим,
// воркеры разбирают его pull-консьюмером с durable-консьюмером.
package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	// jobsStream — стрим очереди задач на нарезку.
	jobsStream = "WAVE_JOBS"
	// jobsDurable — durable-консьюмер; воркеры делят его конкурентно.
	jobsDurable = "transcoder-workers"
	// ackWait — сколько сервер ждёт ack. Должен быть заметно больше
	// jobTimeout, иначе сообщение уйдёт в ределивери прямо во время работы.
	ackWait = 5 * time.Minute
	// fetchWait — потолок ожидания в cons.Fetch: пустая очередь — это
	// норма, выходим из ожидания, чтобы проверить stopCh.
	fetchWait = 2 * time.Second
	// pubTimeout — потолок ожидания ack сервера при публикации задачи.
	pubTimeout = 5 * time.Second
	// inactiveThreshold — консьюмер без fetch-активности столько времени
	// удаляется сервером (при следующем запуске воркеры пересоздадут его).
	inactiveThreshold = time.Minute
)

// ensureJobsStream создаёт стрим очереди, если его ещё нет. Retention —
// WorkQueuePolicy: сообщение удаляется из стрима сразу после ack, не
// дожидаясь MaxAge. Задачи — файлы на диске, поэтому держим очередь
// короткой: невзятые задачи старше часа мертвы (файл при рестарте
// сервиса всё равно потерян).
func ensureJobsStream(ctx context.Context, js jetstream.JetStream, subject string) error {
	// CreateOrUpdateStream идемпотентен: вернёт существующий стрим,
	// а при конфликте конфигурации — ошибку.
	_, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      jobsStream,
		Subjects:  []string{subject},
		Storage:   jetstream.FileStorage,
		Retention: jetstream.WorkQueuePolicy,
		MaxAge:    time.Hour,
	})
	return err
}

// ensureConsumer создаёт durable pull-консьюмер с явным ack.
func ensureConsumer(ctx context.Context, js jetstream.JetStream) (jetstream.Consumer, error) {
	// CreateOrUpdateConsumer сам по себе идемпотентен: вернёт существующий
	// консьюмер, а при конфликте конфигурации — ошибку.
	return js.CreateOrUpdateConsumer(ctx, jobsStream, jetstream.ConsumerConfig{
		Durable:           jobsDurable,
		AckPolicy:         jetstream.AckExplicitPolicy,
		AckWait:           ackWait,
		MaxAckPending:     maxAckPending,
		InactiveThreshold: inactiveThreshold,
	})
}

// enqueue публикует задачу в стрим и ждёт ack сервера. Ошибку
// маппим в ErrQueueFull / ErrPoolStopped, чтобы хендлер различил
// "временно забито" и "сервис останавливается".
func enqueue(ctx context.Context, js jetstream.JetStream, subject string, j Job) error {
	data, err := json.Marshal(j)
	if err != nil {
		return fmt.Errorf("%w: marshal job: %v", ErrPoolStopped, err)
	}
	ctx, cancel := context.WithTimeout(ctx, pubTimeout)
	defer cancel()
	if _, err := js.Publish(ctx, subject, data); err != nil {
		switch {
		case errors.Is(err, nats.ErrTimeout), errors.Is(err, nats.ErrNoResponders):
			// Аck не дождались: стрим забит (лимит/бэкпрессия) или NATS
			// недоступен в этот момент — клиент может повторить позже.
			return fmt.Errorf("%w: %v", ErrQueueFull, err)
		default:
			return fmt.Errorf("%w: %v", ErrPoolStopped, err)
		}
	}
	return nil
}
