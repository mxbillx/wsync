// JetStream-очередь задач: HTTP-хендлер публикует Job в стрим,
// воркеры разбирают его pull-подпиской с durable-консьюмером.
package workers

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	// jobsStream — стрим очереди задач на нарезку.
	jobsStream = "WAVE_JOBS"
	// jobsDurable — durable-консьюмер; воркеры делят его конкурентно.
	jobsDurable = "transcoder-workers"
	// ackWait — сколько сервер ждёт ack. Должен быть заметно больше
	// jobTimeout, иначе сообщение уйдёт в ределивери прямо во время работы.
	ackWait = 5 * time.Minute
	// fetchWait — потолок ожидания в sub.Fetch: пустая очередь — это
	// норма, выходим из ожидания, чтобы проверить stopCh.
	fetchWait = 2 * time.Second
)

// ensureJobsStream создаёт стрим очереди, если его ещё нет. Задачи —
// файлы на диске, поэтому держим очередь короткой: невзятые задачи
// старше часа мертвы (файл при рестарте сервиса всё равно потерян).
func ensureJobsStream(js nats.JetStreamContext, subject string) error {
	if _, err := js.StreamInfo(jobsStream); err == nil {
		return nil
	}
	_, err := js.AddStream(&nats.StreamConfig{
		Name:     jobsStream,
		Subjects: []string{subject},
		Storage:  nats.FileStorage,
		MaxAge:   time.Hour,
	})
	return err
}

// ensureConsumer создаёт durable pull-консьюмер с явным ack.
func ensureConsumer(js nats.JetStreamContext) error {
	if _, err := js.ConsumerInfo(jobsStream, jobsDurable); err == nil {
		return nil
	}
	_, err := js.AddConsumer(jobsStream, &nats.ConsumerConfig{
		Durable:       jobsDurable,
		AckPolicy:     nats.AckExplicitPolicy,
		AckWait:       ackWait,
		MaxAckPending: maxAckPending,
	})
	return err
}

// enqueue публикует задачу в стрим и ждёт ack сервера. Ошибку
// маппим в ErrQueueFull / ErrPoolStopped, чтобы хендлер различил
// "временно забито" и "сервис останавливается".
func enqueue(js nats.JetStreamContext, subject string, j Job) error {
	data, err := json.Marshal(j)
	if err != nil {
		return fmt.Errorf("%w: marshal job: %v", ErrPoolStopped, err)
	}
	if _, err := js.Publish(subject, data); err != nil {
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
