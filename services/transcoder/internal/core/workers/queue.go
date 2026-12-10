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
	// streamMaxAge — сколько невзятая задача живёт в стриме (MaxAge).
	// Используется и для очистки временных каталогов при старте пула:
	// задача старше этого срока мертва, её временные файлы — тоже.
	streamMaxAge = time.Hour
	// jobsDurable — durable-консьюмер; воркеры делят его конкурентно.
	jobsDurable = "transcoder-workers"
	// ackWait — сколько сервер ждёт ack. Должен быть заметно больше
	// jobTimeout, иначе сообщение уйдёт в ределивери прямо во время работы.
	ackWait = 5 * time.Minute
	// maxDeliver — потолок доставок одного сообщения: воркер, упавший
	// по OOM/SIGKILL на битом файле, не должен зациклить ределивери.
	// Дальше сообщение глушится, а wave.failed шлёт watcher advisory.
	maxDeliver = 2
	// maxMsgs — жёсткий потолок размера очереди: защита диска от
	// переполнения при недоступных воркерах. Излишек отбрасывается
	// с наиболее старых сообщений.
	maxMsgs = 1000
	// fetchWait — потолок ожидания в cons.Fetch: пустая очередь — это
	// норма, выходим из ожидания, чтобы проверить stopCh.
	fetchWait = 2 * time.Second
	// pubTimeout — потолок ожидания ack сервера при публикации задачи.
	pubTimeout = 5 * time.Second
	// inactiveThreshold — консьюмер без fetch-активности столько времени
	// удаляется сервером (при следующем запуске воркеры пересоздадут его).
	inactiveThreshold = time.Minute
)

// streamConfig — единое описание стрима очереди: используется и при
// создании, и при обновлении, чтобы конфигурация не расходилась.
func streamConfig(subject string) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:      jobsStream,
		Subjects:  []string{subject},
		Storage:   jetstream.FileStorage,
		Retention: jetstream.WorkQueuePolicy,
		// Задачи — файлы на диске: невзятая задача старше часа мертва
		// (файл при рестарте сервиса всё равно потерян).
		MaxAge:  streamMaxAge,
		MaxMsgs: maxMsgs,
	}
}

// consumerConfig — единое описание durable pull-консьюмера.
func consumerConfig() jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:           jobsDurable,
		AckPolicy:         jetstream.AckExplicitPolicy,
		AckWait:           ackWait,
		MaxAckPending:     maxAckPending,
		MaxDeliver:        maxDeliver,
		InactiveThreshold: inactiveThreshold,
	}
}

// ensureJobsStream создаёт стрим очереди или приводит существующий
// к текущей конфигурации: изменения применяются при каждом старте.
// Retention через UpdateStream менять нельзя — при расхождении стрим
// пересоздаётся (незаконченные задачи при этом теряются).
func ensureJobsStream(ctx context.Context, js jetstream.JetStream, subject string) error {
	cfg := streamConfig(subject)
	// Stream возвращает ошибки ErrStreamNotFound, если стрима нет.
	strm, err := js.Stream(ctx, jobsStream)
	switch {
	case errors.Is(err, jetstream.ErrStreamNotFound):
		if _, err := js.CreateStream(ctx, cfg); err != nil {
			return fmt.Errorf("add stream %s: %w", jobsStream, err)
		}
		return nil
	case err != nil:
		return fmt.Errorf("stream info %s: %w", jobsStream, err)
	case strm.CachedInfo().Config.Retention != cfg.Retention:
		// Старый стрим с другой политикой хранения: удалить и создать заново.
		if err := js.DeleteStream(ctx, jobsStream); err != nil {
			return fmt.Errorf("delete stream %s: %w", jobsStream, err)
		}
		if _, err := js.CreateStream(ctx, cfg); err != nil {
			return fmt.Errorf("recreate stream %s: %w", jobsStream, err)
		}
		return nil
	}
	if _, err := js.UpdateStream(ctx, cfg); err != nil {
		return fmt.Errorf("update stream %s: %w", jobsStream, err)
	}
	return nil
}

// ensureConsumer создаёт durable pull-консьюмер с явным ack или обновляет
// параметры существующего: изменения применяются при каждом старте.
func ensureConsumer(ctx context.Context, js jetstream.JetStream) (jetstream.Consumer, error) {
	cfg := consumerConfig()
	// Consumer возвращает ErrConsumerNotFound, если консьюмера нет.
	_, err := js.Consumer(ctx, jobsStream, jobsDurable)
	switch {
	case errors.Is(err, jetstream.ErrConsumerNotFound):
		cons, err := js.CreateConsumer(ctx, jobsStream, cfg)
		if err != nil {
			return nil, fmt.Errorf("add consumer %s: %w", jobsDurable, err)
		}
		return cons, nil
	case err != nil:
		return nil, fmt.Errorf("consumer info %s: %w", jobsDurable, err)
	}
	cons, err := js.UpdateConsumer(ctx, jobsStream, cfg)
	if err != nil {
		return nil, fmt.Errorf("update consumer %s: %w", jobsDurable, err)
	}
	return cons, nil
}

// enqueue публикует задачу в стрим и ждёт ack сервера. ErrQueueFull —
// стрим забит лимитами или NATS не ответил (можно повторить позже),
// ErrPublishFailed — прочий сбой публикации; ErrPoolStopped сюда не
// попадает — это состояние Pool.Submit, а не очереди.
func enqueue(ctx context.Context, js jetstream.JetStream, subject string, j Job) error {
	data, err := json.Marshal(j)
	if err != nil {
		return fmt.Errorf("%w: marshal job: %v", ErrPublishFailed, err)
	}
	ctx, cancel := context.WithTimeout(ctx, pubTimeout)
	defer cancel()
	if _, err := js.Publish(ctx, subject, data); err != nil {
		switch {
		case errors.Is(err, jetstream.ErrMaxBytesExceeded), errors.Is(err, jetstream.ErrStreamMessageExceedsMaximum),
			errors.Is(err, nats.ErrTimeout), errors.Is(err, nats.ErrNoResponders):
			// Лимиты стрима / бэкпрессия / NATS недоступен в этот момент —
			// клиент может повторить позже.
			return fmt.Errorf("%w: %v", ErrQueueFull, err)
		default:
			return fmt.Errorf("%w: %v", ErrPublishFailed, err)
		}
	}
	return nil
}
