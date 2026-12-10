// Package workers — фиксированный пул воркеров для фоновой обработки
// загруженных треков: lufs -> нарезка -> выгрузка в S3 -> события в NATS.
// Очередь задач живёт в NATS JetStream (subject wave.jobs): задачи
// переживают рестарт NATS, свободный воркер берёт следующую pull-запросом.
package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/mxbillx/wsync/pkg/events"
	"github.com/mxbillx/wsync/services/transcoder/internal/audio_cutter"
	"github.com/mxbillx/wsync/services/transcoder/internal/audio_security"
	"github.com/mxbillx/wsync/services/transcoder/internal/lufs_checker"
	"github.com/mxbillx/wsync/services/transcoder/internal/storage"
)

// jobTimeout — предел на всю обработку одного wave. ffmpeg/ffprobe имеют
// собственные таймауты, это страховка на случай зависшей выгрузки в S3.
const jobTimeout = 2 * time.Minute

// maxAckPending — сколько сообщений консьюмер может держать невзятыми;
// с запасом к числу воркеров, чтобы Fetch не блокировался сервером.
const maxAckPending = 8

// ackTimeout — потолок на AckSync/Term: гарантируем, что подтверждение
// реально дошло до сервера до завершения горутины.
const ackTimeout = 5 * time.Second

// setupTimeout — потолок на создание стрима/консьюмера при старте пула.
const setupTimeout = 10 * time.Second

var (
	// ErrPoolStopped — Submit после Stop: задача не принята, сервис останавливается.
	ErrPoolStopped = errors.New("worker pool is stopped")
	// ErrQueueFull — очередь временно забита или NATS не ответил на ack:
	// задача не принята, можно повторить с задержкой.
	ErrQueueFull = errors.New("job queue is full, retry later")
	// ErrPublishFailed — публикация задачи не удалась по не-временной
	// причине (битый payload, отказ сервера): повтор не гарантирован.
	ErrPublishFailed = errors.New("job publish failed")
)

// advisoryMaxDeliveries — тема advisory-события об исчерпании MaxDeliveries.
const advisoryMaxDeliveries = "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.>"

// Job — единица работы. Владеет meta: воркер удаляет временные файлы.
type Job struct {
	Meta *audio_security.AudioMeta
}

// Pool — пул из N воркеров поверх JetStream-очереди. Stop прекращает
// приём задач и дожидается завершения уже взятых.
type Pool struct {
	js      jetstream.JetStream
	subject string

	wg      sync.WaitGroup
	stopMu  sync.Mutex
	stopCh  chan struct{}
	stopped bool

	pub    *events.Publisher
	lufs   *lufs_checker.Checker
	cutter *audio_cutter.Cutter
	store  *storage.Client
}

// New создаёт JetStream-стрим и durable-консьюмер очереди задач и
// запускает n воркеров.
func New(n int, js jetstream.JetStream, jobsSubject string, pub *events.Publisher, l *lufs_checker.Checker, c *audio_cutter.Cutter, s *storage.Client) (*Pool, error) {
	// Остатки временных каталогов от предыдущих запусков: задача старше
	// MaxAge стрима мертва (файл при рестарте всё равно потерян), её
	// каталоги — мусор. Best-effort: сбой очистки сервис не останавливает.
	audio_cutter.CleanupStale(streamMaxAge)
	audio_security.CleanupStale(streamMaxAge)

	ctx, cancel := context.WithTimeout(context.Background(), setupTimeout)
	defer cancel()
	if err := ensureJobsStream(ctx, js, jobsSubject); err != nil {
		return nil, err
	}
	// Все воркеры работают с одним общим pull-консьюмером: Fetch — это
	// отдельный pull-запрос на каждый вызов, раздачу сообщений делает
	// сервер. Отдельных подписок нет, поэтому и Unsubscribe не нужен —
	// нечего утекать; консьюмер пересоздаётся на старте пула.
	cons, err := ensureConsumer(ctx, js)
	if err != nil {
		return nil, err
	}

	p := &Pool{
		js:      js,
		subject: jobsSubject,
		stopCh:  make(chan struct{}),
		pub:     pub,
		lufs:    l,
		cutter:  c,
		store:   s,
	}

	p.wg.Add(n)
	for i := range n {
		go p.worker(i, cons)
	}
	// MaxDeliver глушит сообщение без ack — процесс уже умер и wave.failed
	// не отправил. Watcher по advisory достаёт тело задачи и шлёт событие.
	if err := p.watchMaxDeliveries(); err != nil {
		return nil, err
	}
	return p, nil
}

// maxDeliveriesAdvisory — полезная нагрузка advisory-события
// $JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.> (io.nats.jetstream.advisory.v1.max_deliver).
type maxDeliveriesAdvisory struct {
	Stream    string `json:"stream"`
	Consumer  string `json:"consumer"`
	StreamSeq uint64 `json:"stream_seq"`
}

// watchMaxDeliveries подписывается на advisory об исчерпании MaxDeliver:
// по stream_seq достаём исходное сообщение из стрима и публикуем
// wave.failed. Best-effort: тело могло уже удалиться — тогда просто лог.
func (p *Pool) watchMaxDeliveries() error {
	sub, err := p.pub.Conn().Subscribe(advisoryMaxDeliveries, func(m *nats.Msg) {
		var adv maxDeliveriesAdvisory
		if err := json.Unmarshal(m.Data, &adv); err != nil {
			log.Printf("max deliveries advisory: bad payload: %v", err)
			return
		}
		if adv.Stream != jobsStream || adv.Consumer != jobsDurable {
			return
		}
		var j Job
		ctx, cancel := context.WithTimeout(context.Background(), ackTimeout)
		defer cancel()
		strm, err := p.js.Stream(ctx, jobsStream)
		if err == nil {
			var raw *jetstream.RawStreamMsg
			raw, err = strm.GetMsg(ctx, adv.StreamSeq)
			if err == nil {
				err = json.Unmarshal(raw.Data, &j)
			}
		}
		if err != nil || j.Meta == nil {
			// Тело уже удалено или не парсится — wave остаётся
			// без события, это best-effort сценарий.
			log.Printf("max deliveries advisory: wave %d: %v", adv.StreamSeq, err)
			return
		}
		log.Printf("wave %s: exhausted max deliveries, marking failed", j.Meta.WaveID)
		p.fail(j.Meta, "max_deliveries_exceeded", "job delivery attempts exhausted (worker crashed repeatedly)")
	})
	if err != nil {
		return fmt.Errorf("subscribe max deliveries advisory: %w", err)
	}
	// Чистая подписка на advisory — соединение закрывает её само через Close,
	// но явная автоочистка при завершении воркеров не помешает.
	p.wg.Add(1)
	go func() {
		<-p.stopCh
		_ = sub.Unsubscribe()
		p.wg.Done()
	}()
	return nil
}

// Submit публикует задачу в очередь без ожидания свободного воркера.
// Задача не принята — ответственность за meta остаётся на вызывающем.
func (p *Pool) Submit(j Job) error {
	p.stopMu.Lock()
	if p.stopped {
		p.stopMu.Unlock()
		return ErrPoolStopped
	}
	p.stopMu.Unlock()
	return enqueue(context.Background(), p.js, p.subject, j)
}

// Stop прекращает приём задач и дожидается завершения уже взятых.
// Вызывается один раз.
func (p *Pool) Stop() {
	p.stop()
	p.wg.Wait()
}

func (p *Pool) stop() {
	p.stopMu.Lock()
	defer p.stopMu.Unlock()
	if p.stopped {
		return
	}
	p.stopped = true
	close(p.stopCh)
}

// worker в цикле забирает по одной задаче из очереди, пока не придёт
// сигнал остановки. Fetch с коротким таймаутом — пустая очередь не
// мешает завершиться.
func (p *Pool) worker(n int, cons jetstream.Consumer) {
	defer p.wg.Done()
	for {
		select {
		case <-p.stopCh:
			return
		default:
		}
		// Fetch неблокирующий: отдаёт батч с каналом сообщений; пустая
		// очередь закрывает канал с ErrTimeout — это норма, проверяем stopCh.
		batch, err := cons.Fetch(1, jetstream.FetchMaxWait(fetchWait))
		if err != nil {
			log.Printf("worker-%d: fetch: %v", n, err)
			time.Sleep(time.Second)
			continue
		}
		for msg := range batch.Messages() {
			p.handle(n, msg)
		}
		if err := batch.Error(); err != nil && err != nats.ErrTimeout {
			// Разрыв соединения — клиент переподключается сам; без
			// паузы цикл будет крутиться вхолостую на ошибках.
			log.Printf("worker-%d: batch: %v", n, err)
			time.Sleep(time.Second)
		}
	}
}

// handle разбирает сообщение, обрабатывает и закрывает его ack'ом
// (в любом исходе — фейл уже опубликован событием wave.failed).
func (p *Pool) handle(n int, msg jetstream.Msg) {
	var j Job
	if err := json.Unmarshal(msg.Data(), &j); err != nil || j.Meta == nil {
		// Битое сообщение не имеет шансов — глушим навсегда.
		log.Printf("worker-%d: malformed job message: %v", n, err)
		if err := msg.Term(); err != nil {
			log.Printf("worker-%d: term: %v", n, err)
		}
		return
	}
	p.process(n, j)
	// DoubleAck — аналог AckSync из legacy API: дожидаемся подтверждения
	// сервера, чтобы задача не ушла в ределивери, если сервис завершится
	// сразу после обработки.
	ctx, cancel := context.WithTimeout(context.Background(), ackTimeout)
	defer cancel()
	if err := msg.DoubleAck(ctx); err != nil {
		// Ределивери после отработанной задачи безвреден: события уже
		// опубликованы, повторная обработка перезапишет те же файлы.
		log.Printf("worker-%d: ack: %v", n, err)
	}
}

// process — конвейер одного wave. Любой шаг упал — wave.failed,
// временные каталоги в любом случае удаляются.
func (p *Pool) process(n int, j Job) {
	meta := j.Meta
	if meta == nil {
		return
	}

	// Паника в стороннем коде не должна убить воркер: defer объявлен
	// первой строкой, чтобы поймать падение в любом месте функции.
	defer func() {
		if r := recover(); r != nil {
			log.Printf("worker-%d: recovered panic in wave %s: %v", n, meta.WaveID, r)
			p.fail(meta, "internal_panic", "unexpected panic during processing")
		}
		// CleanupDir выполняется последним (LIFO): сначала чистит cutter
		// свои сегменты, потом общий временный каталог. RemoveAll не
		// ошибается на уже удалённых путях, так что конфликтов нет.
		audio_security.CleanupDir(meta)
	}()

	// Жизнь задачи не привязана к HTTP-запросу, поэтому базовый контекст —
	// Background, а не контекст воркера или сервиса.
	ctx, cancel := context.WithTimeout(context.Background(), jobTimeout)
	defer cancel()

	log.Printf("worker-%d: wave %s processing (stack %s)", n, meta.WaveID, meta.StackID)
	p.pub.WaveProcessing(meta.StackID, meta.WaveID, meta.UserID)

	lufs, err := p.lufs.Check(ctx, meta.FilePath)
	if err != nil {
		log.Printf("worker-%d: wave %s lufs check failed: %v", n, meta.WaveID, err)
		p.fail(meta, "lufs_check_failed", err.Error())
		return
	}

	cut, err := p.cutter.Cut(ctx, meta)
	if err != nil {
		log.Printf("worker-%d: wave %s cut failed: %v", n, meta.WaveID, err)
		p.fail(meta, "cut_failed", err.Error())
		return
	}
	defer cut.Cleanup()

	res, err := p.store.UploadHLS(ctx, "waves/"+meta.WaveID, cut)
	if err != nil {
		log.Printf("worker-%d: wave %s s3 upload failed: %v", n, meta.WaveID, err)
		p.fail(meta, "s3_upload_failed", err.Error())
		return
	}

	log.Printf("worker-%d: wave %s ready prefix=%s files=%d segments=%d bytes=%d lufs=%.1f",
		n, meta.WaveID, res.Prefix, res.UploadedFiles, cut.SegmentCount, res.TotalBytes, lufs)

	p.pub.WaveReady(
		meta.StackID, meta.WaveID, meta.UserID,
		res.ManifestKey, meta.DurationSec, lufs,
		meta.MaxUploadBytes, res.TotalBytes,
	)
}

// fail публикует wave.failed. reserved — квота из JWT, её возвращаем
// вызывающему сервису, чтобы он снял резерв.
func (p *Pool) fail(meta *audio_security.AudioMeta, code, message string) {
	p.pub.WaveFailed(meta.StackID, meta.WaveID, meta.UserID, code, message, meta.MaxUploadBytes)
}
