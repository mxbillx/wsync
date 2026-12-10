// Package workers — фиксированный пул воркеров для фоновой обработки
// загруженных треков: lufs -> нарезка -> выгрузка в S3 -> события в NATS.
package workers

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"github.com/mxbillx/wsync-transcoder/internal/audio_cutter"
	"github.com/mxbillx/wsync-transcoder/internal/audio_security"
	"github.com/mxbillx/wsync-transcoder/internal/events"
	"github.com/mxbillx/wsync-transcoder/internal/lufs_checker"
	"github.com/mxbillx/wsync-transcoder/internal/storage"
)

// jobTimeout — предел на всю обработку одного take. ffmpeg/ffprobe имеют
// собственные таймауты, это страховка на случай зависшей выгрузки в S3.
const jobTimeout = 15 * time.Minute

// ErrPoolStopped — Submit после Stop: задача не принята.
var ErrPoolStopped = errors.New("worker pool is stopped")

// Job — единица работы. Владеет meta: воркер удаляет временные файлы.
type Job struct {
	Meta *audio_security.AudioMeta
}

// Pool — пул из N воркеров с ограниченной очередью. Stop дожидается
// завершения всех принятых задач, поэтому мёртвых горутин не остаётся.
type Pool struct {
	jobs    chan Job
	wg      sync.WaitGroup
	stopMu  sync.Mutex
	stopped bool

	ctx    context.Context
	cancel context.CancelFunc

	pub    *events.Publisher
	lufs   *lufs_checker.Checker
	cutter *audio_cutter.Cutter
	store  *storage.Client
}

// New создаёт пул и запускает n воркеров.
func New(n int, pub *events.Publisher, l *lufs_checker.Checker, c *audio_cutter.Cutter, s *storage.Client) *Pool {
	ctx, cancel := context.WithCancel(context.Background())
	p := &Pool{
		// Очередь = 2n: всплеск поглощаем, но не копим бесконечно.
		jobs:   make(chan Job, 2*n),
		ctx:    ctx,
		cancel: cancel,
		pub:    pub,
		lufs:   l,
		cutter: c,
		store:  s,
	}
	p.wg.Add(n)
	for i := range n {
		go p.worker(i)
	}
	return p
}

// Submit ставит задачу в очередь без блокировки. Очередь полна или пул
// остановлен — задача отклонена, ответственность за meta остаётся на
// вызывающем.
func (p *Pool) Submit(j Job) error {
	p.stopMu.Lock()
	if p.stopped {
		p.stopMu.Unlock()
		return ErrPoolStopped
	}
	select {
	case p.jobs <- j:
		p.stopMu.Unlock()
		return nil
	default:
		p.stopMu.Unlock()
		return ErrPoolStopped
	}
}

// Stop прекращает приём задач, дожидается завершения всех принятых
// и освобождает базовый контекст. Вызывается один раз.
func (p *Pool) Stop() {
	p.stopMu.Lock()
	if p.stopped {
		p.stopMu.Unlock()
		return
	}
	p.stopped = true
	close(p.jobs)
	p.stopMu.Unlock()

	p.wg.Wait()
	p.cancel()
}

// worker читает очередь до её закрытия — горутина завершается гарантированно.
func (p *Pool) worker(n int) {
	defer p.wg.Done()
	for j := range p.jobs {
		p.process(n, j)
	}
}

// process — конвейер одного take. Любой шаг упал — take.failed,
// временные каталоги в любом случае удаляются.
func (p *Pool) process(n int, j Job) {
	meta := j.Meta
	ctx, cancel := context.WithTimeout(p.ctx, jobTimeout)
	defer cancel()

	log.Printf("worker-%d: take %s processing (cassette %s)", n, meta.TakeID, meta.CassetteID)
	p.pub.TakeProcessing(meta.CassetteID, meta.TakeID, meta.UserID)

	defer audio_security.CleanupDir(meta)
	defer func() {
		// Паника в стороннем коде не должна убить воркер.
		if r := recover(); r != nil {
			log.Printf("worker-%d: recovered panic in take %s: %v", n, meta.TakeID, r)
			p.fail(meta, "internal_panic", "unexpected panic during processing")
		}
	}()

	lufs, err := p.lufs.Check(ctx, meta.FilePath)
	if err != nil {
		log.Printf("worker-%d: take %s lufs check failed: %v", n, meta.TakeID, err)
		p.fail(meta, "lufs_check_failed", err.Error())
		return
	}

	cut, err := p.cutter.Cut(ctx, meta)
	if err != nil {
		log.Printf("worker-%d: take %s cut failed: %v", n, meta.TakeID, err)
		p.fail(meta, "cut_failed", err.Error())
		return
	}
	defer cut.Cleanup()

	res, err := p.store.UploadHLS(ctx, "takes/"+meta.TakeID, cut)
	if err != nil {
		log.Printf("worker-%d: take %s s3 upload failed: %v", n, meta.TakeID, err)
		p.fail(meta, "s3_upload_failed", err.Error())
		return
	}

	log.Printf("worker-%d: take %s ready prefix=%s files=%d segments=%d bytes=%d lufs=%.1f",
		n, meta.TakeID, res.Prefix, res.UploadedFiles, cut.SegmentCount, res.TotalBytes, lufs)

	p.pub.TakeReady(
		meta.CassetteID, meta.TakeID, meta.UserID,
		res.ManifestKey, meta.DurationSec, lufs,
		meta.MaxUploadBytes, res.TotalBytes,
	)
}

// fail публикует take.failed. reserved — квота из JWT, её возвращаем
// вызывающему сервису, чтобы он снял резерв.
func (p *Pool) fail(meta *audio_security.AudioMeta, code, message string) {
	p.pub.TakeFailed(meta.CassetteID, meta.TakeID, meta.UserID, code, message, meta.MaxUploadBytes)
}
