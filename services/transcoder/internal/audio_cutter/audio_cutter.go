// Package audio_cutter нарезает проверенный аудиофайл (AudioMeta из
// internal/audio_security) в fMP4 HLS во временную директорию.
// Выгрузку результатов в S3 выполняет вызывающий код: он же удаляет
// CutResult.WorkDir после успешной выгрузки.
package audio_cutter

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mxbillx/wsync/services/transcoder/internal/audio_security"
)

const (
	// ManifestName — имя плейлиста в WorkDir.
	ManifestName = "index.m3u8"
	// InitName — имя fMP4 init-сегмента.
	InitName = "init.mp4"
	// segmentPattern — шаблон имён медиа-сегментов ffmpeg.
	segmentPattern = "seg_%03d.m4s"

	// cutTimeout — жёсткий потолок на один запуск ffmpeg.
	cutTimeout = 5 * time.Minute

	// tmpRoot — корень временных рабочих каталогов.
	tmpRoot = "/tmp/hls"
)

// ContentType — готовые MIME-типы для выгрузки в S3.
const (
	ContentTypeM3U8       = "application/vnd.apple.mpegurl"
	ContentTypeMP4        = "audio/mp4"
	ContentTypeISOSegment = "video/iso.segment"
)

// OutputFile — один файл нарезки, готовый к выгрузке в S3.
type OutputFile struct {
	// Name — относительное имя внутри WorkDir.
	Name string
	// FullPath — полный путь на диске.
	FullPath string
	// SizeBytes — размер файла в байтах.
	SizeBytes int64
	// ContentType — MIME-тип для S3.
	ContentType string
	// IsManifest — true только для index.m3u8.
	IsManifest bool
}

// CutResult — результат нарезки. WorkDir вызывающий удаляет сам
// (os.RemoveAll) после выгрузки всех Files в S3.
type CutResult struct {
	// WorkDir — временная папка с результатами.
	WorkDir string
	// ManifestName — имя плейлиста ("index.m3u8").
	ManifestName string
	// Files — все файлы (плейлист, init, сегменты).
	Files []OutputFile
	// TotalBytes — суммарный вес всех файлов.
	TotalBytes int64
	// SegmentCount — количество .m4s сегментов.
	SegmentCount int
}

// Cleanup удаляет временную папку с результатами нарезки.
func (r *CutResult) Cleanup() {
	if r != nil && r.WorkDir != "" {
		os.RemoveAll(r.WorkDir)
	}
}

// CleanupStale удаляет рабочие каталоги, оставшиеся от предыдущих запусков:
// воркер мог упасть до выгрузки, и /tmp/hls/<uuid>/ остаётся на диске.
// Вызывается при старте пула воркеров; каталоги старше maxAge считаются
// мёртвыми — задачи в очереди живут не дольше MaxAge стрима.
func CleanupStale(maxAge time.Duration) {
	entries, err := os.ReadDir(tmpRoot)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("cleanup %s: %v", tmpRoot, err)
		}
		return
	}
	cutoff := time.Now().Add(-maxAge)
	for _, e := range entries {
		info, err := e.Info()
		if err != nil || !e.IsDir() || info.ModTime().After(cutoff) {
			continue
		}
		dir := filepath.Join(tmpRoot, e.Name())
		if err := os.RemoveAll(dir); err != nil {
			log.Printf("cleanup %s: %v", dir, err)
			continue
		}
		log.Printf("cleanup: removed stale %s", dir)
	}
}

// Cutter нарезает аудио через ffmpeg. Создаётся один раз на сервис.
type Cutter struct{}

// NewCutter возвращает Cutter.
func NewCutter() *Cutter { return &Cutter{} }

// Cut нарезает meta.FilePath в /tmp/hls/<uuid>/ и возвращает список файлов.
// При любой ошибке (ffmpeg, сканирование, пустые артефакты) workDir
// удаляется перед возвратом ошибки.
func (c *Cutter) Cut(ctx context.Context, meta *audio_security.AudioMeta) (*CutResult, error) {
	if meta == nil || meta.FilePath == "" {
		return nil, errors.New("audio meta is empty")
	}

	workDir := filepath.Join(tmpRoot, uuid.NewString())
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return nil, fmt.Errorf("create work dir: %w", err)
	}

	if err := c.runFFmpeg(ctx, meta.FilePath, workDir); err != nil {
		os.RemoveAll(workDir)
		return nil, err
	}

	res, err := collect(workDir)
	if err != nil {
		os.RemoveAll(workDir)
		return nil, err
	}
	return res, nil
}

// runFFmpeg запускает нарезку: аудио в AAC 256k/48kHz/stereo, HLS fMP4 VOD,
// сегменты по 6 секунд. -vn отбрасывает вшитую обложку (attached_pic),
// без неё ffmpeg падает на fMP4-сегментах.
func (c *Cutter) runFFmpeg(ctx context.Context, src, workDir string) error {
	ctx, cancel := context.WithTimeout(ctx, cutTimeout)
	defer cancel()

	args := []string{
		"-y",
		"-i", src,
		"-vn",
		// Один поток на воркер: два воркера не должны драться за CPU.
		"-threads", "1",
		"-c:a", "aac",
		"-b:a", "256k",
		"-ar", "48000",
		"-ac", "2",
		"-f", "hls",
		"-hls_time", "6",
		"-hls_playlist_type", "vod",
		"-hls_segment_type", "fmp4",
		"-hls_fmp4_init_filename", InitName,
		"-hls_segment_filename", filepath.Join(workDir, segmentPattern),
		filepath.Join(workDir, ManifestName),
	}

	if out, err := exec.CommandContext(ctx, "ffmpeg", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("ffmpeg cut failed: %w: %s", err, tail(string(out)))
	}
	return nil
}

// collect сканирует workDir, собирает Files и проверяет обязательные
// артефакты: index.m3u8, init.mp4 и хотя бы один непустой .m4s.
func collect(workDir string) (*CutResult, error) {
	entries, err := os.ReadDir(workDir)
	if err != nil {
		return nil, fmt.Errorf("read work dir: %w", err)
	}

	res := &CutResult{WorkDir: workDir, ManifestName: ManifestName}
	var haveInit, haveManifest bool
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		info, err := e.Info()
		if err != nil {
			return nil, fmt.Errorf("stat %s: %w", name, err)
		}
		size := info.Size()
		if size == 0 {
			return nil, fmt.Errorf("output file %s is empty", name)
		}

		of := OutputFile{
			Name:      name,
			FullPath:  filepath.Join(workDir, name),
			SizeBytes: size,
		}
		switch {
		case name == ManifestName:
			of.ContentType = ContentTypeM3U8
			of.IsManifest = true
			haveManifest = true
		case name == InitName:
			of.ContentType = ContentTypeMP4
			haveInit = true
		case strings.HasSuffix(name, ".m4s"):
			of.ContentType = ContentTypeISOSegment
			res.SegmentCount++
		default:
			// Чужих файлов ffmpeg тут не создаёт; на всякий случай — не
			// включаем в результат, чтобы в S3 не ушёл мусор.
			continue
		}

		res.Files = append(res.Files, of)
		res.TotalBytes += size
	}

	switch {
	case len(res.Files) == 0:
		return nil, errors.New("ffmpeg produced no output files")
	case !haveManifest:
		return nil, errors.New("index.m3u8 is missing")
	case !haveInit:
		return nil, errors.New("init.mp4 is missing")
	case res.SegmentCount == 0:
		return nil, errors.New("no .m4s segments produced")
	}
	return res, nil
}

// tail — последние строки stderr ffmpeg: полный лог слишком большой.
func tail(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) > 5 {
		lines = lines[len(lines)-5:]
	}
	return strings.Join(lines, " | ")
}
