// Package audio_security проверяет загружаемые аудиофайлы до того, как они
// попадут в обработку: upload JWT, лимит размера, magic bytes, ffprobe,
// разрешённые контейнеры/кодеки и длительность.
package audio_security

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/mxbillx/wsync/pkg/jwt"
)

// minFileSize — файлы меньше этого размера считаем пустышками.
const minFileSize = 1024 // 1 КБ

// tmpDirPattern — каталог для временных файлов. Создаётся на каждую проверку,
// удаляется вместе с файлом в Cleanup.
const tmpDirPattern = "wavesync-upload-*"

// Validator проверяет загрузки. Создаётся один раз на сервис.
type Validator struct {
	uploadSecret string
}

// NewValidator возвращает Validator. Secret — ключ, которым подписаны
// upload JWT (UPLOAD_SECRET из конфига).
func NewValidator(uploadSecret string) (*Validator, error) {
	if uploadSecret == "" {
		return nil, errors.New("upload secret is required")
	}
	return &Validator{uploadSecret: uploadSecret}, nil
}

// AudioMeta — проверенная метаинформация об аудиофайле.
type AudioMeta struct {
	// DurationSec — длительность трека в секундах (с дробной частью).
	DurationSec float64
	// FormatName — контейнер по версии ffprobe (например "mp3", "mov,mp4,m4a").
	FormatName string
	// AudioCodecs — кодеки всех аудиостримов (например ["flac"]).
	AudioCodecs []string
	// SizeBytes — фактический размер файла.
	SizeBytes int64
	// FilePath — путь к проверенному файлу на диске (имя — uuid, содержимое
	// подтверждено ffprobe). Владелец файла — вызывающий: обязан удалить его
	// после использования (см. Cleanup).
	FilePath string

	// Идентификаторы и квота из проверенного upload JWT. Нужны дальше по
	// конвейеру (префикс S3, события), чтобы не разбирать токен повторно.
	UserID         string
	StackID        string
	WaveID         string
	MaxUploadBytes int64
}

// Inspect проверяет загрузку и возвращает метаданные и путь к безопасному
// временному файлу. При любом отказе возвращает *ValidationError, файл на
// диск при этом не попадает.
//
// Вызывающий обязан удалить временный файл:
//
//	meta, vErr := v.Inspect(ctx, r)
//	if vErr != nil { ... }
//	defer os.RemoveAll(filepath.Dir(meta.FilePath)) // каталог целиком
func (v *Validator) Inspect(ctx context.Context, r *http.Request) (*AudioMeta, *ValidationError) {
	// 1-2. Upload JWT из заголовка X-Upload-Token, проверка подписи.
	token := r.Header.Get("X-Upload-Token")
	if token == "" {
		return nil, fail(CodeUnauthorized, "upload token is missing")
	}
	claims, err := jwt.ParseUploadToken(token, v.uploadSecret)
	if err != nil {
		return nil, fail(CodeUnauthorized, "invalid upload token: %v", err)
	}

	// 3. Тело строго в пределах max_bytes: читаем на один байт больше лимита,
	// переполнение означает отказ до сохранения на диск.
	limited := io.LimitReader(r.Body, claims.MaxUploadBytes+1)
	if claims.MaxUploadBytes < sniffSize {
		return nil, fail(CodeTooLarge, "max_upload_bytes=%d in token is below sniff size", claims.MaxUploadBytes)
	}
	buf := make([]byte, sniffSize)
	if _, err := io.ReadFull(limited, buf); err != nil {
		return nil, fail(CodeEmpty, "file smaller than %d bytes", sniffSize)
	}

	// 4. Magic bytes: не наш формат — отклоняем, на диск ничего не пишем.
	if !sniff(buf) {
		return nil, fail(CodeBadMagic, "unsupported file format (magic bytes mismatch)")
	}

	// 5-6. Дочитываем тело в temp-файл с безопасным (uuid) именем.
	dir, err := os.MkdirTemp("", tmpDirPattern)
	if err != nil {
		return nil, fail(CodeInternal, "create temp dir: %v", err)
	}
	path := filepath.Join(dir, uuid.NewString())
	if err := writeBody(path, limited, buf, claims.MaxUploadBytes, minFileSize); err != nil {
		os.RemoveAll(dir)
		return nil, err
	}

	// 7-9. Глубокая инспекция через ffprobe: контейнер, кодеки, длительность.
	res, vErr := probe(ctx, path)
	if vErr != nil {
		os.RemoveAll(dir)
		return nil, vErr
	}
	if vErr := validateProbe(res); vErr != nil {
		os.RemoveAll(dir)
		return nil, vErr
	}

	return &AudioMeta{
		DurationSec:    res.DurationFloat,
		FormatName:     res.Format.FormatName,
		AudioCodecs:    audioCodecs(res),
		FilePath:       path,
		UserID:         claims.UserID,
		StackID:        claims.StackID,
		WaveID:         claims.WaveID,
		MaxUploadBytes: claims.MaxUploadBytes,
	}, nil
}

// writeBody дописывает остаток тела в файл и проверяет лимиты размера:
// минимум minSize, максимум maxBytes. Превышение ловим по факту: limited-ридер
// обрезан на maxBytes+1, поэтому written == maxBytes+1 означает выход за лимит.
func writeBody(path string, r io.Reader, head []byte, maxBytes, minSize int64) *ValidationError {
	f, err := os.Create(path)
	if err != nil {
		return fail(CodeInternal, "create temp file: %v", err)
	}

	written := int64(len(head))
	n, copyErr := io.Copy(f, r)
	written += n

	closeErr := f.Close()
	if copyErr != nil || closeErr != nil {
		return fail(CodeInternal, "write temp file: %v", errors.Join(copyErr, closeErr))
	}

	switch {
	case written > maxBytes:
		return fail(CodeTooLarge, "file exceeds max_upload_bytes=%d from token", maxBytes)
	case written < minSize:
		return fail(CodeEmpty, "file is empty or smaller than %d bytes", minSize)
	}
	return nil
}

// audioCodecs собирает кодеки аудиостримов без дублей.
func audioCodecs(res *ffProbeOutput) []string {
	seen := map[string]bool{}
	var codecs []string
	for _, s := range res.Streams {
		if s.CodecType == "audio" && !seen[s.CodecName] {
			seen[s.CodecName] = true
			codecs = append(codecs, s.CodecName)
		}
	}
	return codecs
}

// CleanupDir удаляет временный каталог с проверенным файлом.
// Удобно для defer после успешного Inspect.
func CleanupDir(meta *AudioMeta) {
	if meta == nil || meta.FilePath == "" {
		return
	}
	os.RemoveAll(filepath.Dir(meta.FilePath))
}

// CleanupStale удаляет временные каталоги проверок, оставшиеся от
// предыдущих запусков: сервис мог упасть между Inspect и CleanupDir.
// Вызывается при старте пула воркеров; каталоги старше maxAge считаются
// мёртвыми — задачи в очереди живут не дольше MaxAge стрима.
func CleanupStale(maxAge time.Duration) {
	dirs, err := filepath.Glob(filepath.Join(os.TempDir(), tmpDirPattern))
	if err != nil {
		log.Printf("cleanup %s: %v", tmpDirPattern, err)
		return
	}
	cutoff := time.Now().Add(-maxAge)
	for _, dir := range dirs {
		info, err := os.Stat(dir)
		if err != nil || !info.IsDir() || info.ModTime().After(cutoff) {
			continue
		}
		if err := os.RemoveAll(dir); err != nil {
			log.Printf("cleanup %s: %v", dir, err)
			continue
		}
		log.Printf("cleanup: removed stale %s", dir)
	}
}
