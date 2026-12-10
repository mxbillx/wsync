package storage

import (
	"context"
	"fmt"
	"os"
	"path"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"golang.org/x/sync/errgroup"

	"github.com/mxbillx/wsync/services/transcoder/internal/audio_cutter"
)

const (
	// Сегменты и init неизменяемы — кэшируем агрессивно.
	mediaCacheControl = "public, max-age=31536000, immutable"
	// Плейлист может перезаписываться — короткий кэш.
	manifestCacheControl = "public, max-age=60"

	uploadConcurrency = 8
	cleanupTimeout    = 10 * time.Second
)

// uploadMedia параллельно заливает медиа-файлы с ограничением
// конкурентности. uploaded пополняется ключами успешно залитых
// объектов — они удаляются при ошибке.
func (c *Client) uploadMedia(ctx context.Context, prefix string, media []audio_cutter.OutputFile, uploaded *[]string) error {
	var mu sync.Mutex
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(uploadConcurrency)

	for i := range media {
		f := media[i] // копия: замыкание берёт её адрес
		g.Go(func() error {
			key := objectKey(prefix, f.Name)
			if err := c.put(ctx, key, &f, mediaCacheControl); err != nil {
				return fmt.Errorf("upload %s: %w", f.Name, err)
			}
			mu.Lock()
			*uploaded = append(*uploaded, key)
			mu.Unlock()
			return nil
		})
	}
	return g.Wait()
}

// put заливает один файл с заданным CacheControl.
func (c *Client) put(ctx context.Context, key string, f *audio_cutter.OutputFile, cacheControl string) error {
	file, err := os.Open(f.FullPath)
	if err != nil {
		return fmt.Errorf("open %s: %w", f.FullPath, err)
	}
	defer file.Close()

	_, err = c.mc.PutObject(ctx, c.bucket, key, file, f.SizeBytes,
		minio.PutObjectOptions{
			ContentType:  f.ContentType,
			CacheControl: cacheControl,
		})
	if err != nil {
		return fmt.Errorf("s3 put %s: %w", key, err)
	}
	return nil
}

// cleanup удаляет перечисленные объекты (best-effort, с коротким
// отдельным таймаутом). Отменённый родительский контекст игнорируется:
// очистка нужна именно после ошибки/отмены.
func (c *Client) cleanup(ctx context.Context, keys []string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()

	for _, key := range keys {
		// best-effort: неудача не блокирует повторную загрузку
		_ = c.mc.RemoveObject(ctx, c.bucket, key, minio.RemoveObjectOptions{})
	}
}

// objectKey собирает ключ объекта из префикса и имени файла.
func objectKey(prefix, name string) string {
	return path.Join(prefix, name)
}

// waitBucket ждёт доступности S3 и существования бакета: локально MinIO
// может стартовать позже app (depends_on без healthcheck).
func waitBucket(ctx context.Context, mc *minio.Client, bucket string) (bool, error) {
	const attempts = 15
	for i := 0; ; i++ {
		exists, err := mc.BucketExists(ctx, bucket)
		if err == nil {
			return exists, nil
		}
		if i >= attempts-1 {
			return false, err
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
