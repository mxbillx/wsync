// Package storage выгружает результаты нарезки (audio_cutter.CutResult)
// в S3-совместимое хранилище: локально SeaweedFS, в проде Object Storage
// (Cloud.ru). Пакет ничего не знает про Postgres — только S3.
package storage

import (
	"context"
	"fmt"
	"net/http"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/mxbillx/wsync/services/transcoder/internal/audio_cutter"
)

// Config — параметры подключения к S3.
type Config struct {
	Endpoint         string // "seaweedfs:8333" локально, хост Cloud.ru в проде
	AccessKey        string
	SecretKey        string
	Bucket           string
	Region           string // регион SigV4 ("us-east-1" по умолчанию; Cloud.ru — ru-central-1)
	UseSSL           bool
	AutoCreateBucket bool // true для локальной разработки (SeaweedFS пустой)
}

// UploadResult — итог выгрузки одного трека.
type UploadResult struct {
	// Prefix — префикс всех объектов трека ("tracks/<uuid>"),
	// удобен для удаления всего трека разом.
	Prefix string
	// ManifestKey — ключ плейлиста ("tracks/<uuid>/index.m3u8").
	ManifestKey string
	// UploadedFiles — количество залитых объектов.
	UploadedFiles int
	// TotalBytes — подтверждённый размер всех файлов в S3.
	TotalBytes int64
}

// Client — обёртка над minio-go. Один экземпляр на сервис, безопасен
// для конкурентного использования.
type Client struct {
	mc     *minio.Client
	bucket string
}

// New создаёт клиент, проверяет существование бакета и при
// cfg.AutoCreateBucket создаёт его.
func New(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.Endpoint == "" || cfg.AccessKey == "" || cfg.SecretKey == "" || cfg.Bucket == "" {
		return nil, fmt.Errorf("s3 config is incomplete: endpoint, access key, secret key and bucket are required")
	}

	mc, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Region: cfg.Region,
		Secure: cfg.UseSSL,
		// 30 секунд на каждый HTTP-запрос к S3: не ждём мёртвый сокет
		// до jobTimeout.
		Transport: &timeoutTransport{inner: http.DefaultTransport, timeout: requestTimeout},
	})
	if err != nil {
		return nil, fmt.Errorf("create s3 client: %w", err)
	}

	exists, err := waitBucket(ctx, mc, cfg.Bucket)
	if err != nil {
		return nil, fmt.Errorf("check bucket %q: %w", cfg.Bucket, err)
	}
	if !exists {
		if !cfg.AutoCreateBucket {
			return nil, fmt.Errorf("bucket %q does not exist", cfg.Bucket)
		}
		if err := mc.MakeBucket(ctx, cfg.Bucket, minio.MakeBucketOptions{}); err != nil {
			return nil, fmt.Errorf("create bucket %q: %w", cfg.Bucket, err)
		}
	}
	return &Client{mc: mc, bucket: cfg.Bucket}, nil
}

// UploadHLS выгружает все файлы нарезки под prefix и возвращает
// результат. Сначала параллельно заливаются медиа-сегменты, затем —
// манифест: пока не залиты все чанки, плейлист в бакете появляться
// не должен. При ошибке уже залитые объекты удаляются (best-effort).
func (c *Client) UploadHLS(ctx context.Context, prefix string, cut *audio_cutter.CutResult) (UploadResult, error) {
	if cut == nil || len(cut.Files) == 0 {
		return UploadResult{}, fmt.Errorf("cut result is empty")
	}
	if prefix == "" {
		return UploadResult{}, fmt.Errorf("prefix is empty")
	}

	var manifest *audio_cutter.OutputFile
	var media []audio_cutter.OutputFile
	for _, f := range cut.Files {
		if f.IsManifest {
			manifest = &f
		} else {
			media = append(media, f)
		}
	}
	if manifest == nil {
		return UploadResult{}, fmt.Errorf("manifest %q is missing in cut result", cut.ManifestName)
	}

	res := UploadResult{Prefix: prefix, TotalBytes: 0}
	uploaded := make([]string, 0, len(cut.Files))

	if err := c.uploadMedia(ctx, prefix, media, &uploaded); err != nil {
		c.cleanup(ctx, uploaded)
		return UploadResult{}, err
	}

	mKey := objectKey(prefix, manifest.Name)
	if err := c.put(ctx, mKey, manifest, manifestCacheControl); err != nil {
		c.cleanup(ctx, append(uploaded, mKey))
		return UploadResult{}, fmt.Errorf("upload manifest: %w", err)
	}
	uploaded = append(uploaded, mKey)

	res.ManifestKey = mKey
	res.UploadedFiles = len(uploaded)
	res.TotalBytes = cut.TotalBytes
	return res, nil
}
