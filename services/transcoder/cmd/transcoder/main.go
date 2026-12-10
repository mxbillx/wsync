package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/mxbillx/wsync/pkg/events"
	"github.com/mxbillx/wsync/services/transcoder/internal/audio_cutter"
	"github.com/mxbillx/wsync/services/transcoder/internal/audio_security"
	"github.com/mxbillx/wsync/services/transcoder/internal/config"
	"github.com/mxbillx/wsync/services/transcoder/internal/core/workers"
	"github.com/mxbillx/wsync/services/transcoder/internal/lufs_checker"
	"github.com/mxbillx/wsync/services/transcoder/internal/storage"
	"github.com/mxbillx/wsync/services/transcoder/internal/upload"
)

const shutdownTimeout = 10 * time.Second

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	validator, err := audio_security.NewValidator(cfg.UploadSecret)
	if err != nil {
		return err
	}

	s3Client, err := storage.New(ctx, storage.Config{
		Endpoint:         cfg.S3.Endpoint,
		AccessKey:        cfg.S3.AccessKey,
		SecretKey:        cfg.S3.SecretKey,
		Bucket:           cfg.S3.Bucket,
		Region:           cfg.S3.Region,
		UseSSL:           cfg.S3.UseSSL,
		AutoCreateBucket: cfg.S3.AutoCreateBucket,
	})
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	pub, err := events.Connect(cfg.NATS.URL, cfg.NATS.Token, cfg.NATS.Subject)
	if err != nil {
		return fmt.Errorf("connect nats: %w", err)
	}
	defer pub.Close()

	// Пул переживает HTTP-запросы: при остановке дожидается уже взятых задач.
	pool, err := workers.New(cfg.TranscoderWorkers, pub.JetStream(), cfg.NATS.JobsSubject,
		pub, lufs_checker.NewChecker(), audio_cutter.NewCutter(), s3Client)
	if err != nil {
		return fmt.Errorf("create worker pool: %w", err)
	}
	defer pool.Stop()

	upload.NewHandler(validator, pool).Register(mux)

	srv := &http.Server{
		Addr:              cfg.TranscoderAddr(),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("listening on %s", cfg.TranscoderAddr())
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	log.Println("shutting down...")

	// Порядок остановки важен: сначала HTTP (новые задачи не приходят),
	// затем pool.Stop() — дорабатывающие воркеры публикуют события, и
	// только потом pub.Close() (Drain) — иначе WaveReady уйдёт в закрытый
	// NATS. Выполняется в порядке defer (LIFO): srv.Shutdown -> pool.Stop
	// -> pub.Close.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return err
	}
	return nil
}
