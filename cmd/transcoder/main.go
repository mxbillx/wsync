package main

import (
	"context"
	"database/sql"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib" // регистрирует драйвер "pgx" для database/sql
	"github.com/pressly/goose/v3"

	"github.com/mxbillx/wsync-transcoder/internal/audio_cutter"
	"github.com/mxbillx/wsync-transcoder/internal/lufs_checker"
	"github.com/mxbillx/wsync-transcoder/internal/audio_security"
	"github.com/mxbillx/wsync-transcoder/internal/config"
	"github.com/mxbillx/wsync-transcoder/internal/storage"
	"github.com/mxbillx/wsync-transcoder/internal/upload"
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

	dsn := cfg.Postgres.DSN()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()

	if err := migrate(dsn); err != nil {
		return err
	}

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
		if err := pool.Ping(ctx); err != nil {
			http.Error(w, "db unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	upload.NewHandler(validator, audio_cutter.NewCutter(), s3Client, lufs_checker.NewChecker()).Register(mux)

	srv := &http.Server{
		Addr:              cfg.Addr(),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("listening on %s", cfg.Addr())
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	log.Println("shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return err
	}
	return nil
}

// migrate применяет миграции goose из каталога migrations при старте.
func migrate(dsn string) error {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	if err := goose.SetDialect("postgres"); err != nil {
		return err
	}

	// Относительный путь — в Docker каталог migrations кладём рядом с бинарником.
	if err := goose.Up(db, "migrations"); err != nil {
		return err
	}
	log.Println("migrations applied")
	return nil
}
