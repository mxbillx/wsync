// Package config загружает конфигурацию сервиса из окружения.
// Локально значения можно задать в .env — он читается, только если файл есть.
package config

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

const defaultPort = "8080"

// Config — все настройки сервиса.
type Config struct {
	// Port — HTTP-порт сервиса.
	Port string
	// UploadSecret — секрет (HMAC) для подписи и проверки upload JWT.
	UploadSecret string
	// S3 — параметры S3-совместимого хранилища (SeaweedFS локально,
	// Object Storage Cloud.ru в проде).
	S3 S3Config
}

// S3Config — параметры подключения к S3 отдельными значениями.
type S3Config struct {
	Endpoint         string
	AccessKey        string
	SecretKey        string
	Bucket           string
	Region           string // регион SigV4; Cloud.ru требует ru-central-1
	UseSSL           bool
	AutoCreateBucket bool // для локальной разработки (SeaweedFS пустой)
}

// Load читает .env (если есть), затем переменные окружения и валидирует результат.
func Load() (Config, error) {
	if err := loadDotEnv(".env"); err != nil {
		return Config{}, fmt.Errorf("read .env: %w", err)
	}

	cfg := Config{
		Port: getenv("PORT", defaultPort),
		// Без секрета мы не можем доверять ни одному upload JWT.
		UploadSecret: os.Getenv("UPLOAD_SECRET"),
		S3: S3Config{
			Endpoint:         os.Getenv("S3_ENDPOINT"),
			AccessKey:        os.Getenv("S3_ACCESS_KEY"),
			SecretKey:        os.Getenv("S3_SECRET_KEY"),
			Bucket:           os.Getenv("S3_BUCKET"),
			Region:           getenv("S3_REGION", "ru-central-1"),
			UseSSL:           getenv("S3_USE_SSL", "false") == "true",
			AutoCreateBucket: os.Getenv("S3_AUTO_CREATE_BUCKET") == "true",
		},
	}
	if cfg.UploadSecret == "" {
		return Config{}, fmt.Errorf("UPLOAD_SECRET is required")
	}
	if cfg.S3.Endpoint == "" || cfg.S3.AccessKey == "" || cfg.S3.SecretKey == "" || cfg.S3.Bucket == "" {
		return Config{}, fmt.Errorf("S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY and S3_BUCKET are required")
	}
	return cfg, nil
}

// Addr возвращает адрес для http.Server.
func (c Config) Addr() string {
	return ":" + c.Port
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// loadDotEnv примитивный парсер KEY=VALUE: пробельные строки и # игнорируются.
// Существующие переменные окружения не перезаписываются.
func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return nil // .env необязателен
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		value = strings.Trim(strings.TrimSpace(value), `"'`)
		if key != "" && os.Getenv(key) == "" {
			os.Setenv(key, value)
		}
	}
	return sc.Err()
}
