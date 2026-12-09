// Package config загружает конфигурацию сервиса из окружения.
// Локально значения можно задать в .env — он читается, только если файл есть.
package config

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

const (
	defaultPort = "8080"
)

// Config — все настройки сервиса.
type Config struct {
	// PostgresDSN — строка подключения к Postgres (postgres://user:pass@host:port/db?sslmode=disable).
	PostgresDSN string
	// Port — HTTP-порт сервиса.
	Port string
}

// Load читает .env (если есть), затем переменные окружения и валидирует результат.
func Load() (Config, error) {
	loadDotEnv(".env")

	cfg := Config{
		PostgresDSN: os.Getenv("POSTGRES_DSN"),
		Port:        getenv("PORT", defaultPort),
	}
	if cfg.PostgresDSN == "" {
		return Config{}, fmt.Errorf("POSTGRES_DSN is required")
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
func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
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
}
