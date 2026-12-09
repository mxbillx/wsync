// Package config загружает конфигурацию сервиса из окружения.
// Локально значения можно задать в .env — он читается, только если файл есть.
package config

import (
	"bufio"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
)

const (
	defaultPort = "8080"

	// Хост и порт Postgres по умолчанию — имя сервиса и порт внутри сети
	// compose; переопределяются только при запуске вне compose против
	// проброшенного на хост порта базы.
	defaultPostgresHost = "postgres"
	defaultPostgresPort = "5432"
	defaultPostgresUser = "wavesync"
	defaultPostgresDB   = "wavesync"
)

// Config — все настройки сервиса.
type Config struct {
	// Postgres — параметры подключения к Postgres.
	Postgres PostgresConfig
	// Port — HTTP-порт сервиса.
	Port string
}

// PostgresConfig — параметры подключения к Postgres отдельными значениями.
type PostgresConfig struct {
	Host     string
	Port     string
	User     string
	Password string
	Name     string // имя базы данных
}

// Load читает .env (если есть), затем переменные окружения и валидирует результат.
func Load() (Config, error) {
	if err := loadDotEnv(".env"); err != nil {
		return Config{}, fmt.Errorf("read .env: %w", err)
	}

	cfg := Config{
		Postgres: PostgresConfig{
			Host:     getenv("POSTGRES_HOST", defaultPostgresHost),
			Port:     getenv("POSTGRES_PORT", defaultPostgresPort),
			User:     getenv("POSTGRES_USER", defaultPostgresUser),
			Password: os.Getenv("POSTGRES_PASSWORD"),
			Name:     getenv("POSTGRES_DB", defaultPostgresDB),
		},
		Port: getenv("PORT", defaultPort),
	}
	if cfg.Postgres.Password == "" {
		return Config{}, fmt.Errorf("POSTGRES_PASSWORD is required")
	}
	return cfg, nil
}

// Addr возвращает адрес для http.Server.
func (c Config) Addr() string {
	return ":" + c.Port
}

// DSN собирает строку подключения postgres://... Пароль экранируется,
// поэтому спецсимволы в нём допустимы.
func (p PostgresConfig) DSN() string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(p.User, p.Password),
		Host:     net.JoinHostPort(p.Host, p.Port),
		Path:     "/" + p.Name,
		RawQuery: "sslmode=disable",
	}
	return u.String()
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
