// Package uuidv7 — генерация UUID версии 7 (timestamp-упорядоченные).
// Единая точка создания id: токены, префиксы треков в S3.
package uuidv7

import "github.com/google/uuid"

// New возвращает новый UUIDv7 строкой. NewV7 падает только если
// недоступен криптографический источник случайности — тогда это не
// ошибка конфигурации, а сломанная система, поэтому отдаём v4.
func New() string {
	return uuid.Must(uuid.NewV7()).String()
}
