package jwt

import (
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/mxbillx/wsync/pkg/uuidv7"
)

// GenerateUploadToken подписывает upload JWT тем же форматом, который
// ожидает ParseUploadToken: HMAC, exp обязателен, max_upload_bytes > 0.
// maxUploadBytes — лимит размера загрузки в байтах, ttl — время жизни.
func GenerateUploadToken(secret string, maxUploadBytes int64, ttl time.Duration) (string, error) {
	if secret == "" {
		return "", fmt.Errorf("secret is required")
	}
	if maxUploadBytes <= 0 {
		return "", fmt.Errorf("maxUploadBytes must be positive")
	}

	claims := UploadClaims{
		ID:             uuidv7.New(),
		ExpiresAt:      jwt.NewNumericDate(time.Now().Add(ttl)),
		IssuedAt:       jwt.NewNumericDate(time.Now()),
		MaxUploadBytes: maxUploadBytes,
		UserID:         uuidv7.New(),
		StackID:        uuidv7.New(),
		WaveID:         uuidv7.New(),
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(secret))
}
