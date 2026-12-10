package upload_jwt

import (
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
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
		MaxUploadBytes: maxUploadBytes,
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(ttl)),
			IssuedAt:  jwt.NewNumericDate(time.Now()),
		},
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(secret))
}
