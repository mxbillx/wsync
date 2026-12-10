package upload_jwt

import (
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/golang-jwt/jwt/v5"
)

// UploadClaims — содержимое upload JWT. Сервис сам выдаёт такие токены,
// поэтому поля ровно те, что нужны для проверки загрузки.
type UploadClaims struct {
	UserID         string `json:"user_id"`     // Кому принадлежит квота (для пересчета в Auth/Quota)
	CassetteID     string `json:"cassette_id"` // В какую кассету грузится (для роутинга в Notification Service)
	TakeID         string `json:"take_id"`     // Конкретный слот A/B/C (используется как <uuid> папки в S3)
	MaxUploadBytes int64  `json:"max_upload_bytes"`
	jwt.RegisteredClaims
}

// ParseUploadToken проверяет подпись upload JWT (HMAC) и возвращает claims.
func ParseUploadToken(tokenString, secret string) (*UploadClaims, error) {
	claims := &UploadClaims{}
	token, err := jwt.ParseWithClaims(tokenString, claims, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method %v", t.Header["alg"])
		}
		return []byte(secret), nil
	}, jwt.WithExpirationRequired())
	if err != nil {
		return nil, err
	}
	if !token.Valid {
		return nil, errors.New("invalid token")
	}
	if _, err := uuid.Parse(claims.UserID); err != nil {
		return nil, errors.New("invalid or missing user_id")
	}
	if _, err := uuid.Parse(claims.CassetteID); err != nil {
		return nil, errors.New("invalid or missing cassette_id")
	}
	if _, err := uuid.Parse(claims.TakeID); err != nil {
		return nil, errors.New("invalid or missing take_id")
	}
	if _, err := uuid.Parse(claims.ID); err != nil { // проверка jti
		return nil, errors.New("invalid or missing jti")
	}
	if claims.MaxUploadBytes <= 0 {
		return nil, errors.New("max_upload_bytes missing or non-positive")
	}
	if claims.ExpiresAt != nil && !claims.ExpiresAt.After(time.Now()) {
		return nil, errors.New("token expired")
	}
	return claims, nil
}
