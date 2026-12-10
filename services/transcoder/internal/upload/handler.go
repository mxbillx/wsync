// Package upload — HTTP-эндпоинт POST /upload. Хендлер только валидирует
// загрузку (audio_security) и передаёт файл в пул воркеров; нарезка,
// выгрузка в S3 и события публикуются асинхронно, поэтому клиент сразу
// получает 202 Accepted.
package upload

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"

	"github.com/mxbillx/wsync/services/transcoder/internal/audio_security"
	"github.com/mxbillx/wsync/services/transcoder/internal/core/workers"
)

// retryAfterSeconds — сколько секунд клиенту подождать до повтора при 429.
const retryAfterSeconds = "5"

// Handler обрабатывает загрузку трека. Все зависимости создаются один раз.
type Handler struct {
	validator *audio_security.Validator
	pool      *workers.Pool
}

// NewHandler собирает хендлер.
func NewHandler(v *audio_security.Validator, pool *workers.Pool) *Handler {
	return &Handler{validator: v, pool: pool}
}

// Register добавляет маршрут в mux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /upload", h.handle)
}

// acceptedResponse — тело ответа 202: wave принят в обработку.
type acceptedResponse struct {
	StackID string `json:"stack_id"`
	WaveID  string `json:"wave_id"`
	UserID  string `json:"user_id"`
	Status  string `json:"status"`
}

// handle: валидация -> постановка в пул -> 202. Дальнейшая обработка живёт
// в воркере и переживает HTTP-запрос, поэтому контекст запроса не годится —
// используем Background и свой таймаут внутри воркера.
func (h *Handler) handle(w http.ResponseWriter, r *http.Request) {
	meta, vErr := h.validator.Inspect(context.Background(), r)
	if vErr != nil {
		respondError(w, vErr)
		return
	}

	if err := h.pool.Submit(workers.Job{Meta: meta}); err != nil {
		// Задача не принята, воркер файл не увидит — прибираемся здесь.
		audio_security.CleanupDir(meta)
		log.Printf("upload: submit rejected: %v", err)
		switch {
		case errors.Is(err, workers.ErrQueueFull):
			// Очередь временно забита — клиенту стоит повторить позже.
			w.Header().Set("Retry-After", retryAfterSeconds)
			http.Error(w, `{"error":"queue_full"}`, http.StatusTooManyRequests)
		default: // workers.ErrPoolStopped и прочее — сервис останавливается.
			http.Error(w, `{"error":"service_unavailable"}`, http.StatusServiceUnavailable)
		}
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(acceptedResponse{
		StackID: meta.StackID,
		WaveID:  meta.WaveID,
		UserID:  meta.UserID,
		Status:  "processing",
	})
}

// respondError маппит ошибку проверки на HTTP-статус и машинный код.
func respondError(w http.ResponseWriter, vErr *audio_security.ValidationError) {
	log.Printf("upload: validation failed: %v", vErr)
	status := http.StatusBadRequest
	switch vErr.Code {
	case audio_security.CodeUnauthorized:
		status = http.StatusUnauthorized
	case audio_security.CodeTooLarge:
		status = http.StatusRequestEntityTooLarge
	case audio_security.CodeInternal:
		status = http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/json")
	http.Error(w, `{"error":"`+string(vErr.Code)+`"}`, status)
}
