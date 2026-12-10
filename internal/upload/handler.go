// Package upload — HTTP-эндпоинт POST /upload: склеивает audio_security
// (проверка загрузки), audio_cutter (нарезка в HLS) и storage (выгрузка в S3).
package upload

import (
	"encoding/json"
	"log"
	"net/http"

	"github.com/google/uuid"

	"github.com/mxbillx/wsync-transcoder/internal/audio_cutter"
	"github.com/mxbillx/wsync-transcoder/internal/audio_security"
	"github.com/mxbillx/wsync-transcoder/internal/lufs_checker"
	"github.com/mxbillx/wsync-transcoder/internal/storage"
)

// Handler обрабатывает загрузку трека. Все зависимости создаются один раз.
type Handler struct {
	validator *audio_security.Validator
	cutter    *audio_cutter.Cutter
	storage   *storage.Client
	lufs      *lufs_checker.Checker
}

// NewHandler собирает хендлер.
func NewHandler(v *audio_security.Validator, c *audio_cutter.Cutter, s *storage.Client, l *lufs_checker.Checker) *Handler {
	return &Handler{validator: v, cutter: c, storage: s, lufs: l}
}

// Register добавляет маршрут в mux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /upload", h.handle)
}

// uploadResponse — ответ об успешной обработке.
type uploadResponse struct {
	ManifestKey   string  `json:"manifest_key"`
	Prefix        string  `json:"prefix"`
	UploadedFiles int     `json:"uploaded_files"`
	SegmentCount  int     `json:"segment_count"`
	Lufs          float64 `json:"lufs"`
}

// handle: проверка -> нарезка -> выгрузка. На любом шаге временные
// каталоги удаляются, клиенту возвращается краткий статус.
func (h *Handler) handle(w http.ResponseWriter, r *http.Request) {
	meta, vErr := h.validator.Inspect(r.Context(), r)
	if vErr != nil {
		respondError(w, vErr)
		return
	}
	defer audio_security.CleanupDir(meta)

	lufs, err := h.lufs.Check(r.Context(), meta.FilePath)
	if err != nil {
		log.Printf("upload: lufs check failed: %v", err)
		http.Error(w, "lufs check failed", http.StatusInternalServerError)
		return
	}

	cut, err := h.cutter.Cut(r.Context(), meta)
	if err != nil {
		log.Printf("upload: cut failed: %v", err)
		http.Error(w, "cut failed", http.StatusInternalServerError)
		return
	}
	defer cut.Cleanup()

	prefix := "tracks/" + uuid.NewString()
	res, err := h.storage.UploadHLS(r.Context(), prefix, cut)
	if err != nil {
		log.Printf("upload: s3 upload failed: %v", err)
		http.Error(w, "upload to storage failed", http.StatusInternalServerError)
		return
	}

	log.Printf("upload: ok prefix=%s files=%d segments=%d bytes=%d lufs=%.1f",
		res.Prefix, res.UploadedFiles, cut.SegmentCount, res.TotalBytes, lufs)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(uploadResponse{
		ManifestKey:   res.ManifestKey,
		Prefix:        res.Prefix,
		UploadedFiles: res.UploadedFiles,
		SegmentCount:  cut.SegmentCount,
		Lufs:          lufs,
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
