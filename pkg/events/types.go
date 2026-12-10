package events

import "time"

// WaveProcessing — payload события "обработка началась".
type WaveProcessing struct {
	Event     string    `json:"event"`
	StackID   string    `json:"stack_id"`
	WaveID    string    `json:"wave_id"`
	UserID    string    `json:"user_id"`
	Timestamp time.Time `json:"timestamp"`
}

// WaveReady — payload события "wave готов, лежит в S3".
type WaveReady struct {
	Event         string    `json:"event"`
	StackID       string    `json:"stack_id"`
	WaveID        string    `json:"wave_id"`
	UserID        string    `json:"user_id"`
	ManifestKey   string    `json:"manifest_key"`
	DurationSec   float64   `json:"duration_sec"`
	Lufs          float64   `json:"lufs"`
	Peaks         []float64 `json:"peaks"`
	UploadedBytes int64     `json:"uploaded_bytes"`  // зарезервировано (max_upload_bytes из JWT)
	ActualS3Bytes int64     `json:"actual_s3_bytes"` // реально залито в S3
	Timestamp     time.Time `json:"timestamp"`
}

// WaveFailed — payload события "обработка не удалась".
type WaveFailed struct {
	Event         string    `json:"event"`
	StackID       string    `json:"stack_id"`
	WaveID        string    `json:"wave_id"`
	UserID        string    `json:"user_id"`
	ErrorCode     string    `json:"error_code"`
	ErrorMessage  string    `json:"error_message"`
	ReservedBytes int64     `json:"reserved_bytes"` // max_upload_bytes из JWT
	Timestamp     time.Time `json:"timestamp"`
}
