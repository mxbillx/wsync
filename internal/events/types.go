package events

import "time"

// TakeProcessing — payload события "обработка началась".
type TakeProcessing struct {
	Event      string    `json:"event"`
	CassetteID string    `json:"cassette_id"`
	TakeID     string    `json:"take_id"`
	UserID     string    `json:"user_id"`
	Timestamp  time.Time `json:"timestamp"`
}

// TakeReady — payload события "take готов, лежит в S3".
type TakeReady struct {
	Event         string    `json:"event"`
	CassetteID    string    `json:"cassette_id"`
	TakeID        string    `json:"take_id"`
	UserID        string    `json:"user_id"`
	ManifestKey   string    `json:"manifest_key"`
	DurationSec   float64   `json:"duration_sec"`
	Lufs          float64   `json:"lufs"`
	Peaks         []float64 `json:"peaks"`
	UploadedBytes int64     `json:"uploaded_bytes"`  // зарезервировано (max_upload_bytes из JWT)
	ActualS3Bytes int64     `json:"actual_s3_bytes"` // реально залито в S3
	Timestamp     time.Time `json:"timestamp"`
}

// TakeFailed — payload события "обработка не удалась".
type TakeFailed struct {
	Event         string    `json:"event"`
	CassetteID    string    `json:"cassette_id"`
	TakeID        string    `json:"take_id"`
	UserID        string    `json:"user_id"`
	ErrorCode     string    `json:"error_code"`
	ErrorMessage  string    `json:"error_message"`
	ReservedBytes int64     `json:"reserved_bytes"` // max_upload_bytes из JWT
	Timestamp     time.Time `json:"timestamp"`
}
