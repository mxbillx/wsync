package config

import "testing"

func TestPostgresConfigDSN(t *testing.T) {
	tests := []struct {
		name string
		cfg  PostgresConfig
		want string
	}{
		{
			name: "обычный пароль",
			cfg:  PostgresConfig{Host: "postgres", Port: "5432", User: "wavesync", Password: "secret", Name: "wavesync"},
			want: "postgres://wavesync:secret@postgres:5432/wavesync?sslmode=disable",
		},
		{
			name: "спецсимволы в пароле",
			cfg:  PostgresConfig{Host: "postgres", Port: "5432", User: "wavesync", Password: "p@ss:/w%rd", Name: "wavesync"},
			want: "postgres://wavesync:p%40ss%3A%2Fw%25rd@postgres:5432/wavesync?sslmode=disable",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.cfg.DSN(); got != tt.want {
				t.Errorf("DSN() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestLoadRequiresPassword(t *testing.T) {
	t.Setenv("POSTGRES_PASSWORD", "")

	if _, err := Load(); err == nil {
		t.Error("Load() без POSTGRES_PASSWORD: err = nil, want error")
	}
}
