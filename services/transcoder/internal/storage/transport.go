// Транспорт с per-request таймаутом для minio-go: minio (v7.4.1)
// принимает только http.RoundTripper, поэтому потолок на один HTTP-запрос
// (чанк выгрузки, чтение ответа) реализуем обёрткой над RoundTrip.
package storage

import (
	"context"
	"io"
	"net/http"
	"time"
)

// requestTimeout — потолок на один HTTP-запрос к S3. Мёртвый сокет не
// должен висеть до конца jobTimeout (2 минуты).
const requestTimeout = 30 * time.Second

type timeoutTransport struct {
	inner   http.RoundTripper
	timeout time.Duration
}

// RoundTrip кладёт дедлайн на каждый запрос. Cancel контекста переносится
// в обёртку тела ответа: streaming-чтение (io.Copy при выгрузке) обрывается
// по дедлайну, а не сразу после RoundTrip.
func (t *timeoutTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithTimeout(req.Context(), t.timeout)
	req = req.WithContext(ctx)

	resp, err := t.inner.RoundTrip(req)
	if err != nil {
		cancel()
		return nil, err
	}
	resp.Body = &cancelBody{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

type cancelBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelBody) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}
