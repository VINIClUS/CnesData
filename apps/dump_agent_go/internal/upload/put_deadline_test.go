package upload

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type trickleReader struct {
	remaining int
	pause     time.Duration
}

func (r *trickleReader) Read(buffer []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	time.Sleep(r.pause)
	n := copy(buffer, strings.Repeat("x", 1024))
	r.remaining--
	return n, nil
}

type zeroReader struct{}

func (zeroReader) Read(buffer []byte) (int, error) { return len(buffer), nil }

func replyAfter(t *testing.T, delay time.Duration) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-time.After(delay):
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func putBody(t *testing.T, uploader *HTTP, url string, body io.Reader) (int64, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	size, err := uploader.PutRaw(ctx, RawPutRequest{URL: url, Body: body})
	require.NoError(t, ctx.Err())
	return size, err
}

func TestPutRawLentoEmAndamentoNaoEhAbortado(t *testing.T) {
	srv := replyAfter(t, 0)
	client := srv.Client()
	client.Timeout = 200 * time.Millisecond
	uploader := NewHTTP(client)
	uploader.deadline.stall = 500 * time.Millisecond

	size, err := putBody(t, uploader, srv.URL,
		&trickleReader{remaining: 14, pause: 50 * time.Millisecond})

	require.NoError(t, err)
	require.EqualValues(t, 14*1024, size)
	require.Equal(t, 200*time.Millisecond, client.Timeout)
}

func TestPutRawAbortaCorpoSemProgressoAntesDoPrazoTotal(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		<-release
	}))
	defer srv.Close()
	defer close(release)
	uploader := NewHTTP(srv.Client())
	uploader.deadline.stall = 300 * time.Millisecond

	_, err := putBody(t, uploader, srv.URL, io.LimitReader(zeroReader{}, 256<<20))

	require.ErrorIs(t, err, errUploadStalled)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestPutRawEsperaARespostaAlemDoLimiteSemProgresso(t *testing.T) {
	srv := replyAfter(t, 600*time.Millisecond)
	uploader := NewHTTP(srv.Client())
	uploader.deadline.stall = 300 * time.Millisecond

	_, err := putBody(t, uploader, srv.URL, strings.NewReader("x"))

	require.NoError(t, err)
}

func TestPutRawAbortaQuandoARespostaNaoChegaNaFolga(t *testing.T) {
	srv := replyAfter(t, time.Minute)
	uploader := NewHTTP(srv.Client())
	uploader.deadline.responseGrace = 300 * time.Millisecond

	_, err := putBody(t, uploader, srv.URL, strings.NewReader("x"))

	require.ErrorIs(t, err, errUploadStalled)
}

func TestPutRawAbortaNoPrazoTotalMesmoComProgresso(t *testing.T) {
	srv := replyAfter(t, 0)
	uploader := NewHTTP(srv.Client())
	uploader.deadline.floor = 300 * time.Millisecond

	_, err := putBody(t, uploader, srv.URL,
		&trickleReader{remaining: 100, pause: 50 * time.Millisecond})

	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestPrazoDoUploadRawCobre256MiBA1Mbps(t *testing.T) {
	const size, bitsPerSecond = 256 << 20, 1_000_000
	transfer := time.Duration(size * 8 / bitsPerSecond * int64(time.Second))
	deadline := rawDeadline()

	require.GreaterOrEqual(t, deadline.forSize(size),
		deadline.stall+transfer+deadline.responseGrace)
	require.LessOrEqual(t, deadline.forSize(size), 40*time.Minute)
	require.Equal(t, 4*time.Minute, deadline.forSize(0))
	require.Equal(t, 40*time.Minute, deadline.forSize(10<<30))
}
