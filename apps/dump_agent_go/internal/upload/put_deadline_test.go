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

func TestPutRawLentoEmAndamentoNaoEhAbortadoPeloTimeoutDoCliente(t *testing.T) {
	const clientTimeout, pause = 200 * time.Millisecond, 100 * time.Millisecond
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		chunk := make([]byte, 1024)
		for {
			time.Sleep(pause)
			if _, err := io.ReadFull(r.Body, chunk); err != nil {
				break
			}
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	client := srv.Client()
	client.Timeout = clientTimeout

	size, err := NewHTTP(client).PutRaw(context.Background(), RawPutRequest{
		URL: srv.URL, Body: strings.NewReader(strings.Repeat("x", 4096)),
	})

	require.NoError(t, err)
	require.EqualValues(t, 4096, size)
	require.Equal(t, clientTimeout, client.Timeout)
}

func TestPutRawAbortaConexaoTravadaNoPrazoDoUpload(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		<-release
	}))
	defer srv.Close()
	defer close(release)
	uploader := NewHTTP(srv.Client())
	uploader.deadline.floor = 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := uploader.PutRaw(ctx, RawPutRequest{URL: srv.URL, Body: strings.NewReader("x")})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, ctx.Err())
}

func TestPrazoDoUploadRawCresceComOTamanhoEntrePisoETeto(t *testing.T) {
	deadline := NewHTTP(nil).deadline

	require.Equal(t, time.Minute, deadline.forSize(0))
	require.Equal(t, time.Minute+80*time.Second, deadline.forSize(10<<20))
	require.Equal(t, 30*time.Minute, deadline.forSize(10<<30))
}
