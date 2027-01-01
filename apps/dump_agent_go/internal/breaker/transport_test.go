package breaker_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/cnesdata/dumpagent/internal/breaker"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type closeSpy struct {
	io.Reader
	closed *bool
}

func (c closeSpy) Close() error { *c.closed = true; return nil }

type apiOutcome struct {
	status int
	err    error
}

func sendThrough(
	t *testing.T, ctx context.Context, rt http.RoundTripper, body io.Reader,
) (*http.Response, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://api.invalid", body)
	require.NoError(t, err)
	return rt.RoundTrip(req)
}

func guardedOutcomes(next *apiOutcome, calls *int) http.RoundTripper {
	inner := roundTripFunc(func(*http.Request) (*http.Response, error) {
		*calls++
		if next.err != nil {
			return nil, next.err
		}
		return &http.Response{StatusCode: next.status,
			Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	return breaker.Transport(breaker.New(2, time.Minute, "teste"), inner)
}

func TestTransportContaSomenteFalhaDeRede5xxE429(t *testing.T) {
	cases := map[string]apiOutcome{
		"rede":    {err: errors.New("connection refused")},
		"timeout": {err: context.DeadlineExceeded},
		"500":     {status: 500},
		"502":     {status: 502},
		"429":     {status: 429},
	}
	for name, outcome := range cases {
		t.Run(name, func(t *testing.T) {
			next, calls := outcome, 0
			rt := guardedOutcomes(&next, &calls)
			for range 2 {
				resp, err := sendThrough(t, context.Background(), rt, nil)
				require.Equal(t, outcome.err, err)
				if err == nil {
					require.Equal(t, outcome.status, resp.StatusCode)
				}
			}
			_, err := sendThrough(t, context.Background(), rt, nil)
			require.ErrorIs(t, err, breaker.ErrOpen)
			require.Equal(t, 2, calls)
		})
	}
}

func TestTransportNaoContaNemZeraCom4xxOuCancelamento(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	cases := map[string]struct {
		ctx     context.Context
		outcome apiOutcome
	}{
		"400":          {context.Background(), apiOutcome{status: 400}},
		"403":          {context.Background(), apiOutcome{status: 403}},
		"409_lease":    {context.Background(), apiOutcome{status: 409}},
		"cancelamento": {cancelled, apiOutcome{err: context.Canceled}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			next, calls := apiOutcome{status: 503}, 0
			rt := guardedOutcomes(&next, &calls)
			_, _ = sendThrough(t, context.Background(), rt, nil)
			next = tc.outcome
			for range 5 {
				_, err := sendThrough(t, tc.ctx, rt, nil)
				require.NotErrorIs(t, err, breaker.ErrOpen)
			}
			next = apiOutcome{status: 503}
			_, _ = sendThrough(t, context.Background(), rt, nil)
			_, err := sendThrough(t, context.Background(), rt, nil)
			require.ErrorIs(t, err, breaker.ErrOpen)
		})
	}
}

func TestTransportAbertoFechaOCorpoSemEnviar(t *testing.T) {
	next, calls, closed := apiOutcome{status: 503}, 0, false
	rt := guardedOutcomes(&next, &calls)
	for range 2 {
		_, _ = sendThrough(t, context.Background(), rt, nil)
	}

	_, err := sendThrough(t, context.Background(), rt,
		closeSpy{Reader: strings.NewReader("parquet"), closed: &closed})

	require.ErrorIs(t, err, breaker.ErrOpen)
	require.True(t, closed)
	require.Equal(t, 2, calls)
}

func TestUploadTransportSoContaErroDeRede(t *testing.T) {
	shared := breaker.New(2, time.Minute, "teste")
	next := apiOutcome{status: 503}
	upload := breaker.UploadTransport(shared, roundTripFunc(
		func(*http.Request) (*http.Response, error) {
			if next.err != nil {
				return nil, next.err
			}
			return &http.Response{StatusCode: next.status, Body: http.NoBody}, nil
		}))
	for range 5 {
		_, err := sendThrough(t, context.Background(), upload, nil)
		require.NoError(t, err)
	}
	next = apiOutcome{err: errors.New("connection reset")}
	for range 2 {
		_, err := sendThrough(t, context.Background(), upload, nil)
		require.Equal(t, next.err, err)
	}

	_, err := sendThrough(t, context.Background(), upload, nil)

	require.ErrorIs(t, err, breaker.ErrOpen)
}

func TestTransportSemBaseUsaOPadraoESucessoZeraAContagem(t *testing.T) {
	status := http.StatusServiceUnavailable
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
	}))
	defer server.Close()
	client := &http.Client{Transport: breaker.Transport(breaker.New(2, time.Minute, "teste"), nil)}
	for _, code := range []int{503, 200, 503, 200} {
		status = code

		response, err := client.Get(server.URL)

		require.NoError(t, err)
		require.Equal(t, code, response.StatusCode)
		require.NoError(t, response.Body.Close())
	}
}

func TestTransportContaCancelamentoComCausaDePrazo(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(context.DeadlineExceeded)
	next, calls := apiOutcome{err: context.Canceled}, 0
	rt := guardedOutcomes(&next, &calls)
	for range 2 {
		_, _ = sendThrough(t, ctx, rt, nil)
	}

	_, err := sendThrough(t, ctx, rt, nil)

	require.ErrorIs(t, err, breaker.ErrOpen)
	require.Equal(t, 2, calls)
}
