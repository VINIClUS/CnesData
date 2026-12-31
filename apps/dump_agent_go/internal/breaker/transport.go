package breaker

import (
	"context"
	"errors"
	"net/http"

	"github.com/cnesdata/dumpagent/internal/obs"
)

var errUncounted = errors.New("breaker: uncounted")

type transport struct {
	breaker  *CircuitBreaker
	next     http.RoundTripper
	classify func(int) error
}

// Transport protege next: só erro de rede, 5xx e 429 contam como falha.
//
// Returns: RoundTripper que devolve ErrOpen sem enviar quando o circuito está aberto.
func Transport(b *CircuitBreaker, next http.RoundTripper) http.RoundTripper {
	return newTransport(b, next, statusOutcome)
}

// UploadTransport barra o envio com o circuito aberto, mas só erro de rede move o estado:
// a resposta do upload reflete o armazenamento atrás da API.
//
// Returns: RoundTripper que compartilha o circuito b.
func UploadTransport(b *CircuitBreaker, next http.RoundTripper) http.RoundTripper {
	return newTransport(b, next, func(int) error { return errUncounted })
}

func newTransport(
	b *CircuitBreaker, next http.RoundTripper, classify func(int) error,
) transport {
	if next == nil {
		next = http.DefaultTransport
	}
	return transport{breaker: b, next: next, classify: classify}
}

func (t transport) RoundTrip(req *http.Request) (*http.Response, error) {
	var response *http.Response
	var sendErr error
	err := t.breaker.Call(req.Context(), func(ctx context.Context) error {
		response, sendErr = t.next.RoundTrip(req)
		return t.outcome(ctx, response, sendErr)
	})
	if errors.Is(err, ErrOpen) {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, ErrOpen
	}
	return response, sendErr
}

func (t transport) outcome(ctx context.Context, response *http.Response, sendErr error) error {
	// Cancelamento com causa de prazo (upload parado) é falha de rede.
	if errors.Is(ctx.Err(), context.Canceled) &&
		!errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		return errUncounted
	}
	if sendErr != nil {
		return sendErr
	}
	return t.classify(response.StatusCode)
}

func statusOutcome(code int) error {
	if code < http.StatusBadRequest {
		return nil
	}
	status := &obs.HTTPError{StatusCode: code}
	if obs.Classify(status) == obs.FailurePermanent {
		return errUncounted
	}
	return status
}
