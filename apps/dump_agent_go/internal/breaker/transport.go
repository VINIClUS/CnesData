package breaker

import (
	"context"
	"errors"
	"net/http"

	"github.com/cnesdata/dumpagent/internal/obs"
)

var errUncounted = errors.New("breaker: uncounted")

type transport struct {
	breaker *CircuitBreaker
	next    http.RoundTripper
}

// Transport protege next: só erro de rede, 5xx e 429 contam como falha.
//
// Returns: RoundTripper que devolve ErrOpen sem enviar quando o circuito está aberto.
func Transport(b *CircuitBreaker, next http.RoundTripper) http.RoundTripper {
	if next == nil {
		next = http.DefaultTransport
	}
	return transport{breaker: b, next: next}
}

func (t transport) RoundTrip(req *http.Request) (*http.Response, error) {
	var response *http.Response
	var sendErr error
	err := t.breaker.Call(req.Context(), func(ctx context.Context) error {
		response, sendErr = t.next.RoundTrip(req)
		return outcome(ctx, response, sendErr)
	})
	if errors.Is(err, ErrOpen) {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, ErrOpen
	}
	return response, sendErr
}

func outcome(ctx context.Context, response *http.Response, sendErr error) error {
	if errors.Is(ctx.Err(), context.Canceled) {
		return errUncounted
	}
	if sendErr != nil {
		return sendErr
	}
	if response.StatusCode < http.StatusBadRequest {
		return nil
	}
	status := &obs.HTTPError{StatusCode: response.StatusCode}
	if obs.Classify(status) == obs.FailurePermanent {
		return errUncounted
	}
	return status
}
