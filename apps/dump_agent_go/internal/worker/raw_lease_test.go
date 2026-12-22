package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cnesdata/dumpagent/internal/breaker"
	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/rawclient"
	"github.com/cnesdata/dumpagent/internal/upload"
	"github.com/cnesdata/dumpagent/internal/worker"
	"github.com/stretchr/testify/require"
)

type renewerFunc func(context.Context, string, uint64) (time.Time, error)

func (f renewerFunc) Heartbeat(ctx context.Context, id string, fence uint64) (time.Time, error) {
	return f(ctx, id, fence)
}

type leaseLostErr struct{}

func (leaseLostErr) Error() string   { return "raw_heartbeat_status=409 detail=job_owner_lost" }
func (leaseLostErr) LeaseLost() bool { return true }

func TestIntervaloDaLeaseDerivaDoRestanteComPisoETeto(t *testing.T) {
	floor, ceiling := 5*time.Second, 60*time.Second
	require.Equal(t, 40*time.Second, worker.RawLeaseInterval(120*time.Second, floor, ceiling))
	require.Equal(t, floor, worker.RawLeaseInterval(3*time.Second, floor, ceiling))
	require.Equal(t, floor, worker.RawLeaseInterval(-time.Second, floor, ceiling))
	require.Equal(t, ceiling, worker.RawLeaseInterval(300*time.Second, floor, ceiling))
	require.Equal(t, ceiling, worker.RawLeaseInterval(20*time.Minute, floor, ceiling))
}

func TestRelogioAtrasadoNaoAdiaRenovacaoAlemDoTeto(t *testing.T) {
	calls := make(chan time.Time, 4)
	renewer := renewerFunc(func(context.Context, string, uint64) (time.Time, error) {
		calls <- time.Now()
		return time.Now().Add(time.Hour), nil
	})
	start := time.Now()
	job := rawJob()
	job.LeaseUntil = start.Add(time.Hour)
	lease := worker.RawLease{Renewer: renewer, Floor: time.Millisecond, Ceiling: 50 * time.Millisecond}
	_, stop := lease.Keep(context.Background(), &job)
	defer stop()

	select {
	case first := <-calls:
		require.Less(t, first.Sub(start), time.Second)
	case <-time.After(2 * time.Second):
		t.Fatal("renovacao adiada alem do teto")
	}
}

func TestLeaseRenovaNoIntervaloDerivadoDoLeaseUntil(t *testing.T) {
	const ttl = 1200 * time.Millisecond
	calls := make(chan time.Time, 8)
	renewer := renewerFunc(func(context.Context, string, uint64) (time.Time, error) {
		calls <- time.Now()
		return time.Now().Add(ttl), nil
	})
	start := time.Now()
	job := rawJob()
	job.LeaseUntil = start.Add(ttl)
	jobCtx, stop := worker.RawLease{Renewer: renewer, Floor: time.Millisecond}.Keep(
		context.Background(), &job)
	defer stop()

	first := <-calls
	require.GreaterOrEqual(t, first.Sub(start), 300*time.Millisecond)
	require.Less(t, first.Sub(start), time.Second)
	second := <-calls
	require.GreaterOrEqual(t, second.Sub(first), 300*time.Millisecond)
	require.NoError(t, jobCtx.Err())
}

func TestLeaseVencidaUsaPisoEFalhaTransitoriaNaoCancela(t *testing.T) {
	var calls atomic.Int32
	renewer := renewerFunc(func(context.Context, string, uint64) (time.Time, error) {
		if calls.Add(1) == 1 {
			return time.Time{}, errors.New("raw_heartbeat_status=503")
		}
		return time.Now().Add(time.Hour), nil
	})
	job := rawJob()
	job.LeaseUntil = time.Now().Add(-time.Second)
	jobCtx, stop := worker.RawLease{Renewer: renewer, Floor: 5 * time.Millisecond}.Keep(
		context.Background(), &job)
	defer stop()

	require.Eventually(t, func() bool { return calls.Load() >= 2 }, time.Second, time.Millisecond)
	require.NoError(t, jobCtx.Err())
}

func TestHeartbeat409CancelaJobEInterrompeExtracao(t *testing.T) {
	renewer := renewerFunc(func(context.Context, string, uint64) (time.Time, error) {
		return time.Time{}, leaseLostErr{}
	})
	exe, job := newRawExecutor(t), rawJob()
	job.LeaseUntil = time.Now()
	exe.RawExtract = func(ctx context.Context, _ worker.Job) ([]delta.Row, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	jobCtx, stop := worker.RawLease{Renewer: renewer, Floor: time.Millisecond}.Keep(
		context.Background(), &job)
	defer stop()

	_, err := exe.RunRaw(jobCtx, &job)
	require.Error(t, err)
	require.ErrorIs(t, context.Cause(jobCtx), leaseLostErr{})
	items, err := exe.RawOutbox.Peek(10)
	require.NoError(t, err)
	require.Empty(t, items)
}

type leasedEdge struct {
	mu         sync.Mutex
	ttl        time.Duration
	leaseUntil time.Time
	slowDrain  time.Duration
	accepted   atomic.Int32
	expired    atomic.Int32
	heartbeats atomic.Int32
}

func (e *leasedEdge) alive() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return time.Now().Before(e.leaseUntil)
}

func (e *leasedEdge) reject(w http.ResponseWriter) {
	e.expired.Add(1)
	w.WriteHeader(http.StatusConflict)
	_ = json.NewEncoder(w).Encode(map[string]string{"detail": "job_lease_expired"})
}

func (e *leasedEdge) serve(w http.ResponseWriter, r *http.Request) {
	switch {
	case strings.HasSuffix(r.URL.Path, "/heartbeat"):
		e.heartbeats.Add(1)
		e.mu.Lock()
		e.leaseUntil = time.Now().Add(e.ttl)
		until := e.leaseUntil
		e.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"lease_until": until})
	case strings.HasSuffix(r.URL.Path, "/raw-object"):
		_, _ = io.Copy(io.Discard, r.Body)
		if !e.alive() {
			e.reject(w)
		}
	case r.URL.Path == "/api/v1/edge/raw-manifests":
		time.Sleep(e.slowDrain)
		if !e.alive() {
			e.reject(w)
			return
		}
		e.accepted.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"manifest_sha256": strings.Repeat("b", 64)})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func TestDrainMaisLentoQueALeaseMantemManifestoAceito(t *testing.T) {
	edge := &leasedEdge{ttl: 2 * time.Second, slowDrain: 5 * time.Second}
	edge.leaseUntil = time.Now().Add(edge.ttl)
	srv := httptest.NewServer(http.HandlerFunc(edge.serve))
	t.Cleanup(srv.Close)
	client := rawclient.New(srv.URL, srv.Client())
	exe, job := newRawExecutor(t), rawJob()
	exe.RawUploader = upload.NewHTTP(client.HTTPClient())
	job.UploadURL, job.LeaseUntil = srv.URL+"/api/v1/edge/jobs/full-job/raw-object", edge.leaseUntil
	drainer := worker.NewRawDrainer(client, exe.DeltaStore)
	drainer.SpoolDirectory, drainer.Uploader = exe.RawSpoolDirectory, exe.RawUploader
	ctx := context.Background()

	jobCtx, stop := worker.RawLease{Renewer: client, Floor: 10 * time.Millisecond}.Keep(ctx, &job)
	_, err := exe.RunRawSource(jobCtx, []*worker.Job{&job})
	require.NoError(t, err)
	exe.SettleRaw(ctx, func(c context.Context) error { return drainer.Drain(c, exe.RawOutbox) },
		[]worker.LeasedJob{{Job: &job, Ctx: jobCtx, Stop: stop}}, 10*time.Millisecond)

	require.Equal(t, int32(1), edge.accepted.Load())
	require.Zero(t, edge.expired.Load())
	items, err := exe.RawOutbox.Peek(10)
	require.NoError(t, err)
	require.Empty(t, items)
	settled := edge.heartbeats.Load()
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, settled, edge.heartbeats.Load())
}

func TestSettleLiberaJobCanceladoSemEsperarEnvelope(t *testing.T) {
	exe, job := newRawExecutor(t), rawJob()
	_, err := exe.RunRaw(context.Background(), &job)
	require.NoError(t, err)
	jobCtx, cancel := context.WithCancel(context.Background())
	cancel()
	stopped := false
	drains := 0
	exe.SettleRaw(context.Background(), func(context.Context) error {
		drains++
		return errors.New("api=down")
	}, []worker.LeasedJob{{Job: &job, Ctx: jobCtx, Stop: func() { stopped = true }}},
		time.Millisecond)

	require.True(t, stopped)
	require.LessOrEqual(t, drains, 1)
	items, err := exe.RawOutbox.Peek(10)
	require.NoError(t, err)
	require.Len(t, items, 1)
}

func TestSettleRepeteDrainComPausaAteEnvelopeSumir(t *testing.T) {
	exe, job := newRawExecutor(t), rawJob()
	_, err := exe.RunRaw(context.Background(), &job)
	require.NoError(t, err)
	stopped, drains := false, 0
	exe.SettleRaw(context.Background(), func(context.Context) error {
		drains++
		if drains == 1 {
			return errors.New("api=down")
		}
		items, err := exe.RawOutbox.Peek(10)
		require.NoError(t, err)
		return exe.RawOutbox.Delete(items[0].Key)
	}, []worker.LeasedJob{{Job: &job, Ctx: context.Background(), Stop: func() { stopped = true }}},
		time.Millisecond)

	require.Equal(t, 2, drains)
	require.True(t, stopped)
}

func TestSettleEncerraELiberaLeasesQuandoLoopCancela(t *testing.T) {
	exe, job := newRawExecutor(t), rawJob()
	_, err := exe.RunRaw(context.Background(), &job)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	stopped := false
	exe.SettleRaw(ctx, func(context.Context) error {
		cancel()
		return nil
	}, []worker.LeasedJob{{Job: &job, Ctx: context.Background(), Stop: func() { stopped = true }}},
		time.Hour)

	require.True(t, stopped)
	items, err := exe.RawOutbox.Peek(10)
	require.NoError(t, err)
	require.Len(t, items, 1)
}

func TestSettleLiberaJobQuandoVerificacaoDoEnvelopeFalha(t *testing.T) {
	job := rawJob()
	stopped := false
	(&worker.JobExecutor{}).SettleRaw(context.Background(), func(context.Context) error {
		t.Fatal("drain sem jobs pendentes")
		return nil
	}, []worker.LeasedJob{{Job: &job, Ctx: context.Background(), Stop: func() { stopped = true }}},
		time.Millisecond)

	require.True(t, stopped)
}

func TestSettleLiberaLeaseAposFalhasConsecutivasDeDrain(t *testing.T) {
	exe, job := newRawExecutor(t), rawJob()
	_, err := exe.RunRaw(context.Background(), &job)
	require.NoError(t, err)
	stopped, drains := false, 0
	exe.SettleRaw(context.Background(), func(context.Context) error {
		drains++
		return errors.New("raw_ack=invalid_or_retryable status=422")
	}, []worker.LeasedJob{{Job: &job, Ctx: context.Background(), Stop: func() { stopped = true }}},
		time.Millisecond)

	require.True(t, stopped)
	require.Equal(t, worker.RawSettleMaxDrainFailures, drains)
}

func TestSettleNaoContaCircuitoAbertoComoTentativa(t *testing.T) {
	exe, job := newRawExecutor(t), rawJob()
	_, err := exe.RunRaw(context.Background(), &job)
	require.NoError(t, err)
	stopped, drains := false, 0
	exe.SettleRaw(context.Background(), func(context.Context) error {
		drains++
		if drains <= 3*worker.RawSettleMaxDrainFailures {
			return fmt.Errorf("put: %w", breaker.ErrOpen)
		}
		items, err := exe.RawOutbox.Peek(10)
		require.NoError(t, err)
		return exe.RawOutbox.Delete(items[0].Key)
	}, []worker.LeasedJob{{Job: &job, Ctx: context.Background(), Stop: func() { stopped = true }}},
		time.Millisecond)

	require.True(t, stopped)
	require.Equal(t, 3*worker.RawSettleMaxDrainFailures+1, drains)
}
