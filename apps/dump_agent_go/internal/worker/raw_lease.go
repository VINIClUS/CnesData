package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/cnesdata/dumpagent/internal/breaker"
	"github.com/cnesdata/dumpagent/internal/obs"
)

// RawLeaseRenewer renova a lease de um job raw e devolve o novo lease_until.
type RawLeaseRenewer interface {
	Heartbeat(ctx context.Context, jobID string, fence uint64) (time.Time, error)
}

// RawLease mantém a lease de um job raw viva até o caller liberar. Ceiling limita o
// intervalo quando o relógio local atrasado faz o lease_until parecer distante; zero
// desativa o teto.
type RawLease struct {
	Renewer RawLeaseRenewer
	Floor   time.Duration
	Ceiling time.Duration
}

// LeasedJob associa um job raw ao contexto e à liberação da sua lease.
type LeasedJob struct {
	Job  *Job
	Ctx  context.Context
	Stop func()
}

func rawLeaseInterval(remaining, floor, ceiling time.Duration) time.Duration {
	interval := max(remaining/3, floor)
	if ceiling > 0 {
		return min(interval, ceiling)
	}
	return interval
}

func rawLeaseLost(err error) bool {
	var lost interface{ LeaseLost() bool }
	return errors.As(err, &lost) && lost.LeaseLost()
}

// Keep renova a lease em um terço do restante, entre Floor e Ceiling, até stop.
// Perda da lease cancela o contexto do job.
func (l RawLease) Keep(ctx context.Context, job *Job) (context.Context, func()) {
	jobCtx, cancel := context.WithCancelCause(ctx)
	renewCtx, stopRenew := context.WithCancel(jobCtx)
	done := obs.SafeGo(func() error {
		l.renew(renewCtx, job, cancel)
		return nil
	}, "raw_lease")
	return jobCtx, func() {
		stopRenew()
		<-done
		cancel(context.Canceled)
	}
}

func (l RawLease) renew(ctx context.Context, job *Job, cancel context.CancelCauseFunc) {
	until := job.LeaseUntil
	for {
		timer := time.NewTimer(rawLeaseInterval(time.Until(until), l.Floor, l.Ceiling))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		next, err := l.Renewer.Heartbeat(ctx, job.ID, job.FencingToken)
		switch {
		case err == nil:
			until = next
		case rawLeaseLost(err):
			slog.Error("raw_lease_lost", "job_id", job.ID, "err", err.Error())
			cancel(err)
			return
		case ctx.Err() == nil:
			slog.Warn("raw_heartbeat_failed", "job_id", job.ID, "err", err.Error())
		}
	}
}

// rawSettleMaxDrainFailures limita a espera por um envelope que nunca é aceito: sem limite, a
// lease seria renovada para sempre e o loop raw deixaria de reivindicar jobs.
const rawSettleMaxDrainFailures = 12

// SettleRaw drena até cada envelope ficar terminal ou sumir, liberando a lease de cada job
// assim que ele assenta, é cancelado ou após rawSettleMaxDrainFailures drains seguidos
// falharem (circuito aberto não conta).
func (e *JobExecutor) SettleRaw(ctx context.Context, drain func(context.Context) error,
	jobs []LeasedJob, pause time.Duration,
) {
	pending := e.releaseSettled(jobs)
	failures := 0
	for len(pending) > 0 && ctx.Err() == nil {
		if err := drain(ctx); err != nil {
			if !errors.Is(err, breaker.ErrOpen) {
				failures++
			}
			slog.Warn("raw_drain_pending", "err", err.Error(), "failures", failures)
			if failures >= rawSettleMaxDrainFailures {
				break
			}
		} else {
			failures = 0
		}
		if pending = e.releaseSettled(pending); len(pending) == 0 {
			break
		}
		timer := time.NewTimer(pause)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
	for _, job := range pending {
		job.Stop()
	}
}

func (e *JobExecutor) releaseSettled(jobs []LeasedJob) []LeasedJob {
	var pending []LeasedJob
	for _, job := range jobs {
		settled, err := e.rawSettled(job.Job)
		if err != nil {
			slog.Warn("raw_settle_check_failed", "job_id", job.Job.ID, "err", err.Error())
		}
		if settled || err != nil || job.Ctx.Err() != nil {
			job.Stop()
			continue
		}
		pending = append(pending, job)
	}
	return pending
}
