package upload

import (
	"context"
	"fmt"
	"io"
	"time"
)

var errUploadStalled = fmt.Errorf("raw_upload=stalled: %w", context.DeadlineExceeded)

// O teto cobre 256 MiB a 1 Mbps (125000 B/s, ~36 min). responseGrace é a espera depois do
// corpo lido: o esvaziamento dos buffers de envio e a gravação da API no object store.
const (
	rawUploadStall          = 60 * time.Second
	rawUploadResponseGrace  = 3 * time.Minute
	rawUploadFloor          = rawUploadStall + rawUploadResponseGrace
	rawUploadCeiling        = 40 * time.Minute
	rawUploadBytesPerSecond = 125_000
)

type uploadDeadline struct {
	floor          time.Duration
	ceiling        time.Duration
	bytesPerSecond int64
	stall          time.Duration
	responseGrace  time.Duration
}

func rawDeadline() uploadDeadline {
	return uploadDeadline{
		floor: rawUploadFloor, ceiling: rawUploadCeiling,
		bytesPerSecond: rawUploadBytesPerSecond,
		stall:          rawUploadStall, responseGrace: rawUploadResponseGrace,
	}
}

func (d uploadDeadline) forSize(size int64) time.Duration {
	transfer := time.Duration(size/d.bytesPerSecond) * time.Second
	return min(d.floor+transfer, d.ceiling)
}

// watch limita o envio ao prazo total e o aborta quando o corpo fica stall sem ser lido.
func (d uploadDeadline) watch(
	parent context.Context, size int64, body io.Reader,
) (context.Context, io.Reader, func()) {
	bounded, release := context.WithTimeout(parent, d.forSize(size))
	ctx, cancel := context.WithCancelCause(bounded)
	timer := time.AfterFunc(d.stall, func() { cancel(errUploadStalled) })
	reader := &progressReader{r: body, timer: timer, deadline: d}
	return ctx, reader, func() {
		timer.Stop()
		cancel(context.Canceled)
		release()
	}
}

type progressReader struct {
	r        io.Reader
	timer    *time.Timer
	deadline uploadDeadline
}

func (p *progressReader) Read(buffer []byte) (int, error) {
	n, err := p.r.Read(buffer)
	wait := p.deadline.stall
	if err == io.EOF {
		wait = p.deadline.responseGrace
	}
	if p.timer.Stop() {
		p.timer.Reset(wait)
	}
	return n, err
}
