package sihdlocal

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"

	"github.com/cnesdata/dumpagent/internal/extractor"
)

type Rows struct {
	ctx     context.Context
	child   childProcess
	decoder *Decoder
	columns []extractor.SihdColumn
	cells   []Cell
	err     error
	done    bool
	closed  bool
}

func (r *Rows) Next() bool {
	if r.closed {
		return false
	}
	if err := r.ctx.Err(); err != nil {
		r.err = err
		_ = r.Close()
		return false
	}
	frame, err := r.decoder.Decode()
	if err != nil {
		r.err = fmt.Errorf("sihd_protocol: %w", err)
		_ = r.Close()
		return false
	}
	switch frame.Type {
	case FrameRow:
		r.cells = frame.Cells
		return true
	case FrameDone:
		r.done = true
		_ = r.Close()
	case FrameError:
		r.err = fmt.Errorf("sihd_helper code=%s", frame.Code)
		_ = r.Close()
	default:
		r.err = fmt.Errorf("sihd_frame=unexpected type=%s", frame.Type)
		_ = r.Close()
	}
	return false
}

func (r *Rows) Scan(dest ...any) error {
	if len(dest) != len(r.columns) || len(r.cells) != len(r.columns) {
		return fmt.Errorf("sihd_columns=mismatch")
	}
	for i, column := range r.columns {
		if err := assignCell(dest[i], r.cells[i], column.Kind); err != nil {
			return fmt.Errorf("sihd_column index=%d: %w", i, err)
		}
	}
	return nil
}

func assignCell(dest any, cell Cell, kind extractor.SihdKind) error {
	if cell.Type != cellType(kind) {
		return fmt.Errorf("sihd_cell_type=%s", cell.Type)
	}
	switch target := dest.(type) {
	case *sql.NullString:
		*target = sql.NullString{String: cell.Text, Valid: !cell.Null}
	case *sql.NullInt64:
		*target = sql.NullInt64{Int64: cell.Integer, Valid: !cell.Null}
	case *sql.NullFloat64:
		if cell.Null {
			*target = sql.NullFloat64{}
			return nil
		}
		value, err := strconv.ParseFloat(cell.Decimal, 64)
		if err != nil {
			return fmt.Errorf("sihd_decimal=invalid")
		}
		*target = sql.NullFloat64{Float64: value, Valid: true}
	default:
		return fmt.Errorf("sihd_scan_target=unsupported")
	}
	return nil
}

func (r *Rows) Err() error { return r.err }

func (r *Rows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	_ = r.child.Stdout().Close()
	if !r.done {
		_ = r.child.Kill()
	}
	if err := r.child.Wait(); err != nil && r.err == nil {
		r.err = fmt.Errorf("sihd_helper_exit: %w", err)
	}
	return nil
}
