package extractor_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/stretchr/testify/require"
)

type localSihdQueryer struct{ rows extractor.SihdRows }

func (q localSihdQueryer) QueryContext(
	_ context.Context, query string, args ...any,
) (extractor.SihdRows, error) {
	if !strings.Contains(query, "FROM TB_HPA") || len(args) != 1 || args[0] != "202601" {
		return nil, fmt.Errorf("unexpected_query")
	}
	return q.rows, nil
}

type localSihdRows struct{ read bool }

func (r *localSihdRows) Next() bool {
	if r.read {
		return false
	}
	r.read = true
	return true
}

func (r *localSihdRows) Scan(dest ...any) error {
	values := []any{"3526100012345", "3541300001", int64(12), int64(2), nil,
		"202601", "0303010037", int64(3), float64(1234.56), nil}
	for i, value := range values {
		switch target := dest[i].(type) {
		case *sql.NullString:
			if value != nil {
				*target = sql.NullString{String: value.(string), Valid: true}
			}
		case *sql.NullInt64:
			*target = sql.NullInt64{Int64: value.(int64), Valid: true}
		case *sql.NullFloat64:
			*target = sql.NullFloat64{Float64: value.(float64), Valid: true}
		}
	}
	return nil
}

func (r *localSihdRows) Err() error   { return nil }
func (r *localSihdRows) Close() error { return nil }

func TestSihdRawAceitaFluxoLocalComTiposENulos(t *testing.T) {
	queryer := localSihdQueryer{rows: &localSihdRows{}}
	rows, err := extractor.ExtractSihdRaw(
		context.Background(), queryer, "2026-01", "SIHD_PROC_AIH",
	)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, int64(12), rows[0]["PA_SEQ_PRINC"])
	require.Equal(t, "1234.56", rows[0]["PA_VALOR"])
	require.Nil(t, rows[0]["PA_CNES"])
	require.Nil(t, rows[0]["PA_PF_CBO"])
}
