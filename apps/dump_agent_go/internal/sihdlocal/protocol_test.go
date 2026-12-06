package sihdlocal_test

import (
	"bytes"
	"testing"

	"github.com/cnesdata/dumpagent/internal/sihdlocal"
	"github.com/stretchr/testify/require"
)

func TestProtocoloPreservaTiposENulos(t *testing.T) {
	want := sihdlocal.Frame{Version: sihdlocal.ProtocolVersion, Type: sihdlocal.FrameRow,
		Cells: []sihdlocal.Cell{
			{Type: sihdlocal.CellText, Text: "202601"},
			{Type: sihdlocal.CellInteger, Integer: 12},
			{Type: sihdlocal.CellDecimal, Decimal: "1234.56"},
			{Type: sihdlocal.CellText, Null: true},
		}}
	var pipe bytes.Buffer
	require.NoError(t, sihdlocal.WriteFrame(&pipe, want))
	got, err := sihdlocal.ReadFrame(&pipe)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestProtocoloRejeitaVersaoDesconhecida(t *testing.T) {
	pipe := bytes.NewBufferString(`{"version":2,"type":"done"}` + "\n")
	_, err := sihdlocal.ReadFrame(pipe)
	require.ErrorContains(t, err, "protocol_version")
}

func TestProtocoloRejeitaConsultaForaDasTabelasHistoricas(t *testing.T) {
	request := sihdlocal.Request{Version: sihdlocal.ProtocolVersion,
		Subtype: "SIHD_PRODUCAO", Competencia: "202601"}
	require.ErrorContains(t, request.Validate(), "sihd_subtype")
}
