package sihdlocal

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/stretchr/testify/require"
)

type fakeChild struct {
	input  bytes.Buffer
	output io.ReadCloser
	killed bool
	waited bool
}

type fakeInput struct{ *bytes.Buffer }

func (fakeInput) Close() error { return nil }

func (p *fakeChild) Stdin() io.WriteCloser { return fakeInput{&p.input} }
func (p *fakeChild) Stdout() io.ReadCloser { return p.output }
func (p *fakeChild) Wait() error           { p.waited = true; return nil }
func (p *fakeChild) Kill() error           { p.killed = true; return nil }

func frameStream(t *testing.T, frames ...Frame) io.ReadCloser {
	t.Helper()
	var data bytes.Buffer
	for _, frame := range frames {
		require.NoError(t, WriteFrame(&data, frame))
	}
	return io.NopCloser(bytes.NewReader(data.Bytes()))
}

func testClient(child *fakeChild) *Client {
	return &Client{Config: Config{Database: `C:\SIHD\BDSIHD2.GDB`,
		ClientDLL: `C:\Windows\SysWOW64\gds32.dll`, User: "UKNOWN"},
		loadPassword: func() (string, error) { return "secret", nil },
		launch:       func(context.Context, string) (childProcess, error) { return child, nil }}
}

func TestClienteLocalExtraiLinhasTipadasENulos(t *testing.T) {
	child := &fakeChild{output: frameStream(t,
		Frame{Version: ProtocolVersion, Type: FrameReady},
		Frame{Version: ProtocolVersion, Type: FrameRow, Cells: []Cell{
			{Type: CellText, Text: "3526100012345"}, {Type: CellText, Text: "3541300001"},
			{Type: CellInteger, Integer: 12}, {Type: CellInteger, Integer: 2},
			{Type: CellText, Null: true}, {Type: CellText, Text: "202601"},
			{Type: CellText, Text: "0303010037"}, {Type: CellInteger, Integer: 3},
			{Type: CellDecimal, Decimal: "1234.56"}, {Type: CellText, Null: true},
		}}, Frame{Version: ProtocolVersion, Type: FrameDone})}
	rows, err := extractor.ExtractSihdRaw(
		context.Background(), testClient(child), "202601", "SIHD_PROC_AIH")
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, int64(12), rows[0]["PA_SEQ_PRINC"])
	require.Equal(t, "1234.56", rows[0]["PA_VALOR"])
	require.Nil(t, rows[0]["PA_CNES"])
	require.True(t, child.waited)
	require.False(t, child.killed)
	require.NotContains(t, child.input.String(), "SELECT")
}

func TestClienteLocalRejeitaConsultaNaoPermitida(t *testing.T) {
	child := &fakeChild{}
	_, err := testClient(child).QueryContext(context.Background(), "SELECT * FROM TB_AIH", "202601")
	require.ErrorContains(t, err, "sihd_query=not_allowed")
	require.Empty(t, child.input.String())
}

func TestClienteLocalFalhaSemSessaoAtiva(t *testing.T) {
	client := testClient(nil)
	client.launch = func(context.Context, string) (childProcess, error) {
		return nil, errors.New("sihd_session=inactive")
	}
	query, _ := extractor.SihdRawQuery("SIHD_INTERNACAO")
	_, err := client.QueryContext(context.Background(), query, "202601")
	require.ErrorContains(t, err, "sihd_session=inactive")
}

func TestClienteLocalPropagaFalhaDeAttachELimpaProcesso(t *testing.T) {
	child := &fakeChild{output: frameStream(t,
		Frame{Version: ProtocolVersion, Type: FrameError, Code: "sihd_attach code=335544745"})}
	query, _ := extractor.SihdRawQuery("SIHD_INTERNACAO")
	_, err := testClient(child).QueryContext(context.Background(), query, "202601")
	require.ErrorContains(t, err, "sihd_attach code=335544745")
	require.True(t, child.killed)
	require.True(t, child.waited)
}

func TestClienteLocalCancelaEEncerraProcesso(t *testing.T) {
	child := &fakeChild{output: frameStream(t, Frame{Version: ProtocolVersion, Type: FrameReady})}
	ctx, cancel := context.WithCancel(context.Background())
	query, _ := extractor.SihdRawQuery("SIHD_INTERNACAO")
	rows, err := testClient(child).QueryContext(ctx, query, "202601")
	require.NoError(t, err)
	cancel()
	require.False(t, rows.Next())
	require.ErrorIs(t, rows.Err(), context.Canceled)
	require.True(t, child.killed)
	require.True(t, child.waited)
}
