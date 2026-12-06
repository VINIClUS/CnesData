//go:build windows && 386

package sihdlocal

import (
	"encoding/binary"
	"testing"
	"unsafe"

	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/stretchr/testify/require"
)

func TestSQLDACompativelComABI32Bits(t *testing.T) {
	require.Equal(t, uintptr(152), unsafe.Sizeof(xsqlvar{}))
	require.Equal(t, uintptr(20), unsafe.Offsetof(xsqlda{}.Vars))
	require.Equal(t, uintptr(2604), unsafe.Sizeof(xsqlda{}))
}

func TestDPBUsaApenasUsuarioESenhaSemRole(t *testing.T) {
	dpb, err := makeDPB("UKNOWN", "12345678")
	require.NoError(t, err)
	require.Equal(t, []byte{1, 28, 6, 'U', 'K', 'N', 'O', 'W', 'N',
		29, 8, '1', '2', '3', '4', '5', '6', '7', '8'}, dpb)
}

func TestTPBFixaTransacaoSomenteLeitura(t *testing.T) {
	require.Equal(t, []byte{3, 8, 2, 7}, readOnlyTPB)
}

func TestNativeConverteTiposENullSemExporBuffer(t *testing.T) {
	data := make([]byte, 8)
	binary.LittleEndian.PutUint32(data, 12)
	variable := xsqlvar{SQLType: 496, SQLLen: 4, SQLData: &data[0]}
	cell, err := nativeCell(variable, 0, extractor.SihdInteger)
	require.NoError(t, err)
	require.Equal(t, Cell{Type: CellInteger, Integer: 12}, cell)

	cell, err = nativeCell(variable, -1, extractor.SihdInteger)
	require.NoError(t, err)
	require.Equal(t, Cell{Type: CellInteger, Null: true}, cell)
}

func TestNativeRejeitaCaminhoTCP(t *testing.T) {
	request := Request{Version: ProtocolVersion, Subtype: "SIHD_INTERNACAO",
		Competencia: "202601", Database: "localhost:C:\\Datasus\\SIHD2\\BDSIHD2.GDB",
		ClientDLL: `C:\Windows\SysWOW64\gds32.dll`, User: "UKNOWN", Password: "secret"}
	require.ErrorContains(t, validateNativeRequest(request), "sihd_database_path")
}
