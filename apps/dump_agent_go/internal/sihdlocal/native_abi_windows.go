//go:build windows && 386

package sihdlocal

import (
	"fmt"
	"unsafe"
)

const maxSihdColumns = 17

var readOnlyTPB = []byte{3, 8, 2, 7}

type xsqlvar struct {
	SQLType      int16
	SQLScale     int16
	SQLSubtype   int16
	SQLLen       int16
	SQLData      *byte
	SQLInd       *int16
	SQLNameLen   int16
	SQLName      [32]byte
	RelNameLen   int16
	RelName      [32]byte
	OwnNameLen   int16
	OwnName      [32]byte
	AliasNameLen int16
	AliasName    [32]byte
}

type xsqlda struct {
	Version int16
	ID      [8]byte
	Bytes   int32
	SQLN    int16
	SQLD    int16
	Vars    [maxSihdColumns]xsqlvar
}

func newSQLDA(columns int16) xsqlda {
	return xsqlda{Version: 1, Bytes: int32(unsafe.Sizeof(xsqlda{})), SQLN: columns}
}

func makeDPB(user, password string) ([]byte, error) {
	if len(user) == 0 || len(user) > 255 || len(password) == 0 || len(password) > 255 {
		return nil, fmt.Errorf("sihd_dpb=invalid_length")
	}
	dpb := make([]byte, 1, len(user)+len(password)+5)
	dpb[0] = 1
	dpb = append(dpb, 28, byte(len(user)))
	dpb = append(dpb, user...)
	dpb = append(dpb, 29, byte(len(password)))
	return append(dpb, password...), nil
}
