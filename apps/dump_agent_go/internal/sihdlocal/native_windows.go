//go:build windows && 386

package sihdlocal

import (
	"context"
	"fmt"
	"runtime"
	"syscall"
	"unsafe"

	"github.com/cnesdata/dumpagent/internal/extractor"
)

type nativeDB struct {
	dll        *syscall.DLL
	status     [20]uintptr
	handle     uintptr
	trans      uintptr
	statement  uintptr
	input      xsqlda
	output     xsqlda
	inputData  []byte
	outputData [maxSihdColumns][]byte
	inputInd   int16
	outputInd  [maxSihdColumns]int16
}

func validateNativeRequest(request Request) error {
	if err := request.Validate(); err != nil {
		return err
	}
	if !localDrivePath(request.Database) {
		return fmt.Errorf("sihd_database_path=invalid")
	}
	if !localDrivePath(request.ClientDLL) {
		return fmt.Errorf("sihd_client_dll=invalid")
	}
	if request.User == "" || request.Password == "" {
		return fmt.Errorf("sihd_credential=missing")
	}
	return nil
}

func openNative(request Request) (*nativeDB, error) {
	if err := validateNativeRequest(request); err != nil {
		return nil, err
	}
	dll, err := syscall.LoadDLL(request.ClientDLL)
	if err != nil {
		return nil, fmt.Errorf("sihd_dll_load: %w", err)
	}
	db := &nativeDB{dll: dll}
	if err := db.attach(request); err != nil {
		_ = db.close()
		return nil, err
	}
	if err := db.begin(); err != nil {
		_ = db.close()
		return nil, err
	}
	return db, nil
}

func (db *nativeDB) call(name string, args ...uintptr) (uintptr, error) {
	proc, err := db.dll.FindProc(name)
	if err != nil {
		return 0, fmt.Errorf("sihd_api_missing name=%s", name)
	}
	result, _, _ := proc.Call(args...)
	return result, nil
}

func (db *nativeDB) checked(stage, name string, args ...uintptr) error {
	result, err := db.call(name, args...)
	if err != nil {
		return err
	}
	if result != 0 {
		return fmt.Errorf("sihd_%s code=%d", stage, db.status[1])
	}
	return nil
}

func (db *nativeDB) attach(request Request) error {
	dpb, err := makeDPB(request.User, request.Password)
	if err != nil {
		return err
	}
	defer func() {
		for i := range dpb {
			dpb[i] = 0
		}
	}()
	path := []byte(request.Database)
	err = db.checked("attach", "isc_attach_database",
		uintptr(unsafe.Pointer(&db.status[0])), uintptr(int16(len(path))),
		uintptr(unsafe.Pointer(&path[0])), uintptr(unsafe.Pointer(&db.handle)),
		uintptr(int16(len(dpb))), uintptr(unsafe.Pointer(&dpb[0])))
	runtime.KeepAlive(path)
	runtime.KeepAlive(dpb)
	return err
}

type transactionElement struct {
	handle *uintptr
	length int32
	data   *byte
}

func (db *nativeDB) begin() error {
	element := transactionElement{
		handle: &db.handle, length: int32(len(readOnlyTPB)), data: &readOnlyTPB[0],
	}
	return db.checked("transaction", "isc_start_multiple",
		uintptr(unsafe.Pointer(&db.status[0])), uintptr(unsafe.Pointer(&db.trans)),
		1, uintptr(unsafe.Pointer(&element)))
}

func (db *nativeDB) close() error {
	if db.statement != 0 {
		_, _ = db.call("isc_dsql_free_statement", uintptr(unsafe.Pointer(&db.status[0])),
			uintptr(unsafe.Pointer(&db.statement)), 2)
	}
	if db.trans != 0 {
		_, _ = db.call("isc_rollback_transaction", uintptr(unsafe.Pointer(&db.status[0])),
			uintptr(unsafe.Pointer(&db.trans)))
	}
	if db.handle != 0 {
		_, _ = db.call("isc_detach_database", uintptr(unsafe.Pointer(&db.status[0])),
			uintptr(unsafe.Pointer(&db.handle)))
	}
	return db.dll.Release()
}

func QueryNative(ctx context.Context, request Request, emit func(Frame) error) error {
	db, err := openNative(request)
	if err != nil {
		return err
	}
	defer db.close()
	columns := extractor.SihdRawColumns(request.Subtype)
	if err := db.prepare(request, len(columns)); err != nil {
		return err
	}
	if err := emit(Frame{Version: ProtocolVersion, Type: FrameReady}); err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		cells, done, err := db.fetch(columns)
		if err != nil {
			return err
		}
		if done {
			return emit(Frame{Version: ProtocolVersion, Type: FrameDone})
		}
		if err := emit(Frame{Version: ProtocolVersion, Type: FrameRow, Cells: cells}); err != nil {
			return err
		}
	}
}
