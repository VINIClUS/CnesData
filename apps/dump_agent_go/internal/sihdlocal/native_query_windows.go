//go:build windows && 386

package sihdlocal

import (
	"encoding/binary"
	"fmt"
	"runtime"
	"unsafe"

	"github.com/cnesdata/dumpagent/internal/extractor"
)

func (db *nativeDB) prepare(request Request, columnCount int) error {
	query, ok := extractor.SihdRawQuery(request.Subtype)
	if !ok {
		return fmt.Errorf("sihd_subtype=unsupported")
	}
	if err := db.checked("allocate", "isc_dsql_allocate_statement",
		uintptr(unsafe.Pointer(&db.status[0])), uintptr(unsafe.Pointer(&db.handle)),
		uintptr(unsafe.Pointer(&db.statement))); err != nil {
		return err
	}
	sql := []byte(query)
	err := db.checked("prepare", "isc_dsql_prepare",
		uintptr(unsafe.Pointer(&db.status[0])), uintptr(unsafe.Pointer(&db.trans)),
		uintptr(unsafe.Pointer(&db.statement)), uintptr(len(sql)),
		uintptr(unsafe.Pointer(&sql[0])), 1, 0)
	runtime.KeepAlive(sql)
	if err != nil {
		return err
	}
	if err := db.describeOutput(columnCount); err != nil {
		return err
	}
	if err := db.bindCompetencia(request.Competencia); err != nil {
		return err
	}
	return db.checked("execute", "isc_dsql_execute",
		uintptr(unsafe.Pointer(&db.status[0])), uintptr(unsafe.Pointer(&db.trans)),
		uintptr(unsafe.Pointer(&db.statement)), 1, uintptr(unsafe.Pointer(&db.input)))
}

func (db *nativeDB) describeOutput(columnCount int) error {
	db.output = newSQLDA(maxSihdColumns)
	if err := db.checked("describe", "isc_dsql_describe",
		uintptr(unsafe.Pointer(&db.status[0])), uintptr(unsafe.Pointer(&db.statement)),
		1, uintptr(unsafe.Pointer(&db.output))); err != nil {
		return err
	}
	if int(db.output.SQLD) != columnCount {
		return fmt.Errorf("sihd_columns expected=%d got=%d", columnCount, db.output.SQLD)
	}
	for i := 0; i < columnCount; i++ {
		length := int(db.output.Vars[i].SQLLen) + 2
		if length < 8 {
			length = 8
		}
		if length > 65536 {
			return fmt.Errorf("sihd_column=oversized index=%d", i)
		}
		db.outputData[i] = make([]byte, length)
		db.output.Vars[i].SQLData = &db.outputData[i][0]
		db.output.Vars[i].SQLInd = &db.outputInd[i]
	}
	return nil
}

func (db *nativeDB) bindCompetencia(competencia string) error {
	db.input = newSQLDA(1)
	if err := db.checked("describe_bind", "isc_dsql_describe_bind",
		uintptr(unsafe.Pointer(&db.status[0])), uintptr(unsafe.Pointer(&db.statement)),
		1, uintptr(unsafe.Pointer(&db.input))); err != nil {
		return err
	}
	if db.input.SQLD != 1 {
		return fmt.Errorf("sihd_bind_count=%d", db.input.SQLD)
	}
	variable := &db.input.Vars[0]
	length := int(variable.SQLLen)
	if length < len(competencia) || length > 255 {
		return fmt.Errorf("sihd_bind_length=%d", length)
	}
	db.inputData = make([]byte, length+2)
	switch variable.SQLType &^ 1 {
	case 452:
		copy(db.inputData, competencia)
		for i := len(competencia); i < length; i++ {
			db.inputData[i] = ' '
		}
	case 448:
		binary.LittleEndian.PutUint16(db.inputData, uint16(len(competencia)))
		copy(db.inputData[2:], competencia)
	default:
		return fmt.Errorf("sihd_bind_type=%d", variable.SQLType&^1)
	}
	variable.SQLData = &db.inputData[0]
	variable.SQLInd = &db.inputInd
	return nil
}

func (db *nativeDB) fetch(columns []extractor.SihdColumn) ([]Cell, bool, error) {
	result, err := db.call("isc_dsql_fetch", uintptr(unsafe.Pointer(&db.status[0])),
		uintptr(unsafe.Pointer(&db.statement)), 1, uintptr(unsafe.Pointer(&db.output)))
	if err != nil {
		return nil, false, err
	}
	if result == 100 {
		return nil, true, nil
	}
	if result != 0 {
		return nil, false, fmt.Errorf("sihd_fetch code=%d", db.status[1])
	}
	cells := make([]Cell, len(columns))
	for i, column := range columns {
		cell, err := nativeCell(db.output.Vars[i], db.outputInd[i], column.Kind)
		if err != nil {
			return nil, false, fmt.Errorf("sihd_cell index=%d: %w", i, err)
		}
		cells[i] = cell
	}
	return cells, false, nil
}
