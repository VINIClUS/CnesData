//go:build windows && 386

package sihdlocal

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"unsafe"

	"github.com/cnesdata/dumpagent/internal/extractor"
	"golang.org/x/text/encoding/charmap"
)

func nativeCell(variable xsqlvar, indicator int16, kind extractor.SihdKind) (Cell, error) {
	cell := Cell{Type: cellType(kind), Null: indicator < 0}
	if cell.Null {
		return cell, nil
	}
	if variable.SQLData == nil || variable.SQLLen < 0 {
		return Cell{}, fmt.Errorf("sihd_column=invalid_buffer")
	}
	typeCode := variable.SQLType &^ 1
	switch kind {
	case extractor.SihdText:
		text, err := nativeText(variable, typeCode)
		cell.Text = text
		return cell, err
	case extractor.SihdInteger:
		value, err := nativeInteger(variable, typeCode)
		cell.Integer = value
		return cell, err
	case extractor.SihdDecimal:
		value, err := nativeDecimal(variable, typeCode)
		cell.Decimal = value
		return cell, err
	}
	return Cell{}, fmt.Errorf("sihd_column=unknown_kind")
}

func nativeText(variable xsqlvar, typeCode int16) (string, error) {
	length := int(variable.SQLLen)
	if typeCode == 448 {
		data := unsafe.Slice(variable.SQLData, length+2)
		length = int(binary.LittleEndian.Uint16(data))
		if length > len(data)-2 {
			return "", fmt.Errorf("sihd_column=varying_length")
		}
		return charmap.Windows1252.NewDecoder().String(string(data[2 : 2+length]))
	}
	if typeCode != 452 {
		return "", fmt.Errorf("sihd_column=text_type=%d", typeCode)
	}
	return charmap.Windows1252.NewDecoder().String(
		string(unsafe.Slice(variable.SQLData, length)))
}

func nativeInteger(variable xsqlvar, typeCode int16) (int64, error) {
	data := unsafe.Slice(variable.SQLData, 8)
	switch typeCode {
	case 500:
		return int64(int16(binary.LittleEndian.Uint16(data))), nil
	case 496:
		return int64(int32(binary.LittleEndian.Uint32(data))), nil
	case 580:
		return int64(binary.LittleEndian.Uint64(data)), nil
	default:
		return 0, fmt.Errorf("sihd_column=integer_type=%d", typeCode)
	}
}

func nativeDecimal(variable xsqlvar, typeCode int16) (string, error) {
	data := unsafe.Slice(variable.SQLData, 8)
	switch typeCode {
	case 480:
		value := math.Float64frombits(binary.LittleEndian.Uint64(data))
		return strconv.FormatFloat(value, 'f', -1, 64), nil
	case 482:
		value := math.Float32frombits(binary.LittleEndian.Uint32(data))
		return strconv.FormatFloat(float64(value), 'f', -1, 32), nil
	default:
		return "", fmt.Errorf("sihd_column=decimal_type=%d", typeCode)
	}
}
