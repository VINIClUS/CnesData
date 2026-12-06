package sihdlocal

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"

	"github.com/cnesdata/dumpagent/internal/extractor"
)

const ProtocolVersion = 1

const (
	FrameReady  = "ready"
	FrameRow    = "row"
	FrameDone   = "done"
	FrameError  = "error"
	CellText    = "text"
	CellInteger = "integer"
	CellDecimal = "decimal"
)

func cellType(kind extractor.SihdKind) string {
	switch kind {
	case extractor.SihdInteger:
		return CellInteger
	case extractor.SihdDecimal:
		return CellDecimal
	default:
		return CellText
	}
}

type Request struct {
	Version     int    `json:"version"`
	Database    string `json:"database"`
	ClientDLL   string `json:"client_dll"`
	User        string `json:"user"`
	Password    string `json:"password"`
	Competencia string `json:"competencia"`
	Subtype     string `json:"subtype"`
}

func (r Request) Validate() error {
	if r.Version != ProtocolVersion {
		return fmt.Errorf("protocol_version=%d", r.Version)
	}
	if r.Subtype != "SIHD_INTERNACAO" && r.Subtype != "SIHD_PROC_AIH" {
		return fmt.Errorf("sihd_subtype=%s", r.Subtype)
	}
	if len(r.Competencia) != 6 {
		return fmt.Errorf("sihd_competencia=invalid")
	}
	for _, digit := range r.Competencia {
		if digit < '0' || digit > '9' {
			return fmt.Errorf("sihd_competencia=invalid")
		}
	}
	return nil
}

type Cell struct {
	Type    string `json:"type"`
	Null    bool   `json:"null,omitempty"`
	Text    string `json:"text,omitempty"`
	Integer int64  `json:"integer,omitempty"`
	Decimal string `json:"decimal,omitempty"`
}

type Frame struct {
	Version int    `json:"version"`
	Type    string `json:"type"`
	Code    string `json:"code,omitempty"`
	Cells   []Cell `json:"cells,omitempty"`
}

func WriteFrame(w io.Writer, frame Frame) error {
	return json.NewEncoder(w).Encode(frame)
}

type Decoder struct{ scanner *bufio.Scanner }

func NewDecoder(r io.Reader) *Decoder {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	return &Decoder{scanner: scanner}
}

func (d *Decoder) Decode() (Frame, error) {
	if !d.scanner.Scan() {
		if err := d.scanner.Err(); err != nil {
			return Frame{}, err
		}
		return Frame{}, io.EOF
	}
	var frame Frame
	if err := json.Unmarshal(d.scanner.Bytes(), &frame); err != nil {
		return Frame{}, fmt.Errorf("protocol_json: %w", err)
	}
	if frame.Version != ProtocolVersion {
		return Frame{}, fmt.Errorf("protocol_version=%d", frame.Version)
	}
	return frame, nil
}

func ReadFrame(r io.Reader) (Frame, error) { return NewDecoder(r).Decode() }

func ReadRequest(r io.Reader) (Request, error) {
	var request Request
	decoder := json.NewDecoder(io.LimitReader(r, 4096))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return Request{}, fmt.Errorf("protocol_request: %w", err)
	}
	if err := request.Validate(); err != nil {
		return Request{}, err
	}
	return request, nil
}
