package worker

import (
	"fmt"

	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/writer"
)

func serializeBPA(subtype string, r *extractor.BPAResult) ([]byte, error) {
	switch subtype {
	case "BPA_C":
		return writer.WriteBPACParquetGzip(r.BPA_C)
	case "BPA_I":
		return writer.WriteBPAIParquetGzip(r.BPA_I)
	}
	return nil, fmt.Errorf("unknown_bpa_subtype=%s", subtype)
}

func serializeSIA(subtype string, r *extractor.SIAResult) ([]byte, error) {
	switch subtype {
	case "SIA_APA":
		return writer.WriteSIAAPAParquetGzip(r.APA)
	case "SIA_BPI":
		return writer.WriteSIABPIParquetGzip(r.BPI)
	case "SIA_BPIHST":
		return writer.WriteSIABPIParquetGzip(r.BPIHST)
	case "DIM_SIGTAP":
		return writer.WriteSIGTAPParquetGzip(r.SIGTAP)
	case "DIM_MUNICIPIO":
		return writer.WriteCADMUNParquetGzip(r.CADMUN)
	}
	return nil, fmt.Errorf("unknown_sia_subtype=%s", subtype)
}
