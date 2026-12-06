//go:build windows && 386

package main

import (
	"context"
	"os"

	"github.com/cnesdata/dumpagent/internal/sihdlocal"
)

func main() {
	request, err := sihdlocal.ReadRequest(os.Stdin)
	if err == nil {
		err = sihdlocal.QueryNative(context.Background(), request, func(frame sihdlocal.Frame) error {
			return sihdlocal.WriteFrame(os.Stdout, frame)
		})
	}
	if err == nil {
		return
	}
	_ = sihdlocal.WriteFrame(os.Stdout, sihdlocal.Frame{
		Version: sihdlocal.ProtocolVersion, Type: sihdlocal.FrameError, Code: err.Error(),
	})
	os.Exit(1)
}
