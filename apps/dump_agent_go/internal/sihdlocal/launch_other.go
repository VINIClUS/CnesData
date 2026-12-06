//go:build !windows

package sihdlocal

import (
	"context"
	"fmt"
)

func launchHelper(context.Context, string) (childProcess, error) {
	return nil, fmt.Errorf("sihd_platform=windows_required")
}
