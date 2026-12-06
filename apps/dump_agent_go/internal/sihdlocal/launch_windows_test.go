//go:build windows

package sihdlocal

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSessaoDeConsoleAusenteFalhaExplicita(t *testing.T) {
	_, err := selectLaunchSession(0, 0xffffffff)
	require.ErrorContains(t, err, "sihd_session=inactive")
	_, err = selectLaunchSession(0, 0)
	require.ErrorContains(t, err, "sihd_session=inactive")
}

func TestSessaoInterativaUsaProcessoAtualEServicoUsaWTS(t *testing.T) {
	useToken, err := selectLaunchSession(1, 1)
	require.NoError(t, err)
	require.False(t, useToken)
	useToken, err = selectLaunchSession(0, 1)
	require.NoError(t, err)
	require.True(t, useToken)
}
