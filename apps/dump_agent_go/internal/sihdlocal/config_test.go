package sihdlocal_test

import (
	"testing"

	"github.com/cnesdata/dumpagent/internal/sihdlocal"
	"github.com/stretchr/testify/require"
)

func TestConfiguracaoExigeDLLAbsolutaEReusaVariaveisSIHD(t *testing.T) {
	values := map[string]string{
		"SIHD_DB_PATH":    `C:\Datasus\SIHD2\BDSIHD2.GDB`,
		"SIHD_DB_USER":    "UKNOWN",
		"SIHD_CLIENT_DLL": "gds32.dll",
	}
	env := func(key string) string { return values[key] }
	_, err := sihdlocal.ConfigFromEnv(env, "secrets", "")
	require.ErrorContains(t, err, "sihd_client_dll")

	values["SIHD_CLIENT_DLL"] = `C:\Windows\SysWOW64\gds32.dll`
	config, err := sihdlocal.ConfigFromEnv(env, "secrets", "")
	require.NoError(t, err)
	require.Equal(t, values["SIHD_DB_PATH"], config.Database)
	require.Equal(t, "UKNOWN", config.User)
	require.Equal(t, values["SIHD_CLIENT_DLL"], config.ClientDLL)
}
