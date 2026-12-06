package sihdlocal

import "fmt"

func ConfigFromEnv(
	env func(string) string, secretDir, helperPath string,
) (Config, error) {
	config := Config{Database: env("SIHD_DB_PATH"), User: env("SIHD_DB_USER"),
		ClientDLL: env("SIHD_CLIENT_DLL"), SecretDir: secretDir, HelperPath: helperPath}
	if !localDrivePath(config.Database) {
		return Config{}, fmt.Errorf("sihd_database_path=invalid")
	}
	if !localDrivePath(config.ClientDLL) {
		return Config{}, fmt.Errorf("sihd_client_dll=invalid")
	}
	if config.User == "" {
		return Config{}, fmt.Errorf("sihd_user=missing")
	}
	if config.HelperPath != "" && !localDrivePath(config.HelperPath) {
		return Config{}, fmt.Errorf("sihd_helper_path=invalid")
	}
	return config, nil
}

func localDrivePath(path string) bool {
	if len(path) < 4 || path[1] != ':' || path[2] != '\\' {
		return false
	}
	return (path[0] >= 'A' && path[0] <= 'Z') ||
		(path[0] >= 'a' && path[0] <= 'z')
}
