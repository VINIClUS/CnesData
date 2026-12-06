package main

import (
	"context"
	"log/slog"

	"github.com/cnesdata/dumpagent/internal/auth"
	"github.com/cnesdata/dumpagent/internal/platform"
	"github.com/cnesdata/dumpagent/internal/transport"
)

type runBootConfig struct {
	appData   string
	machineID string
	mtls      *transport.Client
	flags     RunFlags
}

func initializeRun(ctx context.Context, flags RunFlags) (runBootConfig, bool) {
	slog.Info("boot", "version", Version, "mode", "run")
	appData, err := platform.AppDataDir()
	if err != nil {
		slog.Error("app_data_dir", "err", err.Error())
		return runBootConfig{}, false
	}
	machineID, err := platform.ResolveMachineID(appData)
	if err != nil {
		slog.Error("machine_id", "err", err.Error())
		return runBootConfig{}, false
	}
	slog.Info("machine_id_resolved", "machine_id", machineID)
	authDir, err := auth.AuthDir()
	if err != nil {
		slog.Error("auth_dir_init", "err", err.Error())
		return runBootConfig{}, false
	}
	mtls, err := initMTLSClient(authDir)
	if err != nil {
		slog.Error("mtls_init_fatal", "err", err.Error(),
			"hint", "run 'dumpagent register' or set AGENT_ALLOW_INSECURE=true")
		return runBootConfig{}, false
	}
	startRotatorIfPossible(ctx, mtls, authDir, machineID)
	slog.Info("run_flags", "bpa_gdb", flags.BPAGDBPath, "sia_dir", flags.SIADir,
		"fbclient_path", flags.FBClientPath)
	return runBootConfig{
		appData: appData, machineID: machineID, mtls: mtls, flags: flags,
	}, true
}
