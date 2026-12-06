//go:build windows

package sihdlocal

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/windows"
)

type execChild struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
}

func (p *execChild) Stdin() io.WriteCloser { return p.stdin }
func (p *execChild) Stdout() io.ReadCloser { return p.stdout }
func (p *execChild) Wait() error           { return p.cmd.Wait() }
func (p *execChild) Kill() error           { return p.cmd.Process.Kill() }

func selectLaunchSession(current, active uint32) (bool, error) {
	if active == 0 || active == 0xffffffff {
		return false, fmt.Errorf("sihd_session=inactive")
	}
	if current == active {
		return false, nil
	}
	if current == 0 {
		return true, nil
	}
	return false, fmt.Errorf("sihd_session=console_required")
}

func launchHelper(ctx context.Context, path string) (childProcess, error) {
	if path == "" {
		executable, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("sihd_helper_path: %w", err)
		}
		path = filepath.Join(filepath.Dir(executable), "sihd-helper.exe")
	}
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("sihd_helper_path=not_absolute")
	}
	var current uint32
	if err := windows.ProcessIdToSessionId(windows.GetCurrentProcessId(), &current); err != nil {
		return nil, fmt.Errorf("sihd_session_lookup: %w", err)
	}
	active := windows.WTSGetActiveConsoleSessionId()
	useToken, err := selectLaunchSession(current, active)
	if err != nil {
		return nil, err
	}
	return startHelper(ctx, path, active, useToken)
}

func startHelper(
	ctx context.Context, path string, session uint32, useToken bool,
) (childProcess, error) {
	cmd := exec.CommandContext(ctx, path)
	cmd.Dir = filepath.Dir(path)
	cmd.Stderr = io.Discard
	if useToken {
		var token windows.Token
		if err := windows.WTSQueryUserToken(session, &token); err != nil {
			return nil, fmt.Errorf("sihd_session_token: %w", err)
		}
		defer token.Close()
		cmd.SysProcAttr = &syscall.SysProcAttr{Token: syscall.Token(token), HideWindow: true}
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("sihd_pipe_stdin: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("sihd_pipe_stdout: %w", err)
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("sihd_helper_start: %w", err)
	}
	return &execChild{cmd: cmd, stdin: stdin, stdout: stdout}, nil
}
