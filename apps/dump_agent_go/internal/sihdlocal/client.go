package sihdlocal

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/secrets"
)

type childProcess interface {
	Stdin() io.WriteCloser
	Stdout() io.ReadCloser
	Wait() error
	Kill() error
}

type Config struct {
	Database   string
	ClientDLL  string
	User       string
	SecretDir  string
	HelperPath string
}

type Client struct {
	Config
	loadPassword func() (string, error)
	launch       func(context.Context, string) (childProcess, error)
}

func NewClient(config Config) *Client {
	store := secrets.NewStore(config.SecretDir)
	return &Client{Config: config,
		loadPassword: func() (string, error) { return store.Load("sihd") },
		launch:       launchHelper}
}

func subtypeForQuery(query string) (string, bool) {
	for _, subtype := range []string{"SIHD_INTERNACAO", "SIHD_PROC_AIH"} {
		fixed, _ := extractor.SihdRawQuery(subtype)
		if query == fixed {
			return subtype, true
		}
	}
	return "", false
}

func (c *Client) QueryContext(
	ctx context.Context, query string, args ...any,
) (extractor.SihdRows, error) {
	subtype, allowed := subtypeForQuery(query)
	if !allowed || len(args) != 1 {
		return nil, fmt.Errorf("sihd_query=not_allowed")
	}
	competencia, ok := args[0].(string)
	if !ok {
		return nil, fmt.Errorf("sihd_competencia=invalid")
	}
	password, err := c.loadPassword()
	if err != nil {
		return nil, fmt.Errorf("sihd_secret: %w", err)
	}
	request := Request{Version: ProtocolVersion, Database: c.Database,
		ClientDLL: c.ClientDLL, User: c.User, Password: password,
		Competencia: strings.ReplaceAll(competencia, "-", ""), Subtype: subtype}
	if err := request.Validate(); err != nil {
		return nil, err
	}
	return c.startQuery(ctx, request)
}

func (c *Client) startQuery(ctx context.Context, request Request) (extractor.SihdRows, error) {
	child, err := c.launch(ctx, c.HelperPath)
	if err != nil {
		return nil, err
	}
	rows := &Rows{ctx: ctx, child: child, decoder: NewDecoder(child.Stdout()),
		columns: extractor.SihdRawColumns(request.Subtype)}
	if err := json.NewEncoder(child.Stdin()).Encode(request); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("sihd_request: %w", err)
	}
	if err := child.Stdin().Close(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("sihd_request_close: %w", err)
	}
	frame, err := rows.decoder.Decode()
	if err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("sihd_handshake: %w", err)
	}
	if frame.Type != FrameReady {
		_ = rows.Close()
		return nil, fmt.Errorf("sihd_handshake code=%s", frame.Code)
	}
	return rows, nil
}
