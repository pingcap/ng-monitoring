package jeprof

import (
	"context"
	_ "embed"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/ng-monitoring/component/conprof/internal/svg"

	"github.com/prometheus/common/config"
)

//go:embed jeprof.in
var jeprof string

func FetchRaw(ctx context.Context, address string, cfg config.HTTPClientConfig) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	u, err := url.Parse(address)
	t := cfg.TLSConfig
	if err != nil || u.Scheme != "https" || u.Host == "" || t.CAFile == "" || t.CertFile == "" || t.KeyFile == "" {
		return nil, fmt.Errorf("TiKV heap profiling requires an HTTPS endpoint and cluster credentials")
	}
	dir, err := os.MkdirTemp("", "ngm-jeprof-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	timeout := 60
	if deadline, ok := ctx.Deadline(); ok {
		timeout = max(1, int(time.Until(deadline).Seconds()))
	}
	cmd := exec.CommandContext(ctx, "perl", "/dev/stdin", "--raw", address) //nolint:gosec
	configureCancellation(cmd)
	cmd.Stdin = strings.NewReader(jeprof)
	cmd.Env = append(prepareJeprofEnv(), "JEPROF_TMPDIR="+dir, "TMPDIR="+dir,
		"NGM_CA="+t.CAFile, "NGM_CERT="+t.CertFile, "NGM_KEY="+t.KeyFile, "NGM_TIMEOUT="+strconv.Itoa(timeout))
	data, err := cmd.Output()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, fmt.Errorf("failed to fetch TiKV heap profile: %w", err)
	}
	if len(data) == 0 {
		return nil, fmt.Errorf("empty TiKV heap profile")
	}
	return data, nil
}

func ConvertToSVG(data []byte) ([]byte, error) {
	return ConvertToSVGContext(context.Background(), data)
}

// ConvertToSVGContext allows cancellation during DOT generation and while
// waiting for Graphviz.
func ConvertToSVGContext(ctx context.Context, data []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dot, err := convertToDot(ctx, data)
	if err != nil {
		return nil, err
	}
	return svg.Render(ctx, dot)
}

func convertToDot(ctx context.Context, data []byte) ([]byte, error) {
	return convert(ctx, "--dot", data)
}

func ConvertToText(ctx context.Context, data []byte) ([]byte, error) {
	return convert(ctx, "--collapsed", data)
}

func convert(ctx context.Context, format string, data []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "ngm-jeprof-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	name := filepath.Join(dir, "profile")
	if err := os.WriteFile(name, data, 0600); err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, "perl", "/dev/stdin", format, name) //nolint:gosec
	configureCancellation(cmd)
	cmd.Stdin = strings.NewReader(jeprof)
	cmd.Env = append(prepareJeprofEnv(), "JEPROF_TMPDIR="+dir, "TMPDIR="+dir)
	content, err := cmd.Output()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return content, err
}

func prepareJeprofEnv() []string {
	env := os.Environ()
	for _, key := range []string{"LANG", "LC_ALL", "LC_CTYPE"} {
		value, ok := getEnvValue(env, key)
		if !ok || value == "" || strings.EqualFold(value, "C.UTF-8") {
			env = setEnvValue(env, key, "C")
		}
	}
	return env
}

func getEnvValue(env []string, key string) (string, bool) {
	prefix := key + "="
	for _, item := range env {
		if strings.HasPrefix(item, prefix) {
			return strings.TrimPrefix(item, prefix), true
		}
	}
	return "", false
}

func setEnvValue(env []string, key, value string) []string {
	prefix := key + "="
	for i, item := range env {
		if strings.HasPrefix(item, prefix) {
			env[i] = prefix + value
			return env
		}
	}
	return append(env, prefix+value)
}
