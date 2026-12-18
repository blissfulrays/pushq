package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/blissfulrays/pushq/internal/config"
)

// healthcheckCmd is the image's Docker HEALTHCHECK. The image is distroless
// (no shell, curl or wget), so the binary checks itself: GET /healthz on the
// running server, exit 0 on 200 and 1 otherwise.
func healthcheckCmd() *cobra.Command {
	var url, listen string
	var timeout time.Duration
	cmd := &cobra.Command{
		Use:   "healthcheck",
		Short: "Exit 0 if the local pushq server answers /healthz (for Docker HEALTHCHECK)",
		Long: "Checks GET /healthz on the pushq server running on this machine or in this container.\n" +
			"The address is, in order: --url, --listen, the address the running server recorded at\n" +
			"startup, PUSHQ_LISTEN, then :8080.",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			target := url
			if target == "" {
				target = "http://" + dialAddr(resolveListen(listen)) + "/healthz"
			}
			if err := checkHealth(cmd.Context(), target, timeout); err != nil {
				fmt.Fprintln(os.Stderr, "unhealthy:", err)
				os.Exit(1)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&url, "url", "", "full URL to check (default: http://<listen address>/healthz)")
	cmd.Flags().StringVar(&listen, "listen", "", "the server's listen address (e.g. :8080)")
	cmd.Flags().DurationVar(&timeout, "timeout", 3*time.Second, "request timeout")
	return cmd
}

func checkHealth(ctx context.Context, url string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned %d", url, resp.StatusCode)
	}
	return nil
}

// listenAddrFile is where `serve` records the address it actually bound, so
// the healthcheck still works when the port was changed with --listen (which
// a Docker HEALTHCHECK can't see).
func listenAddrFile() string {
	return filepath.Join(os.TempDir(), "pushq-listen-addr")
}

// writeListenAddr is best effort: a read-only filesystem only means the
// healthcheck falls back to PUSHQ_LISTEN / :8080.
func writeListenAddr(addr string) {
	_ = os.WriteFile(listenAddrFile(), []byte(addr+"\n"), 0o644)
}

func resolveListen(flag string) string {
	if flag != "" {
		return flag
	}
	if b, err := os.ReadFile(listenAddrFile()); err == nil {
		if a := strings.TrimSpace(string(b)); a != "" {
			return a
		}
	}
	if v := os.Getenv("PUSHQ_LISTEN"); v != "" {
		return v
	}
	return config.Default().Listen
}

// dialAddr turns a listen address into one to connect to: an empty or
// wildcard host (":8080", "0.0.0.0:8080", "[::]:8080") becomes loopback.
func dialAddr(listen string) string {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return listen
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, port)
}
