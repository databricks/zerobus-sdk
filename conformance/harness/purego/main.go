// Command zerobus-testing-harness-purego is the Layer-1 conformance harness for the
// pure-Go Zerobus SDK (purego/, built from this checkout).
//
// Handshake: binds 127.0.0.1:0, prints exactly "HARNESS_ENDPOINT=127.0.0.1:<port>"
// to stdout, then serves the TestHarness gRPC service. Logs go to stderr only.
// Exits on the Shutdown RPC or on SIGINT/SIGTERM.
package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"github.com/databricks/zerobus-sdk/conformance/harness/purego/internal/pb"
)

func main() {
	// stdout is reserved for the endpoint line, so all logging goes to stderr.
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))

	if err := run(); err != nil {
		slog.Error("harness failed", "err", err)
		os.Exit(1)
	}
}

func run() error {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	// os.Stdout is unbuffered in Go, so this write is the flush.
	if _, err := fmt.Fprintf(os.Stdout, "HARNESS_ENDPOINT=%s\n", lis.Addr()); err != nil {
		return fmt.Errorf("write endpoint: %w", err)
	}
	slog.Info("TestHarness listening", "addr", lis.Addr().String())

	svc := newHarnessService()
	// Match the orchestrator's 16 MiB limit so large IngestRecords requests reach
	// the SDK instead of grpc-go's 4 MiB default being reported as an infra error.
	srv := grpc.NewServer(grpc.MaxRecvMsgSize(16*1024*1024), grpc.MaxSendMsgSize(16*1024*1024))
	pb.RegisterTestHarnessServer(srv, svc)

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)

	served := make(chan error, 1)
	go func() { served <- srv.Serve(lis) }()

	select {
	case <-svc.shutdownCh:
		slog.Info("shutting down: Shutdown RPC")
	case sig := <-sigs:
		slog.Info("shutting down: termination signal", "signal", sig.String())
	case err := <-served:
		return fmt.Errorf("serve: %w", err)
	}

	// GracefulStop waits for in-flight RPCs to finish, but a handler still flushing under
	// context.Background() can hold it for the SDK's flush timeout. Run it in the background and
	// exit immediately on a second signal, so the process never hangs until SIGKILL.
	stopped := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case sig := <-sigs:
		// The graceful stop is blocked on a handler that ignores its context (handlers run under
		// context.Background()), so srv.Stop() would not unblock it, and closeAll would block too
		// (SDK.Close shares a once-guard with the still-flushing Stream.Close). Exit now; process
		// exit closes the listener and the SDK connections.
		slog.Info("second signal; exiting without waiting for handlers", "signal", sig.String())
		return nil
	}
	if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return fmt.Errorf("serve: %w", err)
	}
	svc.closeAll()
	slog.Info("harness exited")
	return nil
}
