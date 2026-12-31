package zerobus_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/databricks/zerobus-sdk/purego/internal/proxy"
	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

func TestNewDefaultHTTPClientUsesProxyAwareTransport(t *testing.T) {
	clearProxyEnvironment(t)
	sdk, err := zerobus.New("https://workspace.example.com", "https://workspace.example.com")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sdk.Close()

	got := zerobus.HTTPTransport(sdk)
	if want := proxy.DefaultHTTPClient(0).Transport; got != want {
		t.Fatalf("HTTP transport = %T, want the shared proxy-aware transport", got)
	}
	httpTransport, ok := got.(*http.Transport)
	if !ok {
		t.Fatalf("HTTP transport = %T, want *http.Transport", got)
	}
	if reflect.ValueOf(httpTransport.Proxy).Pointer() != reflect.ValueOf(proxy.HTTPProxy).Pointer() {
		t.Error("HTTP transport does not select its proxy with proxy.HTTPProxy")
	}
}

func TestNewStreamThroughProxyResolvesAtProxy(t *testing.T) {
	clearProxyEnvironment(t)
	certServer := httptest.NewTLSServer(http.NotFoundHandler())
	cert := certServer.TLS.Certificates[0]
	roots := x509.NewCertPool()
	roots.AddCert(certServer.Certificate())
	certServer.Close()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewServerTLSFromCert(&cert)))
	zerobuspb.RegisterZerobusServer(server, &echoServer{streamID: "proxy-test"})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	proxyListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = proxyListener.Close() })
	t.Setenv("grpc_proxy", "http://"+proxyListener.Addr().String())
	seen := make(chan string, 1)
	go func() {
		client, err := proxyListener.Accept()
		if err != nil {
			return
		}
		defer client.Close()
		reader := bufio.NewReader(client)
		req, err := http.ReadRequest(reader)
		if err != nil {
			return
		}
		seen <- req.Method + " " + req.Host
		upstream, err := net.Dial("tcp", listener.Addr().String())
		if err != nil {
			return
		}
		defer upstream.Close()
		if _, err := fmt.Fprint(client, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
			return
		}
		go func() { _, _ = io.Copy(upstream, reader); _ = upstream.Close() }()
		_, _ = io.Copy(client, upstream)
	}()

	audiences := make(chan string, 1)
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		audiences <- r.FormValue("resource")
		_, _ = io.WriteString(w, `{"access_token":"test-token","expires_in":3600}`)
	}))
	defer tokenServer.Close()

	// This host does not resolve locally. Only the proxy knows its destination.
	endpoint := "dns:///workspace.example.invalid:443"
	sdk, err := zerobus.New(endpoint, tokenServer.URL, zerobus.WithTLSConfig(&tls.Config{
		RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12,
	}), zerobus.WithHTTPClient(tokenServer.Client()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sdk.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := sdk.CreateStream(ctx, "main.schema.table", "id", "secret",
		zerobus.WithJSON(), zerobus.WithWaitForReady())
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	select {
	case got := <-audiences:
		if want := "api://databricks/workspaces/workspace/zerobusDirectWriteApi"; got != want {
			t.Errorf("token audience = %q, want %q", got, want)
		}
	case <-ctx.Done():
		t.Fatal("token server received no request")
	}
	t.Cleanup(func() { _ = stream.Close() })
	for i := 0; i < 2; i++ {
		if _, err := stream.IngestRecordOffset([]byte(`{"id":1}`)); err != nil {
			t.Fatalf("IngestRecordOffset: %v", err)
		}
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	select {
	case got := <-seen:
		if want := "CONNECT workspace.example.invalid:443"; got != want {
			t.Errorf("proxy request = %q, want %q", got, want)
		}
	case <-ctx.Done():
		t.Fatal("proxy received no request")
	}
}
