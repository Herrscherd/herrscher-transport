package transport

import (
	"context"
	"errors"
	"testing"

	contracts "github.com/Herrscherd/herrscher-contracts"
)

func TestDialConnRefusesPlaintextNonLoopback(t *testing.T) {
	_, err := dialConn(context.Background(), "10.0.0.5:9000", nil)
	if err == nil {
		t.Fatal("want refusal of plaintext dial to non-loopback address")
	}
	if _, ok := errors.AsType[*PlaintextDialError](err); !ok {
		t.Fatalf("unexpected error: %v", err)
	}
	assertTextNotice(t, err, contracts.CodeAddressPlaintextRefused, map[string]string{"Address": "10.0.0.5:9000"})
}

func TestDialConnAllowsPlaintextLoopback(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:9000", "localhost:9000", "[::1]:9000"} {
		conn, err := dialConn(context.Background(), addr, nil)
		if err != nil {
			t.Fatalf("loopback %q rejected: %v", addr, err)
		}
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
