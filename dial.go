package transport

import (
	"context"
	"fmt"
	"net"

	contracts "github.com/Herrscherd/herrscher-contracts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/Herrscherd/herrscher-transport/proto"
)

func dialConn(ctx context.Context, addr string, creds credentials.TransportCredentials) (*grpc.ClientConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if creds == nil {
		if err := requireLoopback(addr); err != nil {
			return nil, err
		}
		creds = insecure.NewCredentials()
	}
	return grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
}

func requireLoopback(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("transport: invalid gRPC address %q: %w", addr, err)
	}
	if host == "localhost" {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return &PlaintextDialError{Addr: addr}
}

// DialMemory builds a contracts.Memory proxy over the gRPC address of ann. The
// proxy satisfies contracts.Provisioner, contracts.Locator and contracts.Deleter
// exactly when ann declares them in Memory. creds selects transport security (nil
// = plaintext loopback). It returns the context error when ctx is already done.
// When creds is nil, it also returns *PlaintextDialError when the address is not
// loopback, and a wrapped address error when the address has no port.
func DialMemory(ctx context.Context, ann Announcement, creds credentials.TransportCredentials) (contracts.Memory, error) {
	conn, err := dialConn(ctx, ann.GrpcAddr, creds)
	if err != nil {
		return nil, err
	}
	proxy := NewMemoryProxy(pb.NewPluginClient(conn))
	proxy.dialed = conn
	return memoryWithCapabilities(proxy, ann.Memory), nil
}
