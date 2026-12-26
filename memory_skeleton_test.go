package transport

import (
	"context"
	"testing"

	contracts "github.com/Herrscherd/herrscher-contracts"

	pb "github.com/Herrscherd/herrscher-transport/proto"
)

type fakeMem struct {
	recorded contracts.Node
	recall   contracts.Subgraph
	closed   int
	unlinked [2]string
}

func (f *fakeMem) Recall(_ context.Context, key string, _ int) (contracts.Subgraph, error) {
	f.recall.Root = contracts.Node{Key: key}
	return f.recall, nil
}
func (f *fakeMem) Record(_ context.Context, n contracts.Node) error { f.recorded = n; return nil }
func (f *fakeMem) Search(_ context.Context, _ contracts.Query) ([]contracts.Node, error) {
	return []contracts.Node{{Key: "hit"}}, nil
}
func (f *fakeMem) Links(_ context.Context, _, _, _ string) error { return nil }
func (f *fakeMem) Unlink(_ context.Context, from, to string) error {
	f.unlinked = [2]string{from, to}
	return nil
}
func (f *fakeMem) Close() error { f.closed++; return nil }

func TestMemorySkeletonRecord(t *testing.T) {
	fake := &fakeMem{}
	srv := &memoryServer{real: fake}
	args := mustMarshal(t, []any{contracts.Node{Key: "sessions/x", Title: "X"}})
	res, err := srv.Call(context.Background(),
		&pb.MethodEnvelope{Port: "memory", Method: "Record", JsonPayload: args})
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if res.Error != "" {
		t.Fatalf("unexpected error: %s", res.Error)
	}
	if fake.recorded.Key != "sessions/x" {
		t.Fatalf("Record not dispatched, got %+v", fake.recorded)
	}
}

func TestMemorySkeletonUnlink(t *testing.T) {
	fake := &fakeMem{}
	srv := &memoryServer{real: fake}
	args := mustMarshal(t, []any{"facts/x", "facts/umbrella"})
	res, err := srv.Call(context.Background(),
		&pb.MethodEnvelope{Port: "memory", Method: "Unlink", JsonPayload: args})
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if res.Error != "" {
		t.Fatalf("unexpected error: %s", res.Error)
	}
	if fake.unlinked != [2]string{"facts/x", "facts/umbrella"} {
		t.Fatalf("Unlink not dispatched, got %+v", fake.unlinked)
	}
}

func TestMemorySkeletonRejectsShortArgTuple(t *testing.T) {
	fake := &fakeMem{}
	srv := &memoryServer{real: fake}
	args := mustMarshal(t, []any{"facts/x"})
	res, err := srv.Call(context.Background(),
		&pb.MethodEnvelope{Port: PortMemory, Method: "Recall", JsonPayload: args})
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if res.Error == "" {
		t.Fatal("want a short Recall tuple rejected, got a silent depth-0 recall")
	}
}

func TestMemorySkeletonRejectsAnotherPort(t *testing.T) {
	fake := &fakeMem{}
	srv := &memoryServer{real: fake}
	args := mustMarshal(t, []any{contracts.Node{Key: "sessions/x"}})
	res, err := srv.Call(context.Background(),
		&pb.MethodEnvelope{Port: "nope", Method: "Record", JsonPayload: args})
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if want := `transport: unknown port "nope"`; res.Error != want {
		t.Fatalf("call to another port: got %q, want %q", res.Error, want)
	}
	if fake.recorded.Key != "" {
		t.Fatalf("a call to another port reached the memory: %+v", fake.recorded)
	}
}
