package transport

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"testing"

	contracts "github.com/Herrscherd/herrscher-contracts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	pb "github.com/Herrscherd/herrscher-transport/proto"
)

type budgetMem struct{ fakeMem }

func (b *budgetMem) Record(_ context.Context, n contracts.Node) error {
	return &contracts.BudgetError{Key: n.Key, Runes: 900, Limit: 400}
}

func TestTypedErrorSurvivesTheWire(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	s := grpc.NewServer()
	registerMemory(t, newRouter(t, s), &budgetMem{})
	serveInBackground(t, s, lis)
	t.Cleanup(s.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { closeOrFail(t, conn) })

	err = NewMemoryProxy(pb.NewPluginClient(conn)).Record(context.Background(), contracts.Node{Key: "facts/x"})
	var budget *contracts.BudgetError
	if !errors.As(err, &budget) {
		t.Fatalf("want *contracts.BudgetError across the proxy, got %T (%v)", err, err)
	}
	if budget.Key != "facts/x" || budget.Runes != 900 || budget.Limit != 400 {
		t.Fatalf("typed fields lost: %+v", budget)
	}
}

func TestUntypedErrorKeepsFlatMessage(t *testing.T) {
	res, err := fail(errors.New("transport: unknown port \"nope\""))
	if err != nil {
		t.Fatal(err)
	}
	got := decodeWireError(res.JsonPayload, res.Error)
	var remote *remoteError
	if !errors.As(got, &remote) || remote.message != "transport: unknown port \"nope\"" {
		t.Fatalf("flat message lost: %v", got)
	}
}

type missingNoteMem struct{ fakeMem }

func (m *missingNoteMem) Recall(_ context.Context, key string, _ int) (contracts.Subgraph, error) {
	return contracts.Subgraph{}, fmt.Errorf("obsidian: note %q: %w", key, fs.ErrNotExist)
}

func TestMissingNoteStaysNotExistAcrossTheWire(t *testing.T) {
	proxy := &MemoryProxy{client: dialSkeleton(t, &missingNoteMem{})}

	_, err := proxy.Recall(context.Background(), "facts/x", 1)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Recall across the proxy: errors.Is(err, fs.ErrNotExist) = false, got %T (%v)", err, err)
	}
	if want := `obsidian: note "facts/x": file does not exist`; err.Error() != want {
		t.Fatalf("plugin message lost: got %q, want %q", err.Error(), want)
	}
}

func TestUntypedErrorDoesNotBecomeNotExist(t *testing.T) {
	res, err := fail(errors.New(`obsidian: note "facts/x" does not exist in this vault`))
	if err != nil {
		t.Fatal(err)
	}
	got := decodeWireError(res.JsonPayload, res.Error)
	if errors.Is(got, fs.ErrNotExist) {
		t.Fatalf("untyped error matched fs.ErrNotExist: %v", got)
	}
	if got.Error() != res.Error {
		t.Fatalf("flat message lost: got %q, want %q", got.Error(), res.Error)
	}
}

func TestBudgetAndApprovalWinOverNotExist(t *testing.T) {
	cases := []struct {
		name string
		err  error
		kept func(error) bool
	}{
		{
			name: "budget",
			err:  fmt.Errorf("%w: %w", &contracts.BudgetError{Key: "facts/x", Runes: 900, Limit: 400}, fs.ErrNotExist),
			kept: func(got error) bool {
				var budget *contracts.BudgetError
				return errors.As(got, &budget)
			},
		},
		{
			name: "approval",
			err:  fmt.Errorf("%w: %w", ErrTooManyApprovals, fs.ErrNotExist),
			kept: func(got error) bool { return errors.Is(got, ErrTooManyApprovals) },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := fail(tc.err)
			if err != nil {
				t.Fatal(err)
			}
			got := decodeWireError(res.JsonPayload, res.Error)
			if !tc.kept(got) || errors.Is(got, fs.ErrNotExist) {
				t.Fatalf("one kind per error: %s must win over not_exist, got %T (%v)", tc.name, got, got)
			}
		})
	}
}
