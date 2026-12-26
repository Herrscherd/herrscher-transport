package transport

import (
	"context"

	contracts "github.com/Herrscherd/herrscher-contracts"
	"google.golang.org/grpc"

	pb "github.com/Herrscherd/herrscher-transport/proto"
)

// PortMemory names the memory port on the wire.
const PortMemory = "memory"

const (
	methodRecall        = "Recall"
	methodRecord        = "Record"
	methodSearch        = "Search"
	methodLinks         = "Links"
	methodUnlink        = "Unlink"
	methodEnsureProject = "EnsureProject"
	methodEnsureAgent   = "EnsureAgent"
	methodLocate        = "Locate"
	methodDelete        = "Delete"
)

type memoryServer struct {
	pb.UnimplementedPluginServer

	real contracts.Memory
}

// RegisterMemorySkeleton serves impl behind the Plugin service of server. Call it
// once per server and before Serve: grpc exits the process on any other registration.
func RegisterMemorySkeleton(server *grpc.Server, impl contracts.Memory) {
	pb.RegisterPluginServer(server, &memoryServer{real: impl})
}

func fail(err error) (*pb.ResultEnvelope, error) {
	return &pb.ResultEnvelope{Error: err.Error(), JsonPayload: encodeWireError(err)}, nil
}

func (m *memoryServer) Call(ctx context.Context, env *pb.MethodEnvelope) (*pb.ResultEnvelope, error) {
	if env.Port != PortMemory {
		return fail(&UnknownPortError{Port: env.Port})
	}
	switch env.Method {
	case methodRecall:
		return m.recall(ctx, env)
	case methodRecord:
		return m.record(ctx, env)
	case methodSearch:
		return m.search(ctx, env)
	case methodLinks:
		return m.links(ctx, env)
	case methodUnlink:
		return m.unlink(ctx, env)
	case methodEnsureProject:
		return m.ensureProject(ctx, env)
	case methodEnsureAgent:
		return m.ensureAgent(ctx, env)
	case methodLocate:
		return m.locate(ctx, env)
	case methodDelete:
		return m.deleteNode(ctx, env)
	default:
		return unsupported(env)
	}
}

func unsupported(env *pb.MethodEnvelope) (*pb.ResultEnvelope, error) {
	return fail(&UnknownMethodError{Service: PortMemory, Method: env.Method})
}

func (m *memoryServer) recall(ctx context.Context, env *pb.MethodEnvelope) (*pb.ResultEnvelope, error) {
	var args struct {
		Key   string
		Depth int
	}
	if err := decodeArgs(env.JsonPayload, &args.Key, &args.Depth); err != nil {
		return fail(err)
	}
	sub, err := m.real.Recall(ctx, args.Key, args.Depth)
	if err != nil {
		return fail(err)
	}
	out, err := encodeArgs(sub)
	if err != nil {
		return fail(err)
	}
	return &pb.ResultEnvelope{JsonPayload: out}, nil
}

func (m *memoryServer) record(ctx context.Context, env *pb.MethodEnvelope) (*pb.ResultEnvelope, error) {
	var node contracts.Node
	if err := decodeArgs(env.JsonPayload, &node); err != nil {
		return fail(err)
	}
	if err := m.real.Record(ctx, node); err != nil {
		return fail(err)
	}
	return &pb.ResultEnvelope{}, nil
}

func (m *memoryServer) search(ctx context.Context, env *pb.MethodEnvelope) (*pb.ResultEnvelope, error) {
	var query contracts.Query
	if err := decodeArgs(env.JsonPayload, &query); err != nil {
		return fail(err)
	}
	nodes, err := m.real.Search(ctx, query)
	if err != nil {
		return fail(err)
	}
	out, err := encodeArgs(nodes)
	if err != nil {
		return fail(err)
	}
	return &pb.ResultEnvelope{JsonPayload: out}, nil
}

func (m *memoryServer) links(ctx context.Context, env *pb.MethodEnvelope) (*pb.ResultEnvelope, error) {
	var args struct{ From, To, Rel string }
	if err := decodeArgs(env.JsonPayload, &args.From, &args.To, &args.Rel); err != nil {
		return fail(err)
	}
	if err := m.real.Links(ctx, args.From, args.To, args.Rel); err != nil {
		return fail(err)
	}
	return &pb.ResultEnvelope{}, nil
}

func (m *memoryServer) unlink(ctx context.Context, env *pb.MethodEnvelope) (*pb.ResultEnvelope, error) {
	var args struct{ From, To string }
	if err := decodeArgs(env.JsonPayload, &args.From, &args.To); err != nil {
		return fail(err)
	}
	if err := m.real.Unlink(ctx, args.From, args.To); err != nil {
		return fail(err)
	}
	return &pb.ResultEnvelope{}, nil
}

func (m *memoryServer) ensureProject(ctx context.Context, env *pb.MethodEnvelope) (*pb.ResultEnvelope, error) {
	provisioner, ok := m.real.(contracts.Provisioner)
	if !ok {
		return unsupported(env)
	}
	var key, title string
	if err := decodeArgs(env.JsonPayload, &key, &title); err != nil {
		return fail(err)
	}
	if err := provisioner.EnsureProject(ctx, key, title); err != nil {
		return fail(err)
	}
	return &pb.ResultEnvelope{}, nil
}

func (m *memoryServer) ensureAgent(ctx context.Context, env *pb.MethodEnvelope) (*pb.ResultEnvelope, error) {
	provisioner, ok := m.real.(contracts.Provisioner)
	if !ok {
		return unsupported(env)
	}
	var key, title string
	if err := decodeArgs(env.JsonPayload, &key, &title); err != nil {
		return fail(err)
	}
	if err := provisioner.EnsureAgent(ctx, key, title); err != nil {
		return fail(err)
	}
	return &pb.ResultEnvelope{}, nil
}

func (m *memoryServer) locate(ctx context.Context, env *pb.MethodEnvelope) (*pb.ResultEnvelope, error) {
	locator, ok := m.real.(contracts.Locator)
	if !ok {
		return unsupported(env)
	}
	var key string
	if err := decodeArgs(env.JsonPayload, &key); err != nil {
		return fail(err)
	}
	location, err := locator.Locate(ctx, key)
	if err != nil {
		return fail(err)
	}
	out, err := encodeArgs(location)
	if err != nil {
		return fail(err)
	}
	return &pb.ResultEnvelope{JsonPayload: out}, nil
}

func (m *memoryServer) deleteNode(ctx context.Context, env *pb.MethodEnvelope) (*pb.ResultEnvelope, error) {
	deleter, ok := m.real.(contracts.Deleter)
	if !ok {
		return unsupported(env)
	}
	var key string
	if err := decodeArgs(env.JsonPayload, &key); err != nil {
		return fail(err)
	}
	if err := deleter.Delete(ctx, key); err != nil {
		return fail(err)
	}
	return &pb.ResultEnvelope{}, nil
}
