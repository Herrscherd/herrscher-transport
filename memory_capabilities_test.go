package transport

import (
	"context"
	"errors"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	contracts "github.com/Herrscherd/herrscher-contracts"
	"google.golang.org/grpc"

	pb "github.com/Herrscherd/herrscher-transport/proto"
)

type capabilityRecord struct {
	projectKey   string
	projectTitle string
	agentKey     string
	agentTitle   string
	locatedKey   string
	deletedKey   string
	location     contracts.Location
	err          error
}

type provisionerFake struct{ rec *capabilityRecord }

func (f provisionerFake) EnsureProject(_ context.Context, key, title string) error {
	f.rec.projectKey, f.rec.projectTitle = key, title
	return f.rec.err
}

func (f provisionerFake) EnsureAgent(_ context.Context, key, title string) error {
	f.rec.agentKey, f.rec.agentTitle = key, title
	return f.rec.err
}

type locatorFake struct{ rec *capabilityRecord }

func (f locatorFake) Locate(_ context.Context, key string) (contracts.Location, error) {
	f.rec.locatedKey = key
	return f.rec.location, f.rec.err
}

type deleterFake struct{ rec *capabilityRecord }

func (f deleterFake) Delete(_ context.Context, key string) error {
	f.rec.deletedKey = key
	return f.rec.err
}

type combination struct {
	name     string
	declared MemoryCapabilities
	instance contracts.Memory
}

func combinations(rec *capabilityRecord) []combination {
	return []combination{
		{"none", MemoryCapabilities{}, struct{ *fakeMem }{&fakeMem{}}},
		{"provisioner", MemoryCapabilities{Provisioner: true}, struct {
			*fakeMem
			provisionerFake
		}{&fakeMem{}, provisionerFake{rec}}},
		{"locator", MemoryCapabilities{Locator: true}, struct {
			*fakeMem
			locatorFake
		}{&fakeMem{}, locatorFake{rec}}},
		{"deleter", MemoryCapabilities{Deleter: true}, struct {
			*fakeMem
			deleterFake
		}{&fakeMem{}, deleterFake{rec}}},
		{"provisioner and locator", MemoryCapabilities{Provisioner: true, Locator: true}, struct {
			*fakeMem
			provisionerFake
			locatorFake
		}{&fakeMem{}, provisionerFake{rec}, locatorFake{rec}}},
		{"provisioner and deleter", MemoryCapabilities{Provisioner: true, Deleter: true}, struct {
			*fakeMem
			provisionerFake
			deleterFake
		}{&fakeMem{}, provisionerFake{rec}, deleterFake{rec}}},
		{"locator and deleter", MemoryCapabilities{Locator: true, Deleter: true}, struct {
			*fakeMem
			locatorFake
			deleterFake
		}{&fakeMem{}, locatorFake{rec}, deleterFake{rec}}},
		{"all three", MemoryCapabilities{Provisioner: true, Locator: true, Deleter: true}, struct {
			*fakeMem
			provisionerFake
			locatorFake
			deleterFake
		}{&fakeMem{}, provisionerFake{rec}, locatorFake{rec}, deleterFake{rec}}},
	}
}

func allCapabilities(rec *capabilityRecord) contracts.Memory {
	return struct {
		*fakeMem
		provisionerFake
		locatorFake
		deleterFake
	}{&fakeMem{}, provisionerFake{rec}, locatorFake{rec}, deleterFake{rec}}
}

func dialDeclared(tb testing.TB, instance contracts.Memory) contracts.Memory {
	tb.Helper()
	lis := listenLoopback(tb)
	s := grpc.NewServer()
	registerMemory(tb, newRouter(tb, s), instance)
	serveInBackground(tb, s, lis)
	ann := Announcement{GrpcAddr: lis.Addr().String(), Memory: MemoryCapabilitiesOf(instance)}
	mem, err := DialMemory(tb.Context(), ann, nil)
	if err != nil {
		tb.Fatalf("DialMemory: %v", err)
	}
	tb.Cleanup(func() { closeOrFail(tb, mem) })
	return mem
}

func asProvisioner(tb testing.TB, mem contracts.Memory) contracts.Provisioner {
	tb.Helper()
	provisioner, ok := mem.(contracts.Provisioner)
	if !ok {
		tb.Fatal("proxy does not satisfy contracts.Provisioner")
	}
	return provisioner
}

func asLocator(tb testing.TB, mem contracts.Memory) contracts.Locator {
	tb.Helper()
	locator, ok := mem.(contracts.Locator)
	if !ok {
		tb.Fatal("proxy does not satisfy contracts.Locator")
	}
	return locator
}

func asDeleter(tb testing.TB, mem contracts.Memory) contracts.Deleter {
	tb.Helper()
	deleter, ok := mem.(contracts.Deleter)
	if !ok {
		tb.Fatal("proxy does not satisfy contracts.Deleter")
	}
	return deleter
}

func TestMemoryCapabilitiesOfDeclaresExactlyWhatTheInstanceServes(t *testing.T) {
	for _, c := range combinations(&capabilityRecord{}) {
		t.Run(c.name, func(t *testing.T) {
			if got := MemoryCapabilitiesOf(c.instance); got != c.declared {
				t.Fatalf("MemoryCapabilitiesOf = %+v, want %+v", got, c.declared)
			}
		})
	}
}

func TestDialMemorySatisfiesExactlyTheDeclaredCapabilities(t *testing.T) {
	for _, c := range combinations(&capabilityRecord{}) {
		t.Run(c.name, func(t *testing.T) {
			mem := dialDeclared(t, c.instance)
			_, provisioner := mem.(contracts.Provisioner)
			_, locator := mem.(contracts.Locator)
			_, deleter := mem.(contracts.Deleter)
			got := MemoryCapabilities{Provisioner: provisioner, Locator: locator, Deleter: deleter}
			if got != c.declared {
				t.Fatalf("proxy satisfies %+v, want %+v", got, c.declared)
			}
		})
	}
}

func TestMemoryProxyRelaysEnsureProject(t *testing.T) {
	rec := &capabilityRecord{}
	provisioner := asProvisioner(t, dialDeclared(t, allCapabilities(rec)))
	if err := provisioner.EnsureProject(t.Context(), "projects/herrscher", "Herrscher"); err != nil {
		t.Fatalf("EnsureProject: %v", err)
	}
	if rec.projectKey != "projects/herrscher" || rec.projectTitle != "Herrscher" {
		t.Fatalf("EnsureProject args = (%q, %q), want (projects/herrscher, Herrscher)", rec.projectKey, rec.projectTitle)
	}
}

func TestMemoryProxyRelaysEnsureAgent(t *testing.T) {
	rec := &capabilityRecord{}
	provisioner := asProvisioner(t, dialDeclared(t, allCapabilities(rec)))
	if err := provisioner.EnsureAgent(t.Context(), "agents/reviewer", "Reviewer"); err != nil {
		t.Fatalf("EnsureAgent: %v", err)
	}
	if rec.agentKey != "agents/reviewer" || rec.agentTitle != "Reviewer" {
		t.Fatalf("EnsureAgent args = (%q, %q), want (agents/reviewer, Reviewer)", rec.agentKey, rec.agentTitle)
	}
}

func TestMemoryProxyRelaysLocate(t *testing.T) {
	want := contracts.Location{Link: "obsidian://open?vault=notes", File: "/plugin/notes/x.md"}
	rec := &capabilityRecord{location: want}
	locator := asLocator(t, dialDeclared(t, allCapabilities(rec)))
	got, err := locator.Locate(t.Context(), "sessions/x")
	if err != nil {
		t.Fatalf("Locate: %v", err)
	}
	if rec.locatedKey != "sessions/x" {
		t.Fatalf("Locate key = %q, want sessions/x", rec.locatedKey)
	}
	if got != want {
		t.Fatalf("Locate = %+v, want %+v", got, want)
	}
}

func TestMemoryProxyRelaysDelete(t *testing.T) {
	rec := &capabilityRecord{}
	deleter := asDeleter(t, dialDeclared(t, allCapabilities(rec)))
	if err := deleter.Delete(t.Context(), "facts/old"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if rec.deletedKey != "facts/old" {
		t.Fatalf("Delete key = %q, want facts/old", rec.deletedKey)
	}
}

func TestMemoryProxyReturnsThePluginError(t *testing.T) {
	rec := &capabilityRecord{err: errors.New("plugin refused the node")}
	mem := dialDeclared(t, allCapabilities(rec))
	ctx := t.Context()
	provisioner := asProvisioner(t, mem)
	locator := asLocator(t, mem)
	deleter := asDeleter(t, mem)
	calls := map[string]func() error{
		"EnsureProject": func() error { return provisioner.EnsureProject(ctx, "k", "t") },
		"EnsureAgent":   func() error { return provisioner.EnsureAgent(ctx, "k", "t") },
		"Locate": func() error {
			_, err := locator.Locate(ctx, "k")
			return err
		},
		"Delete": func() error { return deleter.Delete(ctx, "k") },
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			err := call()
			if err == nil || err.Error() != "plugin refused the node" {
				t.Fatalf("%s error = %v, want the plugin's message", name, err)
			}
		})
	}
}

func TestMemorySkeletonRefusesMethodOfMissingCapability(t *testing.T) {
	srv := &memoryServer{real: &fakeMem{}}
	for _, method := range capabilityMethods(t) {
		t.Run(method, func(t *testing.T) {
			res, err := srv.Call(t.Context(), &pb.MethodEnvelope{Port: PortMemory, Method: method})
			if err != nil {
				t.Fatalf("Call: %v", err)
			}
			want := (&UnknownMethodError{Service: PortMemory, Method: method}).Error()
			if res.Error != want {
				t.Fatalf("Call error = %q, want %q", res.Error, want)
			}
		})
	}
}

func TestMemorySkeletonAnswersEveryMethodOfTheTableCapabilities(t *testing.T) {
	srv := &memoryServer{real: allCapabilities(&capabilityRecord{})}
	for _, method := range capabilityMethods(t) {
		t.Run(method, func(t *testing.T) {
			res, err := srv.Call(t.Context(), &pb.MethodEnvelope{Port: PortMemory, Method: method})
			if err != nil {
				t.Fatalf("Call: %v", err)
			}
			if res.Error == (&UnknownMethodError{Service: PortMemory, Method: method}).Error() {
				t.Fatalf("skeleton does not know %s: add its case to memoryServer.Call", method)
			}
		})
	}
}

func TestContractsMemoryInterfacesAreTheTableOnes(t *testing.T) {
	declared := slices.Sorted(maps.Keys(contractsMemoryInterfaces(t)))
	want := append([]string{"Memory", "CurationHook"}, declaredCapabilities(t)...)
	slices.Sort(want)
	if !slices.Equal(declared, want) {
		t.Fatalf("interfaces of contracts memory.go = %v, want %v: a new capability must be added to the go:generate table in doc.go", declared, want)
	}
}

func capabilityMethods(tb testing.TB) []string {
	tb.Helper()
	interfaces := contractsMemoryInterfaces(tb)
	var methods []string
	for _, capability := range declaredCapabilities(tb) {
		declaration, ok := interfaces[capability]
		if !ok {
			tb.Fatalf("contracts memory.go declares no interface %s", capability)
		}
		for _, method := range declaration.Methods.List {
			for _, name := range method.Names {
				methods = append(methods, name.Name)
			}
		}
	}
	if len(methods) == 0 {
		tb.Fatal("the table capabilities declare no method")
	}
	return methods
}

func declaredCapabilities(tb testing.TB) []string {
	tb.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "doc.go", nil, parser.ParseComments)
	if err != nil {
		tb.Fatalf("parse doc.go: %v", err)
	}
	for _, group := range file.Comments {
		for _, comment := range group.List {
			if strings.HasPrefix(comment.Text, "//go:generate") && strings.Contains(comment.Text, "capabilitygen") {
				return capabilityFlagValues(strings.Fields(comment.Text))
			}
		}
	}
	tb.Fatal("doc.go holds no capabilitygen go:generate directive")
	return nil
}

func capabilityFlagValues(words []string) []string {
	var names []string
	for index, word := range words {
		if word == "-capability" && index+1 < len(words) {
			names = append(names, words[index+1])
		}
	}
	return names
}

func contractsMemoryInterfaces(tb testing.TB) map[string]*ast.InterfaceType {
	tb.Helper()
	pkg, err := build.Import("github.com/Herrscherd/herrscher-contracts", ".", build.FindOnly)
	if err != nil {
		tb.Fatalf("locate herrscher-contracts: %v", err)
	}
	file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(pkg.Dir, "memory.go"), nil, 0)
	if err != nil {
		tb.Fatalf("parse contracts memory.go: %v", err)
	}
	interfaces := make(map[string]*ast.InterfaceType)
	for _, decl := range file.Decls {
		for _, spec := range declaredTypes(decl) {
			if declaration, isInterface := spec.Type.(*ast.InterfaceType); isInterface {
				interfaces[spec.Name.Name] = declaration
			}
		}
	}
	return interfaces
}

func declaredTypes(decl ast.Decl) []*ast.TypeSpec {
	gen, isGen := decl.(*ast.GenDecl)
	if !isGen || gen.Tok != token.TYPE {
		return nil
	}
	var specs []*ast.TypeSpec
	for _, spec := range gen.Specs {
		if typeSpec, ok := spec.(*ast.TypeSpec); ok {
			specs = append(specs, typeSpec)
		}
	}
	return specs
}
