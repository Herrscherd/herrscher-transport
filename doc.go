// Package transport carries a contracts.Memory over a generic
// JSON-over-gRPC service, with NATS for discovery.
//
//go:generate go run ./tools/capabilitygen -package transport -output memory_capabilities_gen.go -capability Provisioner -capability Locator -capability Deleter
package transport
