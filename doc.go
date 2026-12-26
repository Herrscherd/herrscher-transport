// Package transport carries Herrscher contracts ports over a generic
// JSON-over-gRPC service, with NATS for discovery and async events.
//
//go:generate go run ./tools/capabilitygen -package transport -output memory_capabilities_gen.go -capability Provisioner -capability Locator -capability Deleter
package transport
