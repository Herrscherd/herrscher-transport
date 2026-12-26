// Package transport carries Herrscher contracts ports over a generic
// JSON-over-gRPC service, with NATS for discovery and async events.
//
// The optional capabilities of a memory relayed over the wire are listed once,
// by the directive below. The generated file gives a proxy exactly the
// capabilities a plugin declares in its announcement.
//
//go:generate go run ./tools/capabilitygen -package transport -output memory_capabilities_gen.go -capability Provisioner -capability Locator -capability Deleter
package transport
