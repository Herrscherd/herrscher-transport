# herrscher-transport

**The wire between a host and a memory that runs in its own process.** It carries
`contracts.Memory` from
[`contracts`](https://github.com/Herrscherd/herrscher-contracts) over
JSON-over-gRPC, with NATS for discovery.

It is a Go library imported by hosts and by plugin processes. It is not an
installable plugin, and it runs no server of its own.

Status: live.

Port carried: `contracts.Memory`, unary via `Plugin.Call`. No other port is
carried.

## Install

```bash
go env -w GOPRIVATE=github.com/Herrscherd/*
go get github.com/Herrscherd/herrscher-transport
```

## Configuration

None. This module reads no environment variable.

TLS is passed in as a `TLSConfig` value (`CAFile`, `CertFile`, `KeyFile`), NATS
as an already-connected `*nats.Conn`, and the announce secret as an
`AnnounceKey` built by `ParseAnnounceKey`.

## Proxy and skeleton

The plugin process serves its memory with `RegisterMemorySkeleton`:

```go
transport.RegisterMemorySkeleton(server, real)
```

Call it once per server, before `Serve`. grpc exits the process on a second
registration or on one made after `Serve`.

The host dials it: `DialMemory(ctx, ann, creds)` returns a
`contracts.Memory` proxy that owns its connection and releases it on `Close`.
The proxy only satisfies the optional memory capabilities the announcement
declares (see [Memory capabilities](#memory-capabilities)).

Adding a method never touches the `.proto`. The method name and a JSON argument
tuple ride inside `MethodEnvelope`.

`ResultEnvelope.error` is an in-band domain error. A peer being down surfaces as
the gRPC error instead. The errors a caller tells apart
(`*contracts.BudgetError` and `fs.ErrNotExist`) keep matching with `errors.As`
or `errors.Is` on the client side. An error carries one kind, and a budget error
wins over `fs.ErrNotExist`.

## Memory capabilities

A memory plugin may implement optional capabilities beyond `contracts.Memory`.
The transport relays these memory capabilities:

- `contracts.Provisioner` (`EnsureProject`, `EnsureAgent`)
- `contracts.Locator` (`Locate`)
- `contracts.Deleter` (`Delete`)

A plugin declares what its memory implements with `MemoryCapabilitiesOf`, which
reads the type assertions on the instance:

```go
ann := transport.Announcement{
	Kind:     "sqlite",
	Category: contracts.CategoryMemory,
	GrpcAddr: addr,
	Memory:   transport.MemoryCapabilitiesOf(real),
}
```

The sealed announcement carries that declaration. A watcher that opens it and
dials with `DialMemory(ctx, ann, creds)` gets a proxy that satisfies exactly the
declared capabilities. An announcement carrying a capability the transport does
not know is refused with `ErrMalformedAnnouncement`.

The `capabilitygen` tool generates `MemoryCapabilitiesOf` and the proxy
combinations from the `-capability` flags of the directive in `doc.go`. Adding a
capability means adding its flag, its hand-written type in
`memory_capabilities.go` and its methods in `memory_skeleton.go`. The build fails
without the type, and a test fails without the methods.

`Location` returned by `Locate` describes the plugin's machine. Its `File` is
therefore not necessarily openable on the host.

## Discovery and trust

A plugin publishes an `Announcement` (its kind, category, gRPC address and
instance id) on `plugins.announce` with `Announce(conn, ann, key)`. The
announcement is sealed in an envelope: its body is authenticated with
HMAC-SHA256 under an `AnnounceKey` that the host and its plugin processes share,
and stamped with its issue time. The key is built by `ParseAnnounceKey` from at
least 32 bytes that are not all zero, generated with `crypto/rand`: a guessable
secret lets anyone forge an announcement. `AnnounceKey` prints as a fixed mask
under `fmt` and `log/slog`, so its bytes never reach a log.

A watcher checks each message in this order, and a message that fails a check
goes no further:

1. Size: a message over 32 KiB is refused with `ErrOversizedAnnouncement`
   before it is parsed.
2. Shape: the envelope and the announcement are decoded strictly. An unknown
   field or trailing data is refused with `ErrMalformedAnnouncement`.
3. Authentication: the MAC must verify under the watcher's key, or the message
   fails with `ErrUnauthenticatedAnnouncement` (unsigned, tampered or signed
   with another key).
4. Freshness: the issue time must lie within `AnnounceWindow` (ten seconds) of
   the receiver's clock, edges included, or the message fails with
   `ErrStaleAnnouncement`.

`WatchAnnouncements(conn, key, onAnnouncement, onRejected)` delivers the
messages that pass all four checks to `onAnnouncement`. It returns the
`*nats.Subscription`, which stops delivery when unsubscribed.

Every other message goes to `onRejected` exactly once, with one of the errors
above. Both hooks run on the NATS subscription goroutine, one call per message,
so they must return quickly. Both are required (`ErrNilHook`), and so is a
non-zero key (`ErrNoAnnounceKey`). `Announce` refuses the zero key too.

Which announced addresses to dial is the host's decision, and the transport
checks only that a dial without credentials stays on loopback. An address
allowlist alone does not identify a plugin: a plugin-host listens on an
ephemeral port by default, and any local process can bind a loopback port. The
authenticated key is what identifies a plugin.

NATS core pub-sub has no replay, so the publisher re-announces periodically.
Hosts and plugins on different machines must keep their clocks within
`AnnounceWindow` of each other (NTP).

Residual risks, which the key does not remove:

- Any process holding the key can announce any category. The key is shared by
  every process that announces, so one plugin can impersonate another. Per-plugin
  keys bound to their category are the follow-up.
- A captured announcement can be replayed within `AnnounceWindow`, to a
  listener that has taken over the address it names.
- The gRPC connection that follows is authenticated only by `TLSConfig`. Dialing
  a loopback address stays plaintext and does not prove the server's identity.

Dialing with `nil` credentials is refused for any non-loopback address.

`TLSConfig` requires CA, cert and key together, which is mutual TLS. Any partial
set is an error rather than a silent downgrade to plaintext.

## Further reading

- [Herrscher docs](https://github.com/Herrscherd/herrscher-docs), page
  `architecture/transport`
- [contracts](https://github.com/Herrscherd/herrscher-contracts), for the port
  signatures
