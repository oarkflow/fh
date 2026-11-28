# FHX/1 Replayable Exchanges

FHX/1 is an opt-in protocol for request/reply operations with resumable upload
and download phases. The protocol core and codecs live in `pkg/exchange`; the
HTTP adapter uses the framework's own routes and streaming response support.
HTTP/1.1 and HTTP/2 use the same exchange semantics. MIRA-T/1 remains a
separate transport and does not currently implement FHX/1.

FHX/1 provides **at-least-once delivery**. A reconnect can replay a chunk, so
the receiver deduplicates by direction and sequence number. A matching repeated
chunk is accepted; a different payload for the same sequence is a conflict.
The upload is checkpointed when a chunk is persisted. The download cursor is
advanced by the client only after its callback finishes successfully. This
does not make application side effects exactly once; handlers should be
idempotent and coordinate durable effects with their own database or outbox.

The built-in stores atomically persist the completed download and terminal
state. A retry after that commit returns the saved result without rerunning the
handler. If the process fails before that commit, the handler can run again.
`CommitDownload` is part of the custom `Store` contract for this reason. The
HTTP adapter's in-process lock does not coordinate handler execution between
multiple server processes; shared deployments need application-level
idempotency or a distributed work-claim mechanism as well as a shared store.

## Wire format

Every frame carries version `1` and a type number: `1 OPEN`, `2 ACCEPT`,
`3 DATA`, `4 CHECKPOINT`, `5 END`, `6 ERROR`, or `7 CANCEL`. Upload and
download sequence spaces are independent and start at `1`; `FH-Upload-Next`
is the next sequence the server expects. `FH-After` is the last download
sequence successfully processed by the client, starting at `0`.

The JSON codec is canonical newline-delimited JSON: one compact object per
line, unknown fields and non-canonical whitespace are rejected, and byte
payloads use base64. The binary codec is big-endian and length-delimited:
`FHX1` magic, one-byte version and type, six `u16 length + bytes` strings
(exchange ID, operation, request hash, resume token, error code, error),
`u64` sequence, `u64` checkpoint, `u32` payload length, then payload bytes.
Both codecs map to the same `exchange.Frame` type and share the golden fixtures
in `pkg/exchange/testdata/`.

The request hash is URL-safe base64 SHA-256 of the concatenated upload payload.
`OPEN` binds the exchange ID, operation, route, owner, request hash, and random
resume token. The store retains only the token digest. Duplicate sequence
numbers with the same payload digest are accepted; different payloads conflict;
gaps are rejected. A memory store checkpoints for the lifetime of the process;
use the file store to recover accepted chunks after a restart.

## Server

```go
store, err := fhx.OpenFileStore("./.fhx-data/exchanges", fhx.StoreLimits{})
if err != nil { log.Fatal(err) }
defer store.Close()

app.Exchange("/api/exchange", fh.ExchangeConfig{
    Store: store,
    Owner: func(c fh.Ctx) string {
        p, ok := fh.PrincipalFrom(c)
        if !ok { return "" }
        return p.Type + ":" + p.ID
    },
}, func(ctx context.Context, operation string, upload io.Reader, download io.Writer) error {
    // Parse upload and write the result. The upload is replayable and the
    // download writer enforces the configured response limit.
    _, err := io.Copy(download, upload)
    return err
})
```

Mount authentication before the exchange route. `Owner` must return a stable
authenticated identity; an empty result is rejected. The opaque resume token
is sent in `FH-Resume-Token`, while the server stores only its SHA-256 digest.
Use `NewMemoryStore` for process-local exchanges or `OpenFileStore` for durable
single-process recovery. FileStore is not a multi-replica store; provide a
custom `exchange.Store` implementation for shared deployments.

`ExchangeConfig` defaults to a 24 hour TTL, 64 KiB chunks, a 2 MiB upload, and
4 MiB download limit. Frames are capped at 2 MiB and payloads at 1 MiB. Larger
uploads also require raising the app's `MaxRequestBodySize` with
`fh.WithMaxRequestBodySize`, accounting for frame and
JSON base64 overhead. Use `fh.WithStreamRequestBody(true)` to parse incoming
frames without first buffering the entire HTTP request. The default store is
bounded memory storage and its checkpoints
survive connections but not process restarts. A file store
persists each accepted chunk and checkpoint before acknowledging it. Call
`Store.PurgeExpired(ctx, now)` periodically to reclaim expired files and memory
capacity. Store limits also cap the estimated retained bytes and the number of
chunks per exchange, including zero byte chunks, so metadata cannot grow
without consuming the quota.

## How FHX compares

Connect and gRPC are mature general-purpose RPC protocols with generated
service APIs and streaming support. They also provide transport-level flow
control; a successful stream write does not itself mean the peer has processed
the message. FHX is narrower: it stores application-visible chunks and resume
cursors so a client can reconnect and replay a request or response. Use
Connect or gRPC for interoperable RPC services and schema-driven APIs; use FHX
when durable replay across HTTP reconnects is the feature being built. FHX does
not replace their broader ecosystem or their transport flow control. See the
[Connect protocol reference](https://connectrpc.com/docs/protocol/) and the
[gRPC flow-control guide](https://grpc.io/docs/guides/flow-control/).

## Go client

```go
client := fhx.NewClient("https://api.example.test/api/exchange", nil)
session, err := client.NewSessionFromReader("report", source, 8<<20)
if err != nil { log.Fatal(err) }
defer session.Close() // removes the private replay spool

// Reuse the same session after a transport error. Identical upload chunks are
// recognized as replay; the stable ID, token, and fingerprint must be retained.
if err := session.Upload(ctx); err != nil { log.Fatal(err) }

cursor, err := session.Download(ctx, lastProcessed, func(ctx context.Context, chunk []byte) error {
    return applyAndCommit(ctx, chunk) // commit before returning nil
})
```

JSON is the default codec and uses newline-delimited JSON frames. Set
`client.Codec = exchange.CodecBinary` to opt into the compact `FHX1` binary
frame encoding. `Session.Download` returns the last successfully processed
sequence; persist that cursor only after the callback commits its effect.

## HTTP contract

- `POST` to the registered route carries `OPEN`, `DATA`, and `END` frames. The
  server durably accepts upload chunks, invokes the handler after `END`, stores
  the response chunks, and returns `ACCEPT` with the upload checkpoint.
- `GET` to the same route uses `FH-Exchange-ID`, `FH-Resume-Token`, and
  `FH-After` headers. It streams download `DATA` frames after that cursor,
  followed by `END` when complete or `CHECKPOINT` while the exchange remains
  incomplete.
- `HEAD` with the exchange ID and resume token returns `FH-Upload-Next`; clients
  use this persisted sequence checkpoint to skip already accepted upload data.
- `DELETE` with the same exchange ID and token cancels and removes an exchange.
- JSON uses `application/fhx+json` for upload/replies and
  `application/fhx+ndjson` for downloads. Binary uses `application/fhx`.
- IDs, operation names, frame sizes, payload sizes, chunk counts, total
  exchange bytes, and store capacity are bounded. An expired exchange returns HTTP 410; owner or
  token mismatch is rejected; sequence gaps and conflicting replays return
  HTTP 409.

The request fingerprint is the URL-safe SHA-256 digest of the complete upload.
Both `pkg/exchange.Client` and the server verify it before invoking the handler.
The upload and download phases are sequential by design; FHX/1 does not require
full-duplex behavior from HTTP clients or intermediaries.
