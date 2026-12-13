# HTTP/3 & QUIC Conformance and Readiness Matrix

This document records the requirements-to-specification status of `fh`'s in-repo QUIC (`internal/quic`) and HTTP/3 (`internal/http3`) stack, what is intentionally excluded, and which external release gates remain before Internet-facing production deployment.

## 1. QUIC Transport (RFC 9000 / RFC 9369)

| Area | Status | Notes |
| :--- | :--- | :--- |
| Packet headers (v1 & v2), varints | Implemented & unit/fuzz tested | `internal/quic/packet.go`, `varint.go`, `quic_test.go` |
| TLS 1.3 QUIC interface & packet keys | Implemented & verified | Go stdlib `crypto/tls.QUICConn`; AES-128/256-GCM & ChaCha20-Poly1305 |
| Version Negotiation & Retry | Implemented & verified | `AppendVersionNegotiationPacket`, `AppendRetryPacket`, HMAC-SHA256 Retry tokens |
| `NEW_TOKEN` address validation | Implemented & verified | Server issues AEAD-bound `NEW_TOKEN`; returning clients bypass Retry |
| Transport parameter validation | Implemented & verified | Missing/duplicate/role-specific/retry-specific/bounds checks |
| Stream lifecycle & flow control | Implemented & verified | `RetireStream`, `MAX_STREAMS` replenishment, `MAX_DATA`, `MAX_STREAM_DATA`, `RESET_STREAM`, `STOP_SENDING`; receive memory is bounded by byte and sparse-segment budgets (16,384 segments per connection, 4,096 per stream) |
| CID issuance, rotation & stateless reset | Implemented & verified | `NEW_CONNECTION_ID`, `RETIRE_CONNECTION_ID`, `StatelessResetToken`, `CheckStatelessReset` |
| Closing & draining (`3*PTO`) | Implemented & verified | `CloseWithError`, `PrepareClosePacket`, `drainLoop` |
| Idle timeout | Implemented | Effective peer/local timeout, three-PTO minimum, receive activity, and qualifying send activity on client and server |
| 1-RTT Key Updates & key discard | Implemented & verified | Local `UpdateKeys` and peer-initiated Key Phase rotation; Initial/Handshake discard |
| Path validation / migration | Opt-in | Client `Migrate` and server peer-address migration use `PATH_CHALLENGE`/`PATH_RESPONSE`, spare connection IDs, recovery reset, and rollback on failed client validation; server controlled by `EnableActiveMigration` |
| PLPMTUD | Implemented (WAN gate open) | Client and server send padded probes after handshake/path validation; ACK/loss drives candidate probing and binary-search refinement between confirmed and failed sizes, probe loss does not reduce congestion window or count toward persistent congestion, non-probe large-packet blackhole detection falls back to `1200`, probes respect local/peer size ceilings, and path changes reset probing. Real WAN validation remains part of the release gate |
| 0-RTT early data | Intentionally unsupported | Rejected at encryption-level check (`QUICEncryptionLevelEarly`) |

## 2. Recovery & Congestion Control (RFC 9002)

| Area | Status | Notes |
| :--- | :--- | :--- |
| RTT estimation, loss threshold, PTO | Implemented & verified | Packet-threshold (`3`), time-threshold, multi-frame `RequeueProbeBatch`; client Initial ACKs do not reset PTO backoff while address validation is uncertain, application-space PTO waits for handshake confirmation, and peer ACK delay is not capped by `max_ack_delay` before confirmation (RFC 9002 §§5.3, 6.2.1) |
| Reno-style `cwnd` + `cwnd/RTT` pacing | Implemented & verified | `Recovery.CanSend`, `PacingDelay`, `OnPacedSend` |
| ECN (`ACK_ECN`) | Implemented (native runtime/WAN gate open) | Linux, Darwin, and Windows native UDP paths apply ECT(0) and extract received codepoints; Darwin serializes socket-wide traffic-class updates with writes, while Linux and Windows use per-datagram control messages. Custom `PacketConn`s may implement `ECNPacketConn`. Recovery validates counter deltas against compressed per-space sent-mark ranges, ignores non-advancing ACK validation failures (RFC 9000 §13.4.2.1), preserves cumulative ACK_ECN baselines across path recovery, revalidates on the new path, and bounds `ECNTesting` -> `ECNCapable`/`ECNFailed` state. Windows cross-compiles; native runtime and WAN behavior remain unverified |

## 3. HTTP/3 & QPACK (RFC 9114 / RFC 9204)

| Area | Status | Notes |
| :--- | :--- | :--- |
| Single-server `fh.App` integration | Implemented & verified | `WithEnableHTTP3(true)` in `ListenTLSContext` & `ListenAutoTLS`; `AltSvcMiddleware`, `HTTP3Stats`/`HTTP3StatsHandler`, `HTTP3Stream`, `HTTP3SendEarlyHints`, `HTTP3Tunnel` |
| Control stream, `SETTINGS`, `GOAWAY` | Implemented & verified | `SETTINGS`-first enforcement, monotonic `GOAWAY` IDs, graceful `Shutdown` |
| Request/response framing & trailers | Implemented & verified | Pseudo-header, URI-scheme, and authority validation; accepts valid non-HTTP schemes as allowed by RFC 9114; CONNECT pseudo-header forms, concurrent CONNECT upload after `RoundTrip`, streamed CONNECT DATA outside ordinary body-size/`Content-Length` accounting, no trailing `HEADERS` on CONNECT tunnels, and successful CONNECT response `Content-Length` ignored for tunnel framing; request/response `Content-Length`, forbidden headers, request and response trailing `HEADERS`; invalid frame order and malformed frame encoding use connection-level HTTP/3 errors, configured frame-buffer limits use `H3_EXCESSIVE_LOAD`, and malformed HTTP messages use stream-level `H3_MESSAGE_ERROR` |
| Client (`ClientConn`, `ClientPool` & `fh.HTTP3Client`) | Implemented & verified | `http.RoundTripper`, streaming response body, connection reuse, `NEW_TOKEN` cache, `fh.NewHTTP3Client` with `Alt-Svc` tracking and optional HTTP/2 fallback, terminal pool close that cancels and waits for in-flight dials, request-body closure on all return paths, safe rejection of uninitialized operations, readiness checks before stream allocation, and Extended CONNECT capability checked before stream allocation |
| QPACK static and bounded dynamic tables | Implemented & unit/fuzz tested | Dynamic encoder/decoder instructions and feedback in `qpack_dynamic.go`; literal names and values use Huffman encoding when it reduces bytes. Both endpoints advertise zero blocked streams, so live request/response field sections are not retained while awaiting inserts; decoder vectors cover blocked classification and decode after inserts arrive. Wire vectors, FIFO eviction, pending-section floods, and concurrent stress are covered by `qpack_test.go`. Live external-peer interoperability remains part of the release gate |
| Server Push (`PUSH_PROMISE`) | Intentionally unsupported | Client push streams rejected (`ErrorStreamCreation`) |
| `H3_DATAGRAM` (RFC 9297) | Intentionally unsupported | Not advertised in `SETTINGS`; QUIC `DATAGRAM` frames not enabled |
| RFC 9218 Priority scheduling | Implemented & unit tested | `ParsePriority`, `AppendPriorityUpdateFrame`, `PriorityScheduler` (`u=0..7`, `i` incremental round-robin), and `ControlStreamState` `PRIORITY_UPDATE` tracking in `priority.go` / `priority_test.go` |
| Extended `CONNECT` tunnels | Implemented, opt-in | Server advertises and handles it when `HTTP3Options.EnableConnectProtocol` is enabled; applications can use `HTTP3ExtendedConnectProtocol` or `HTTP3Tunnel`; client rejects use unless the peer advertised `SETTINGS_ENABLE_CONNECT_PROTOCOL=1`; an in-memory duplex-tunnel test exists. Independent-peer interoperability remains part of the release gate |

## 4. Single Remaining-Work List

This is the authoritative backlog for the custom HTTP/3 stack. The tables above
describe current implementation status; they do not add separate backlog items.

1. **ECN validation and platform coverage (in-repo complete; native runtime/WAN gate open).** The
   recovery layer retains compressed per-space ECT marks across loss and
   ACK-only packets, validates ACK counter deltas against newly acknowledged
   marks, ignores validation failures on non-advancing ACKs (RFC 9000 §13.4.2.1),
   runs a bounded `ECNTesting`/`ECNCapable`/`ECNFailed` lifecycle, resets to
   `ECNTesting` on `ResetPath()`, and disables ECN if its bounded history
   cannot be preserved. Path recovery preserves the packet-number space's
   cumulative sent and received ECN counters while clearing old-path pending
   marks, avoiding false validation failures after migration. Outgoing ECT(0) marking is implemented for Linux and
   Darwin native UDP sockets, and custom `PacketConn`s can implement
   `ECNPacketConn`. Windows native UDP sends marks through Winsock per-datagram
   control messages and reads received marks through Winsock ECN control
   messages. Linux/amd64, Darwin/arm64, and Windows/amd64 cross-builds pass;
   native runtime behavior on those platforms and live WAN behavior remain part
   of the external release gate.
2. **PLPMTUD (in-repo complete; WAN gate open).** Candidate stepping,
   binary-search refinement on probe loss, `SetMaxPacketSize` ceiling updates,
   congestion-neutral probe loss, non-probe large-loss blackhole fallback to
   `1200`, and `ResetPLPMTUD()` on migration are implemented and unit tested.
   Live WAN path MTU changes and migration behavior remain part of the external
   release gate.
3. **QPACK validation (in-repo complete; external-peer gate open).** Dynamic-table
   synchronization, cancellation, FIFO eviction, malformed instruction
   streams, RFC 9204 wire vectors, and bounded pending-section memory under
   flood/concurrent stress are unit tested (`qpack_test.go`). The tests also
   cover blocked-section detection and decoding after the missing inserts
   arrive. Both endpoints advertise zero blocked streams, so the active
   connection path does not retain and retry blocked sections. Interoperability
   against independent HTTP/3 peers remains part of the external release gate.
4. **Run a QUIC/HTTP/3 conformance and interoperability matrix.** Use live UDP
   with independent peers (`curl --http3`, browsers, and another QUIC
   implementation); cover QUIC v1/v2, TLS/ALPN, transport-parameter validation
   including required original-destination and conditionally required Retry
   source IDs, role-specific parameter restrictions, and preferred-address CID
   constraints; also cover Retry/tokens, control streams,
   flow control, request/response framing, trailers, errors, shutdown, and
   opt-in Extended CONNECT, including refusal before the peer advertises
   `SETTINGS_ENABLE_CONNECT_PROTOCOL=1` and successful use after advertisement;
   exercise concurrent bidirectional tunnel traffic, half-close, cancellation,
   and delivery of the Extended CONNECT `:protocol` token to the application;
   confirm client preflight errors close request bodies without opening streams.
5. **Complete an independent security review and penetration test** of the
   custom QUIC transport, HTTP/3, QPACK, migration, and resource limits.
6. **Run network impairment and path tests** for loss, reordering, delay, ECN,
   IPv4/IPv6, NAT rebinding, path migration, and recovery after path failure on
   supported operating systems.
7. **Establish performance and congestion-fairness evidence (measurements open).**
   The response path now avoids a client-side copy per received DATA frame and
   reuses the server's encoded DATA-frame buffer. The client upload path reuses
   its encoded DATA-frame buffer across body chunks. QUIC packet processing also
   reuses bounded frame, datagram-header, connection-event, datagram-result,
   and scheduled-frame slices; receive streams skip sorting already-ordered
   segments; and request parsing avoids allocating a pseudo-header map. Frame
   and QPACK decoders also release oversized consumed buffers. SETTINGS
   extension IDs use `O(n log n)` ordering over a single ID/value slice rather
   than a quadratic sort and intermediate map, and duplicate detection uses a
   bitset for common IDs. QUIC transport-parameter encoding also writes from one
   sorted descriptor slice without temporary value maps or copies. UDP receive
   buffers are sized to the configured packet limit plus one byte, preserving
   oversize detection without retaining a maximum-sized buffer per connection.
   The server only copies datagrams after connection and queue admission, then
   returns cleared storage to a reusable pool after processing or queue drain.
   UDP peer-address checks compare IP, port, and zone directly on the packet
   hot path. Receive streams copy uncovered data only after overlap checks and
   memory budgets accept the fragments, and append in-order data directly to
   the existing contiguous segment. Flow-control update draining returns
   without allocating when no new credit is pending.
   Measure latency, throughput, CPU, allocations, memory, and fairness at
   realistic concurrency
   against HTTP/2 and independent HTTP/3 implementations; the gains are not yet
   benchmarked.
8. **Run long-duration reliability and overload soaks** covering connection
   churn, long-lived streams, descriptor and memory pressure, resource limits,
   overload rejection, graceful shutdown, and recovery on target operating
   systems.
9. **Keep the declared exclusions explicit:** 0-RTT, server push, H3_DATAGRAM,
   and RFC 9218 priority scheduling are currently unsupported. Add them only
   if the product scope requires them; they are not implementation blockers
   for the currently declared feature set.
