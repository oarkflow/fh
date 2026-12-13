# HTTP/3 Extended CONNECT Duplex Tunnel Example

## Goal
Demonstrates RFC 9220 Extended `CONNECT` over HTTP/3 (`SETTINGS_ENABLE_CONNECT_PROTOCOL`), allowing bidirectional byte-stream tunnels (such as WebSocket-over-HTTP/3 or `connect-tcp` proxies) to be multiplexed over a single QUIC connection alongside normal HTTP/3 requests.

## Features Exercised
- `HTTP3Options{EnableConnectProtocol: true}`
- `app.Connect("/tunnel", ...)` with `fh.HTTP3Tunnel` for streaming duplex tunnel I/O (`:protocol` negotiation, incremental body reads, and flushed writes)

## Run
```sh
go run ./examples/http3-tunnel
```

## Test
Run the built-in Extended `CONNECT` client mode in a second terminal:
```sh
go run ./examples/http3-tunnel -client
```
