# HTTP/3 Mobile & Edge Migration Gateway Example

## Goal
Demonstrates an edge/mobile API gateway that protects against address spoofing with stateless QUIC `Retry`, issues `NEW_TOKEN` for Retry-free reconnects, survives client IP/network changes via `PATH_CHALLENGE`-validated connection migration, and exposes live HTTP/3 server metrics.

## Features Exercised
- `RequireRetry: true` and `MaxHandshakesPerIPPerSecond` rate limiting
- `EnableActiveMigration: true` for seamless Wi-Fi ↔ cellular migration
- `app.HTTP3StatsHandler()` (`GET /debug/http3`) for active connection, handshake, Retry, and queue observability
- `fh.NewHTTP3Client` with `EnableActiveMigration: true` and HTTP/2 fallback (`EnableFallback: true`)

## Run
```sh
go run ./examples/http3-migration
```

## Test
If your system `curl` does not include HTTP/3 support, use the built-in `fh.HTTP3Client` mode in a second terminal:
```sh
go run ./examples/http3-migration -client
```
Or with an HTTP/3-enabled `curl`:
```sh
curl --http3-only -k https://127.0.0.1:8444/session
curl --http3-only -k https://127.0.0.1:8444/debug/http3
```
