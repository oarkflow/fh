# Single-Server HTTP/1.1 + HTTP/2 + HTTP/3 Example

## Goal
Demonstrates running a single `fh.App` TLS server (`ListenTLSContext`) that serves HTTP/1.1, HTTP/2, and HTTP/3 on the same address, advertises HTTP/3 via `Alt-Svc`, and renders an interactive HTML/CSS/JS dashboard alongside REST/JSON endpoints.

## Features Exercised
- `fh.WithEnableHTTP3(true)` and `fh.WithHTTP3Options(...)`
- `fh.AltSvcMiddleware` for HTTP/1.1 and HTTP/2 → HTTP/3 discovery
- Shared `fh.App` routing, middleware, query/path params, cookies, and `POST /echo`

## Run
```sh
go run ./examples/http3
```

Optional flags:
- `-addr 127.0.0.1:8443`: TLS/HTTP3 listen address
- `-http 127.0.0.1:8080`: optional cleartext HTTP/1.1 listener
- `-retry`: require stateless QUIC Retry validation
- `-migration`: enable `PATH_CHALLENGE`-validated connection migration

## Test
Open `https://127.0.0.1:8443/` in a browser or test with `curl`:
```sh
curl --http3-only -k https://127.0.0.1:8443/health
curl --http3-only -k -X POST https://127.0.0.1:8443/echo -d 'hello http3'
```
