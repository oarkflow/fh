# HTTP/3 Streaming, Early Hints & Concurrent Upload Example

## Goal
Demonstrates low-latency Server-Sent Events (SSE / AI token streaming), `103 Early Hints` preloading, and concurrent streaming request-body uploads over HTTP/3 without TCP head-of-line blocking between independent streams.

## Features Exercised
- `fh.HTTP3SendEarlyHints` (`103 Early Hints` with `Link` preload header)
- `fh.HTTP3Stream` for flushed `text/event-stream` responses
- `fh.WithStreamRequestBody(true)` + `c.StreamBody(...)` for bounded, non-buffered large uploads (`POST /upload`)
- `app.HTTP3StatsHandler()` (`GET /api/stats`) and `fh.AltSvcMiddleware`

## Run
```sh
go run ./examples/http3-streaming
```

## Test
Run the built-in `fh.HTTP3Client` mode in a second terminal:
```sh
go run ./examples/http3-streaming -client
```
Or with an HTTP/3-enabled `curl`:
```sh
curl --http3-only -k -N https://127.0.0.1:8446/events
curl --http3-only -k -X POST https://127.0.0.1:8446/upload --data-binary 'streamed-payload'
curl --http3-only -k https://127.0.0.1:8446/api/stats
```
