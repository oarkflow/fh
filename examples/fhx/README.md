# FHX/1: separate server and client example

This example uploads an order CSV, calculates a per-SKU summary on the server,
and downloads the summary as a CSV file. It shows how an application uses an
FHX exchange for a request and its response, including recovery from a broken
connection.

## Run the example

Run these commands from the repository root. Start the server in one terminal:

```sh
go run ./examples/fhx/server
```

The server prints that it is listening at
`http://127.0.0.1:8080/exchange/orders`. In a second terminal, run the client:

```sh
go run ./examples/fhx/client
```

The client uploads `examples/fhx/orders.csv`, asks the server to run the
`summarize-orders` operation, and saves the response as
`orders-summary.csv`. Inspect the result:

```sh
cat orders-summary.csv
```

Expected contents:

```csv
sku,units,revenue_cents
BOOK-001,3,3897
NOTE-A5,3,1350
PEN-BLUE,7,1393
```

The sample uses integer cents for money. Try a different CSV, output path, or
the compact binary codec:

```sh
go run ./examples/fhx/client -input ./orders-today.csv -output ./report.csv
go run ./examples/fhx/client -codec binary
```

## What happened

1. The client created an exchange ID and a private resume token, then spooled
   and fingerprinted the CSV so it could replay the same upload if needed.
2. It sent the CSV in numbered chunks. The server saved each accepted chunk
   and acknowledged its upload checkpoint.
3. Once the upload was complete, the server called the application handler in
   `server/main.go`. That handler validated the CSV and calculated totals.
4. The server stored the report as the exchange response. The client fetched
   numbered response chunks and saved each chunk before advancing its local
   checkpoint.
5. The client assembled those chunks into `orders-summary.csv`.

If a connection fails while the client is running, it reconnects using the
same exchange ID and token. The server recognizes already accepted chunks, so
the client can continue. The delivery guarantee is at least once: application
handlers with side effects must be idempotent or coordinate those effects
with durable application storage. This demo's handler only calculates a
report, so rerunning it is safe.

## How to use FHX in your application

On the server, register an opt-in exchange route. Your handler defines the
application operation; FHX handles exchange IDs, upload chunks, checkpoints,
and replayable response chunks:

```go
app.Exchange("/api/import", fh.ExchangeConfig{
    Store: store,
    Owner: func(c fh.Ctx) string {
        principal, ok := fh.PrincipalFrom(c)
        if !ok { return "" }
        return principal.Type + ":" + principal.ID
    },
}, func(ctx context.Context, operation string, upload io.Reader, response io.Writer) error {
    if operation != "import-orders" { return errors.New("unknown operation") }
    return importOrders(ctx, upload, response)
})
```

The owner must come from your authentication layer. The example server uses a
fixed local demo owner, which is not suitable for a public deployment. The
included file store survives a server restart on one node; multi-node systems
need a shared `exchange.Store` implementation and coordination for handler
execution.

On the client, create one session for the complete request, upload it, then
process response chunks. Return `nil` from the callback only after the chunk's
effect is committed; the returned cursor is the last successfully processed
chunk:

```go
client := exchange.NewClient("https://api.example.com/api/import", nil)
session, err := client.NewSessionFromReader("import-orders", input, 8<<20)
if err != nil { return err }
defer session.Close()

if err := session.Upload(ctx); err != nil { return err }
cursor, err := session.Download(ctx, 0, func(ctx context.Context, chunk []byte) error {
    return saveAndCommitChunk(ctx, chunk)
})
```

Keep the session ID and token for retries. This example retries within one
client process; persisting credentials and upload source state for recovery
after the client exits is an application concern. See
[the FHX/1 guide](../../docs/fhx.md) for the wire contract, limits, store
behavior, errors, and deployment details.
