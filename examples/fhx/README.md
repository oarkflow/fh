# FHX/1 order import example

This is a runnable request/reply workflow, not an echo server. The client
uploads a CSV order batch. The server validates the rows, aggregates units and
revenue by SKU, and makes a CSV report available as a resumable download.
Revenue is represented in cents to avoid floating point rounding.

## Run it

From the repository root, start the server in one terminal:

```sh
go run ./examples/fhx server
```

In another terminal, upload the included sample and download its report:

```sh
go run ./examples/fhx client
cat orders-summary.csv
```

The report is:

```csv
sku,units,revenue_cents
BOOK-001,3,3897
NOTE-A5,3,1350
PEN-BLUE,7,1393
```

Provide another order batch, choose an output path, or negotiate the compact
binary codec explicitly:

```sh
go run ./examples/fhx client -input ./orders-today.csv -output ./report.csv
go run ./examples/fhx client -codec binary
```

The server stores accepted upload chunks and completed results in
`./.fhx-data`. Use `-data` and `-addr` to change those locations. The file
store recovers after a server restart but is intended for a single server
process/node. A multi-replica deployment needs a shared implementation of
`exchange.Store` and coordination for claiming handler execution.

## What this demonstrates

- A stable exchange ID, resume token, and request fingerprint for the upload.
- Server-side upload checkpoints and replay of identical chunks after a
  transient connection error.
- A deterministic, side-effect-free application handler. FHX can invoke a
  handler again if the process stops before it commits the terminal result.
- A resumable download. The client writes each response chunk to a temporary
  file and renames it into place before acknowledging that checkpoint, then
  assembles the final report.
- JSON as the default wire format and opt-in binary negotiation.

The client retries interrupted operations in the same process with the same
session, preserving the session ID, token, request fingerprint, upload spool,
and download cursor. This example does not persist those client credentials
for recovery after the client process exits. The sample owner is a fixed local
demo identity; production code must bind `ExchangeConfig.Owner` to the stable
authenticated principal and protect the resume token accordingly.

For the protocol lifecycle, limits, error behavior, and integration guidance,
see [the FHX/1 guide](../../docs/fhx.md).
