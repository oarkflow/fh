# Cross-transport continuity prototype

This package gives an application one owner-scoped, ordered event journal and
lets it expose that journal through HTTP, FHX/1 frames, SSE, WebSocket, and
MIRA. The examples below follow two real workflows: a report that outlives a
browser connection, and field devices that upload telemetry while an operator
dashboard watches the same events.

The transport layer promises **at-least-once delivery**. A consumer resumes
from its last committed cursor, deduplicates by `event_id`, commits its side
effect, then acknowledges the cursor. A transport receipt only means the
message was stored or delivered; it does not commit the consumer's business
side effect.

## Start the example

The standalone example links the pgx `database/sql` driver in its own nested Go
module. The reusable fh package itself still does not import a database driver.
With a local PostgreSQL instance listening on port 5432 and credentials
`postgres:postgres`, start it directly:

```sh
cd examples/continuity
go run .
```

The example defaults to
`postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable`. Override
it with `FH_CONTINUITY_POSTGRES_DSN` for another database. `FH_CONTINUITY_SQL_DRIVER`
can override the default `pgx` driver name.

The process applies the continuity schema and listens on HTTP port 8080, MIRA
TLS bootstrap port 7448, and MIRA UDP port 7447. The example's HTTP owner
resolver returns `local-demo-user`; the MIRA authorizer accepts only the same
certificate identity. For a MIRA client in a separate process, first create a
shared development CA and certificates from the repository root (choose a new
output directory):

```sh
go run ./cmd/mira-dev-certs -out ./examples/continuity/dev-certs -name localhost -client local-demo-user
cd examples/continuity
MIRA_CERT_DIR=./dev-certs go run .
```

Stop the server with **Ctrl+C**. The example handles SIGINT/SIGTERM and gives
open browser streams up to five seconds to close. Ctrl+Z sends SIGTSTP, which
suspends the process without running shutdown; the HTTP and MIRA ports stay
bound until that suspended process is resumed or terminated. If a port is
already occupied, find and terminate that process instead of killing the port:

```sh
lsof -nP -iTCP:8080 -sTCP:LISTEN
kill -TERM <pid>
```

Without `MIRA_CERT_DIR`, the server creates an ephemeral in-memory CA, which is
useful for in-process tests but cannot authenticate an external device client.
Generated development credentials are short-lived test keys, not production
credentials. This is for local demonstration. In a deployed app,
derive the owner from authenticated HTTP middleware and a verified MIRA client
identity. Never accept the owner from a body, event, or query parameter.

Open http://127.0.0.1:8080/continuity-ui/ for the browser workflow. It is a
self-contained HTML/CSS/JavaScript dashboard served from embedded assets, with
no frontend build step or external runtime dependency. Create a session,
publish report events, disconnect, then reconnect to see cursor-based replay.
The browser saves the displayed event history and its cursor together in one
`localStorage` record; a production app should commit business state and cursor
in its durable application database transaction. It closes failed EventSource
instances and reconnects with the committed cursor instead of trusting the
browser's automatic `Last-Event-ID` retry cursor.

The session creation response includes `id`, `created_at`, and `expires_at`.
The owner is intentionally omitted from JSON. A session ID is not a substitute
for authentication: every request is scoped by the authenticated owner.

## Workflow 1: a report job that survives browser reconnects

Imagine an analytics API accepts a report request, a worker runs it for several
minutes, and a browser may lose Wi-Fi or switch from SSE to WebSocket. The
server stores job progress and the final download reference in one session.

### 1. Create the session and queue work

The authenticated API creates a session and stores its ID with the report job
record. The worker should receive both values from the job queue. For a local
walkthrough, create it with curl:

```sh
curl -sS -X POST http://127.0.0.1:8080/continuity
```

Copy the returned `id` into `SESSION_ID`. In a real app, the report request
handler would create the session with the request's authenticated owner and
persist `(report_id, session_id)` in the same application workflow before
returning the job ID to the browser.

### 2. Worker publishes stable, retryable events

The worker uses an event ID that remains the same when retrying a publish.
That makes a timeout safe: if the first request committed but its response was
lost, retrying returns the original cursor. A conflicting reuse of the ID is
rejected.

```sh
curl -sS -X POST http://127.0.0.1:8080/continuity/SESSION_ID/events \
  -H 'Content-Type: application/json' \
  -d '{"v":1,"type":"report.started","event_id":"report-42-started","payload":{"report_id":"42"}}'

curl -sS -X POST http://127.0.0.1:8080/continuity/SESSION_ID/events \
  -H 'Content-Type: application/json' \
  -d '{"v":1,"type":"report.progress","event_id":"report-42-page-1","payload":{"pages_done":1,"pages_total":8}}'

curl -sS -X POST http://127.0.0.1:8080/continuity/SESSION_ID/events \
  -H 'Content-Type: application/json' \
  -d '{"v":1,"type":"report.completed","event_id":"report-42-complete","payload":{"download_url":"https://reports.example/42.csv"}}'
```

Appending the same event again is safe; the server returns its original cursor.
The job worker can publish through HTTP, FHX, WebSocket, or MIRA and the
consumer still sees the same journal.

### 3. Browser follows with SSE and commits before acknowledging

For an initial connection, start from cursor zero:

```sh
curl -N 'http://127.0.0.1:8080/continuity/SESSION_ID/events?after=0'
```

The browser receives SSE records with `id: CURSOR` and JSON envelope data. A
consumer should persist its own cursor only after its application update has
committed. For example, the event handler below expects `applyAndCommit` to
atomically update local report state and `report-checkpoints` in IndexedDB:

```js
const sessionID = "SESSION_ID";
let committed = await loadCursorFromIndexedDB(sessionID) ?? 0;
let source;

function connect() {
  source = new EventSource(
    `/continuity/${sessionID}/events?after=${committed}`
  );
  for (const type of ["report.started", "report.progress", "report.completed"]) {
    source.addEventListener(type, async (message) => {
      const event = JSON.parse(message.data);
      if (event.cursor <= committed) return; // replay after reconnect
      if (event.cursor !== committed + 1) {
        source.close();
        return connect(); // gap: replay from the last committed point
      }
      await applyAndCommit(event); // commit UI state + cursor transactionally
      committed = event.cursor;
      await fetch(`/continuity/${sessionID}/ack`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ consumer: "browser-report-42", cursor: committed })
      });
      if (event.type === "report.completed") source.close();
    });
  }
}
connect();
```

The `Last-Event-ID` header is supported as a transport convenience, but a
browser may remember it as soon as the frame arrives, before application code
commits. For crash-safe work, reconnect from the application's durable cursor
with `?after=` as shown. Acknowledgments advance one event at a time and cannot
skip an event that was not stored or processed in order.

### 4. Switch to WebSocket without losing the report stream

When the page needs bidirectional updates (for example, cancel or change the
report options), it can reconnect over WebSocket with the same committed
cursor. Negotiate `fh-continuity.v1`, send a replay envelope, and publish
commands with stable IDs:

```js
const ws = new WebSocket(
  `ws://${location.host}/continuity/${sessionID}/ws`,
  "fh-continuity.v1"
);
ws.onopen = () => {
  ws.send(JSON.stringify({ v: 1, type: "replay", cursor: committed }));
  ws.send(JSON.stringify({
    v: 1, type: "publish", event_type: "report.cancel",
    event_id: "browser-42-cancel-1", payload: { reason: "user-requested" }
  }));
};
ws.onmessage = async ({ data }) => {
  const event = JSON.parse(data);
  if (event.type === "stored") return; // publish receipt; not a consumer ack
  if (event.type === "error") throw new Error(event.error);
  if (event.cursor <= committed) return;
  await applyAndCommit(event);
  committed = event.cursor;
  ws.send(JSON.stringify({
    v: 1, type: "ack", consumer: "browser-report-42", cursor: committed
  }));
};
```

The WebSocket replay starts strictly after the supplied cursor, so the first
event after reconnect may be a replay of work the browser received but had not
committed before disconnect.

## Workflow 2: field telemetry over MIRA, dashboard over SSE

Imagine a fleet of cold-chain sensors intermittently loses its cellular path.
Each device has a certificate identity, uploads readings over a reliable
MIRA channel, and a monitoring service/dashboard consumes the durable event
journal over HTTP or SSE. Both transports use the same session and PostgreSQL
store, so the dashboard does not depend on the device staying online.

### 1. Provision a device session

An authenticated provisioning API creates one session for the device owner and
stores `(device identity, session ID)` in its device registry. The device
certificate subject must map to that same owner identity. In this demo, create
the session via HTTP and use `local-demo-user`; real deployments should issue
device-specific identities and authorize each identity for its own sessions.

### 2. Device publishes with an idempotency key

Choose an event ID from durable device state, such as `device-17-reading-<boot
id>-<counter>`. Keep it unchanged through reconnect retries. A MIRA client opens
a `ReliableOrdered` channel and sends the same JSON envelope used by HTTP:

```json
{
  "v": 1,
  "type": "publish",
  "event_type": "sensor.reading",
  "session_id": "SESSION_ID",
  "event_id": "device-17-reading-boot-a91f-1042",
  "payload": {"temperature_c": 3.8, "battery_pct": 74}
}
```

The server commits the append before acknowledging the MIRA message with
`AckStored`, then returns a `stored` envelope with the durable cursor. The
device can discard its local outbox item after that storage receipt. If it
crashes before receiving the receipt, it retries the same `event_id`; the
server deduplicates it. `AckStored` does not mean an operator or downstream
consumer processed the reading.

With the server running and a session created above, publish an actual device
reading from a second terminal:

```sh
cd examples/continuity
go run ./device \
  -session SESSION_ID \
  -event-id device-17-reading-boot-a91f-1042 \
  -temperature 3.8 \
  -battery 74
```

The sample client loads `dev-certs/client.pem`, `client.key`, and `root.pem`,
opens a `ReliableOrdered` MIRA channel, and waits for both `AckStored` and the
application `stored` response with the assigned cursor. Pass the same event ID
again to safely retry a reading. The generated certificate identity and demo
authorizer both use `local-demo-user`; production systems should authorize
device-specific identities against their own session owner mappings.

### 3. Dashboard consumes independently and resumes after a network drop

The operator dashboard subscribes to the same session via SSE:

```sh
curl -N 'http://127.0.0.1:8080/continuity/SESSION_ID/events?after=0'
```

After validating a reading, the monitoring service writes it to its readings
table and stores its own checkpoint in the same local database transaction.
Only then it acknowledges that cursor:

```sh
curl -sS -X POST http://127.0.0.1:8080/continuity/SESSION_ID/ack \
  -H 'Content-Type: application/json' \
  -d '{"consumer":"cold-chain-monitor-v1","cursor":1}'
```

If the monitor crashes between applying a reading and sending the ack, it
replays the event. Its unique key on `event_id` makes the side effect
idempotent; after confirming the effect is present, it acknowledges the
cursor. Multiple independent consumers use different consumer names and
checkpoints.

## FHX/1 framing

`POST /continuity/SESSION_ID/fhx` accepts one FHX/1 `DATA` frame containing a
continuity envelope. Set the frame `id` to the session ID. The successful
response is an `ACCEPT` frame with the stored event cursor as its checkpoint.
`GET` on the same route streams up to 256 `DATA` frames after `FH-After` (or
`?after=`), followed by `END`. This adapter is separate from `App.Exchange`;
existing FHX/1 request/reply behavior is unchanged.

## Store and operational boundaries

`PostgresStore` uses only `database/sql`; the embedding application supplies
the PostgreSQL driver. All transports share its rows, so events are visible
across processes. The in-memory store is intended for tests and local
prototyping only. Payloads are JSON and limited to 1 MiB; session IDs, owners,
consumers, and event IDs are bounded. Expired sessions are rejected.

The application owns authorization, the relationship between a job/device and
its session, durable consumer side effects, and retention policy. Event
appends deduplicate `(owner, session, event_id)` if type and payload match;
conflicting content is rejected. PostgreSQL assigns ordered cursors in a
transaction. There is no exactly-once claim: use idempotent side effects and
acknowledge only after those effects commit.
