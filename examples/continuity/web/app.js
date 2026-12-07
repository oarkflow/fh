(() => {
  "use strict";

  const byID = (id) => document.getElementById(id);
  const sessionInput = byID("session-id");
  const notice = byID("notice");
  const sessionState = byID("session-state");
  const connectionLabel = byID("connection-label");
  const pulse = document.querySelector(".pulse");
  const eventList = byID("event-list");
  const emptyState = byID("empty-state");
  const consumer = "browser-demo";
  const eventNames = ["report.started", "report.progress", "report.completed", "report.cancel", "sensor.reading"];
  const sessionActions = ["connect-sse", "connect-ws", "publish-start", "publish-progress", "publish-complete"];

  let source = null;
  let socket = null;
  let transport = "";
  let committedCursor = 0;
  let acknowledgedCursor = 0;
  let processedEvents = [];
  let processing = Promise.resolve();
  let eventCount = 0;
  let validationSequence = 0;

  function announce(message, isError = false) {
    notice.textContent = message;
    notice.classList.toggle("error", isError);
  }

  function stateKey(sessionID) { return `fh-continuity:${sessionID}:state`; }

  function loadState(sessionID) {
    try {
      const state = JSON.parse(localStorage.getItem(stateKey(sessionID)) || "{}");
      const cursor = Number(state.cursor || 0);
      const acknowledged = Number(state.acknowledged || 0);
      return {
        cursor: Number.isSafeInteger(cursor) && cursor >= 0 ? cursor : 0,
        acknowledged: Number.isSafeInteger(acknowledged) && acknowledged >= 0 ? acknowledged : 0,
        events: Array.isArray(state.events) ? state.events.slice(-100) : []
      };
    } catch { return { cursor: 0, acknowledged: 0, events: [] }; }
  }

  function saveState() {
    const sessionID = currentSession();
    if (!sessionID) return;
    localStorage.setItem(stateKey(sessionID), JSON.stringify({
      cursor: committedCursor,
      acknowledged: acknowledgedCursor,
      events: processedEvents.slice(-100)
    }));
  }

  function setTransport(value, connected) {
    transport = value;
    byID("transport-value").textContent = value || "—";
    connectionLabel.textContent = connected ? `Connected over ${value}` : (value ? `Disconnected from ${value}` : "Not connected");
    pulse.classList.toggle("live", connected);
    byID("disconnect").disabled = !connected;
  }

  function currentSession() { return sessionInput.value.trim(); }

  function setSessionActions(enabled) {
    for (const id of sessionActions) byID(id).disabled = !enabled;
  }

  async function validateSession(sessionID) {
    const response = await fetch(`/continuity/${encodeURIComponent(sessionID)}`);
    if (response.status === 404) {
      throw Object.assign(new Error("Session not found or expired. Create a new session or enter its actual session ID."), { status: 404 });
    }
    if (!response.ok) {
      throw Object.assign(new Error(`Could not validate session (${response.status}).`), { status: response.status });
    }
    return response.json();
  }

  async function restoreSession(sessionID) {
    const sequence = ++validationSequence;
    closeTransport();
    setSessionActions(false);
    if (!sessionID) {
      sessionState.textContent = "No session";
      sessionState.classList.remove("active");
      announce("Create a new session or enter an existing session ID.");
      return;
    }
    sessionState.textContent = "Checking…";
    sessionState.classList.remove("active");
    announce("Checking that session ID with the server…");
    try {
      await validateSession(sessionID);
      if (sequence !== validationSequence || currentSession() !== sessionID) return;
      showSession(sessionID);
      announce("Existing session loaded. Reconnect to replay its report events.");
    } catch (error) {
      if (sequence !== validationSequence || currentSession() !== sessionID) return;
      sessionState.textContent = error.status === 404 ? "Not found" : "Unavailable";
      announce(error.message, true);
    }
  }

  function showSession(sessionID) {
    sessionInput.value = sessionID;
    const state = loadState(sessionID);
    committedCursor = state.cursor;
    acknowledgedCursor = state.acknowledged;
    processedEvents = state.events;
    eventList.replaceChildren();
    eventCount = 0;
    for (const event of processedEvents) renderEvent(event);
    updateCount();
    emptyState.hidden = processedEvents.length > 0;
    byID("cursor-value").textContent = String(committedCursor);
    byID("replay-value").textContent = String(committedCursor);
    sessionState.textContent = "Ready";
    sessionState.classList.add("active");
    setSessionActions(true);
  }

  async function createSession() {
    validationSequence++;
    closeTransport();
    announce("Creating an owner-scoped session…");
    try {
      const response = await fetch("/continuity", { method: "POST", headers: { "Content-Type": "application/json" }, body: "{}" });
      if (!response.ok) throw new Error(`Session creation failed (${response.status})`);
      const session = await response.json();
      showSession(session.id);
      emptyState.hidden = true;
      announce(`Session created. Events are scoped to this demo owner until ${new Date(session.expires_at).toLocaleString()}.`);
      connectSSE();
    } catch (error) {
      announce(error.message, true);
    }
  }

  function closeTransport() {
    if (source) source.close();
    if (socket) socket.close();
    source = null;
    socket = null;
    setTransport("", false);
  }

  async function connectSSE() {
    const sessionID = currentSession();
    if (!sessionID) return announce("Create or enter a session ID first.", true);
    closeTransport();
    try {
      await validateSession(sessionID);
    } catch (error) {
      announce(error.message, true);
      return;
    }
    if (currentSession() !== sessionID) return;
    byID("replay-value").textContent = String(committedCursor);
    const url = `/continuity/${encodeURIComponent(sessionID)}/events?after=${committedCursor}`;
    const stream = new EventSource(url);
    source = stream;
    setTransport("SSE", false);
    stream.onopen = () => {
      setTransport("SSE", true);
      void flushAcknowledgments(sessionID);
    };
    stream.onerror = async () => {
      if (source === stream) {
        // Close EventSource before its built-in reconnect can send a
        // Last-Event-ID that is newer than our committed application cursor.
        stream.close();
        source = null;
        try {
          await validateSession(sessionID);
        } catch (error) {
          if (error.status === 404) {
            setTransport("SSE", false);
            announce(error.message, true);
            return;
          }
        }
        connectionLabel.textContent = "SSE reconnecting…";
        pulse.classList.remove("live");
        window.setTimeout(() => {
          if (!source && !socket && currentSession() === sessionID) connectSSE();
        }, 1000);
      }
    };
    for (const name of eventNames) {
      stream.addEventListener(name, (message) => enqueue(message.data, sessionID));
    }
    stream.onmessage = (message) => enqueue(message.data, sessionID);
    announce(`Following after cursor ${committedCursor}. Reconnects resume from the saved application cursor.`);
  }

  async function connectWebSocket() {
    const sessionID = currentSession();
    if (!sessionID) return announce("Create or enter a session ID first.", true);
    closeTransport();
    try {
      await validateSession(sessionID);
    } catch (error) {
      announce(error.message, true);
      return;
    }
    if (currentSession() !== sessionID) return;
    const scheme = location.protocol === "https:" ? "wss:" : "ws:";
    const ws = new WebSocket(`${scheme}//${location.host}/continuity/${encodeURIComponent(sessionID)}/ws`, "fh-continuity.v1");
    socket = ws;
    setTransport("WebSocket", false);
    ws.onopen = () => {
      setTransport("WebSocket", true);
      ws.send(JSON.stringify({ v: 1, type: "replay", cursor: committedCursor }));
      void flushAcknowledgments(sessionID);
      announce(`WebSocket replaying after committed cursor ${committedCursor}.`);
    };
    ws.onmessage = (message) => {
      let envelope;
      try { envelope = JSON.parse(message.data); }
      catch { announce("Server sent malformed JSON.", true); return; }
      if (envelope.type === "stored") {
        announce(`Publish stored at cursor ${envelope.cursor}.`);
      } else if (envelope.type === "acked") {
        // The consumer checkpoint is also persisted locally after each ack.
      } else if (envelope.type === "error") {
        announce(`Transport error: ${envelope.error}`, true);
      } else {
        enqueue(message.data, sessionID);
      }
    };
    ws.onclose = () => { if (socket === ws) setTransport("WebSocket", false); };
    ws.onerror = () => announce("WebSocket connection failed. Check that the server is running.", true);
  }

  function enqueue(raw, sessionID = currentSession()) {
    if (!sessionID) {
      announce("Cannot process an event without an active session. Reconnect to the session first.", true);
      return;
    }
    processing = processing.then(async () => {
      let event;
      try { event = JSON.parse(raw); }
      catch { announce("Received an invalid event envelope.", true); return; }
      if (!event || event.v !== 1 || !Number.isSafeInteger(event.cursor)) {
        announce("Received an unsupported event envelope.", true);
        return;
      }
      if (event.cursor <= committedCursor) return; // replay after an interrupted commit
      if (event.cursor !== committedCursor + 1) {
        announce(`Cursor gap: expected ${committedCursor + 1}, received ${event.cursor}. Replaying from the committed point.`, true);
        if (transport === "SSE") connectSSE();
        else if (transport === "WebSocket") connectWebSocket();
        return;
      }

      // This demo's "effect" is rendering the event. Save the cursor only
      // after rendering; a production consumer would commit its real state
      // and cursor together in IndexedDB or its application database.
      renderEvent(event);
      committedCursor = event.cursor;
      processedEvents.push(event);
      saveState();
      byID("cursor-value").textContent = String(committedCursor);
      byID("replay-value").textContent = String(committedCursor);
      await flushAcknowledgments(sessionID);
    }).catch((error) => announce(error.message || "Event processing failed.", true));
  }

  async function flushAcknowledgments(sessionID) {
    while (acknowledgedCursor < committedCursor) {
      const next = acknowledgedCursor + 1;
      try {
        const response = await fetch(`/continuity/${encodeURIComponent(sessionID)}/ack`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ consumer, cursor: next })
        });
        if (!response.ok) throw new Error(`Acknowledgment ${next} failed (${response.status})`);
        acknowledgedCursor = next;
        saveState();
        if (socket && socket.readyState === WebSocket.OPEN) {
          socket.send(JSON.stringify({ v: 1, type: "ack", consumer, cursor: next }));
        }
      } catch (error) {
        announce(`${error.message}; the event is committed locally and the ack will retry on the next event.`, true);
        window.setTimeout(() => { void flushAcknowledgments(sessionID); }, 3000);
        return;
      }
    }
    announce(`Processed through cursor ${committedCursor} and acknowledged.`);
  }

  function renderEvent(event) {
    emptyState.hidden = true;
    const row = document.createElement("li");
    row.className = "event";
    const cursor = document.createElement("span");
    cursor.className = "event-cursor";
    cursor.textContent = `#${event.cursor}`;
    const content = document.createElement("div");
    const title = document.createElement("p");
    title.className = "event-title";
    title.textContent = event.type;
    const detail = document.createElement("p");
    detail.className = "event-detail";
    detail.textContent = `${event.event_id} · ${JSON.stringify(event.payload ?? {})}`;
    content.append(title, detail);
    const time = document.createElement("time");
    time.className = "event-time";
    time.dateTime = new Date().toISOString();
    time.textContent = new Date().toLocaleTimeString();
    row.append(cursor, content, time);
    eventList.prepend(row);
    eventCount += 1;
    updateCount();
  }

  function updateCount() { byID("event-count").textContent = `${eventCount} event${eventCount === 1 ? "" : "s"}`; }

  async function publishEvent(type, suffix, payload) {
    const sessionID = currentSession();
    if (!sessionID) return announce("Create a session first.", true);
    if (transport === "WebSocket" && socket?.readyState === WebSocket.OPEN) {
      publishOverSocket(type, suffix, payload);
      return;
    }
    const envelope = { v: 1, type, event_id: `${sessionID}-${suffix}`, payload };
    try {
      const response = await fetch(`/continuity/${encodeURIComponent(sessionID)}/events`, {
        method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(envelope)
      });
      if (response.status === 404) throw new Error("Session not found or expired. Create a new session or enter its actual session ID.");
      if (!response.ok) throw new Error(`Publish failed (${response.status}): ${await response.text()}`);
      const event = await response.json();
      announce(`${type} stored at cursor ${event.cursor}.`);
    } catch (error) { announce(error.message, true); }
  }

  function publishOverSocket(type, suffix, payload) {
    if (!socket || socket.readyState !== WebSocket.OPEN) return announce("Connect over WebSocket before publishing that way.", true);
    socket.send(JSON.stringify({
      v: 1, type: "publish", event_type: type,
      event_id: `${currentSession()}-${suffix}`, payload
    }));
  }

  byID("create-session").addEventListener("click", createSession);
  byID("connect-sse").addEventListener("click", connectSSE);
  byID("connect-ws").addEventListener("click", connectWebSocket);
  byID("disconnect").addEventListener("click", () => { closeTransport(); announce("Disconnected. Your committed cursor is saved; reconnect to replay safely."); });
  byID("publish-start").addEventListener("click", () => publishEvent("report.started", "started", { report_id: "report-42", format: "csv" }));
  byID("publish-progress").addEventListener("click", () => publishEvent("report.progress", `page-${Date.now()}`, { pages_done: 4, pages_total: 8, percent: 50 }));
  byID("publish-complete").addEventListener("click", () => publishEvent("report.completed", "complete", { report_id: "report-42", download_url: "https://reports.example/report-42.csv" }));

  sessionInput.addEventListener("change", () => { void restoreSession(currentSession()); });
})();
