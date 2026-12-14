let eventSource = null;

const subKeyInput = document.getElementById("subKey");
const subModeSelect = document.getElementById("subMode");
const connectBtn = document.getElementById("connectBtn");
const disconnectBtn = document.getElementById("disconnectBtn");
const connStatus = document.getElementById("connStatus");
const eventLog = document.getElementById("eventLog");
const showHeartbeats = document.getElementById("showHeartbeats");
const publishForm = document.getElementById("publishForm");
const publishFeedback = document.getElementById("publishFeedback");
const collectionBody = document.getElementById("collectionBody");
const continuousBadge = document.getElementById("continuousBadge");

const KNOWN_EVENTS = [
  "CONNECTED",
  "SNAPSHOT",
  "CUSTOM_SNAPSHOT",
  "HEARTBEAT",
  "METRIC_TICK",
  "ORDER_UPDATED",
  "COMPLETED"
];

function setStatus(label, cls) {
  connStatus.textContent = label;
  connStatus.className = `badge ${cls}`;
}

function endpointFor(mode, key) {
  const encoded = encodeURIComponent(key);
  switch (mode) {
    case "sync": return `/api/sse/subscribe/${encoded}`;
    case "sync-custom": return `/api/sse/subscribe/${encoded}/custom-snapshot`;
    case "async": return `/api/sse/subscribe-async/${encoded}`;
    case "async-custom": return `/api/sse/subscribe-async/${encoded}/custom-snapshot`;
    case "all": return "/api/sse/subscribe-all";
    case "all-async": return "/api/sse/subscribe-all-async";
    default: return `/api/sse/subscribe/${encoded}`;
  }
}

function badgeClass(eventName) {
  if (eventName === "HEARTBEAT") return "badge-heartbeat";
  if (eventName === "SNAPSHOT" || eventName === "CUSTOM_SNAPSHOT") return "badge-snapshot";
  if (eventName === "CONNECTED") return "badge-open";
  return "badge-event";
}

function appendEvent(name, evt) {
  if (name === "HEARTBEAT" && !showHeartbeats.checked) {
    return;
  }
  const item = document.createElement("div");
  item.className = "event-item";

  let formatted = evt.data;
  try {
    formatted = JSON.stringify(JSON.parse(evt.data), null, 2);
  } catch {
    // keep raw string
  }

  const meta = document.createElement("div");
  meta.className = "event-meta";
  meta.innerHTML = `
    <span class="badge ${badgeClass(name)}">${name}</span>
    <span>id: <code>${evt.lastEventId || "-"}</code></span>
    <span style="color:#94a3b8">${new Date().toLocaleTimeString()}</span>
  `;

  const pre = document.createElement("pre");
  pre.className = "event-data";
  pre.textContent = formatted;

  item.appendChild(meta);
  item.appendChild(pre);
  eventLog.prepend(item);

  while (eventLog.children.length > 100) {
    eventLog.removeChild(eventLog.lastChild);
  }
  if (name !== "HEARTBEAT" && name !== "CONNECTED") {
    refreshCollection();
  }
  refreshStats();
}

function attachEventListeners(source) {
  const seen = new Set();
  const register = (name) => {
    if (seen.has(name)) return;
    seen.add(name);
    source.addEventListener(name, (e) => appendEvent(name, e));
  };
  KNOWN_EVENTS.forEach(register);
  const customPubEvent = document.getElementById("pubEvent").value.trim();
  if (customPubEvent) register(customPubEvent);
  source.onmessage = (e) => appendEvent("message", e);
}

function disconnect() {
  if (eventSource) {
    eventSource.close();
    eventSource = null;
  }
  setStatus("DISCONNECTED", "badge-idle");
  connectBtn.disabled = false;
  disconnectBtn.disabled = true;
  refreshStats();
}

function connect() {
  disconnect();
  const key = subKeyInput.value.trim() || "live-feed";
  const url = endpointFor(subModeSelect.value, key);

  eventSource = new EventSource(url);
  setStatus("CONNECTING", "badge-idle");
  connectBtn.disabled = true;
  disconnectBtn.disabled = false;

  attachEventListeners(eventSource);
  eventSource.onopen = () => {
    setStatus("CONNECTED", "badge-open");
    refreshStats();
  };
  eventSource.onerror = () => {
    if (eventSource && eventSource.readyState === EventSource.CLOSED) {
      setStatus("CLOSED", "badge-error");
      connectBtn.disabled = false;
      disconnectBtn.disabled = true;
    } else {
      setStatus("RECONNECTING", "badge-error");
    }
    refreshStats();
  };
}

async function refreshStats() {
  try {
    const key = encodeURIComponent(subKeyInput.value.trim() || "live-feed");
    const res = await fetch(`/api/sse/stats?key=${key}`);
    if (!res.ok) return;
    const stats = await res.json();
    document.getElementById("keySubs").textContent = stats.keySubscribers;
    document.getElementById("allSubs").textContent = stats.wildcardSubscribers;
    document.getElementById("totalSubs").textContent = stats.totalSubscribers;
  } catch {
    // ignore transient poll error
  }
}

async function refreshCollection() {
  try {
    const res = await fetch("/api/collection");
    if (!res.ok) return;
    const items = await res.json();
    collectionBody.innerHTML = "";
    items.forEach((item) => {
      const tr = document.createElement("tr");
      tr.innerHTML = `
        <td>${item.sequence}</td>
        <td><code>${item.streamKey}</code></td>
        <td>${item.eventName}</td>
        <td>${item.status}</td>
        <td>${item.terminal}</td>
        <td>${item.updatedAt || ""}</td>
        <td><code>${JSON.stringify(item.payload || {})}</code></td>
      `;
      collectionBody.appendChild(tr);
    });
  } catch {
    // ignore if db unavailable
  }
}

async function refreshContinuousStatus() {
  try {
    const res = await fetch("/api/continuous");
    if (!res.ok) return;
    const state = await res.json();
    continuousBadge.textContent = state.enabled ? `RUNNING (${state.targetKey})` : "PAUSED";
    continuousBadge.className = `badge ${state.enabled ? "badge-open" : "badge-idle"}`;
  } catch {
    // ignore
  }
}

async function setContinuous(enabled) {
  const key = encodeURIComponent(subKeyInput.value.trim() || "live-feed");
  await fetch(`/api/continuous?enabled=${enabled}&key=${key}`, { method: "POST" });
  refreshContinuousStatus();
}

publishForm.addEventListener("submit", async (e) => {
  e.preventDefault();
  const mode = e.submitter?.dataset?.mode || "sync";
  const endpoint = mode === "async" ? "/api/sse/publish-async" : "/api/sse/publish";

  let parsedPayload = {};
  try {
    parsedPayload = JSON.parse(document.getElementById("pubPayload").value || "{}");
  } catch {
    publishFeedback.textContent = "Invalid JSON payload.";
    return;
  }

  const body = {
    key: document.getElementById("pubKey").value.trim(),
    eventName: document.getElementById("pubEvent").value.trim(),
    eventId: document.getElementById("pubId").value.trim() || null,
    status: document.getElementById("pubStatus").value.trim(),
    payload: parsedPayload,
    terminal: document.getElementById("pubTerminal").checked
  };

  if (eventSource && body.eventName) {
    eventSource.addEventListener(body.eventName, (evt) => appendEvent(body.eventName, evt));
  }

  const res = await fetch(endpoint, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body)
  });

  if (res.ok) {
    const saved = await res.json();
    publishFeedback.textContent = `Published (${mode}) seq=${saved.sequence} to "${saved.streamKey}".`;
    refreshCollection();
  } else {
    publishFeedback.textContent = `Publish failed (${res.status}).`;
  }
});

connectBtn.addEventListener("click", connect);
disconnectBtn.addEventListener("click", disconnect);
document.getElementById("clearEventsBtn").addEventListener("click", () => {
  eventLog.innerHTML = "";
});
document.getElementById("refreshCollectionBtn").addEventListener("click", refreshCollection);
document.getElementById("continuousStartBtn").addEventListener("click", () => setContinuous(true));
document.getElementById("continuousStopBtn").addEventListener("click", () => setContinuous(false));

refreshStats();
refreshCollection();
refreshContinuousStatus();
setInterval(refreshStats, 3000);
