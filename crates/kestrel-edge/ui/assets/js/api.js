// The edge node's local HTTP API.
//
// Every endpoint `kestrel-edge` serves is named here exactly once, so a route
// renamed in `src/web.rs` has a single place to be updated on this side.

const ENDPOINTS = {
  status: "/api/edge/status",
  balances: "/api/edge/balances",
  history: "/api/edge/history",
  items: "/api/edge/items",
  move: "/api/edge/move"
};

/**
 * Performs a request and unwraps the JSON body.
 *
 * The Hub and the edge both report failures as `{"error": "..."}`, so the
 * server's own message is surfaced to the operator rather than a bare status
 * code -- in the field, "SKU already exists" is actionable and "HTTP 400" is not.
 */
async function fetchJson(url, opts) {
  const res = await fetch(url, opts);
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.error || `HTTP ${res.status}`);
  }
  return data;
}

function postJson(url, body) {
  return fetchJson(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body)
  });
}

/** Node identity, pending-event count and last push/pull timestamps. */
export function getStatus() {
  return fetchJson(ENDPOINTS.status);
}

/** Current balance per SKU, derived from the immutable event ledger. */
export function getBalances() {
  return fetchJson(ENDPOINTS.balances);
}

/** The most recent ledger events, newest first. */
export function getHistory(limit = 40) {
  return fetchJson(`${ENDPOINTS.history}?limit=${encodeURIComponent(limit)}`);
}

/** Registers a new catalog SKU locally, with no network required. */
export function createItem({ sku, name, unit }) {
  return postJson(ENDPOINTS.items, { sku, name, unit });
}

/** Appends an immutable stock event (`delta_qty` positive or negative). */
export function recordMove({ sku, qty, reason, note, noNegative }) {
  return postJson(ENDPOINTS.move, {
    sku,
    qty,
    reason,
    note: note || null,
    no_negative: noNegative
  });
}
