// Pure rendering: each function takes server data and paints one region.
//
// None of these touch the network or hold state, so they can be re-run on a
// language switch or a filter change without refetching anything.

import { byId, escapeHtml } from "./dom.js";
import { t } from "./i18n.js";

const EMPTY_ROW_COLSPAN = 6;

function emptyRow(messageKey) {
  return `<tr><td colspan="${EMPTY_ROW_COLSPAN}" style="color: var(--muted)">${escapeHtml(
    t(messageKey)
  )}</td></tr>`;
}

/** Paints the header cards: identity, pending events, catalog size, alerts. */
export function renderStatus(status) {
  byId("statNodeId").textContent = status.node_id;
  byId("statPubKey").textContent = `Ed25519: ${status.ed25519_public_key.slice(0, 16)}...`;
  byId("statPending").textContent = status.pending_events;
  byId("statItems").textContent = status.total_items;
  byId("statNegative").textContent = status.negative_items;
  byId("statLastPush").textContent = `Last push: ${status.last_push_at || "never"}`;
  byId("statLastPull").textContent = `Last pull: ${status.last_pull_server_time || "never"}`;
  byId("negativeCard").classList.toggle("alert", status.negative_items > 0);
}

/** Applies the search term and the negative-only toggle to a balance list. */
export function filterBalances(balances, { query, onlyNegative }) {
  const needle = query.trim().toLowerCase();
  return balances.filter((row) => {
    if (onlyNegative && !row.is_negative) return false;
    if (!needle) return true;
    return (
      row.sku.toLowerCase().includes(needle) || row.name.toLowerCase().includes(needle)
    );
  });
}

/**
 * Paints the balances table.
 *
 * The per-row action carries its SKU in `data-sku` and is handled by a single
 * delegated listener in `main.js`. It deliberately does not use an inline
 * `onclick`: that would both re-open an HTML-attribute injection path and fail
 * outright here, since inline handlers cannot see ES module scope.
 */
export function renderBalances(balances) {
  const tbody = byId("balancesBody");

  if (balances.length === 0) {
    tbody.innerHTML = emptyRow("emptyBalances");
    return;
  }

  tbody.innerHTML = balances
    .map((b) => {
      const balance = b.is_negative
        ? `<span class="badge badge-neg">${escapeHtml(b.balance)}</span>`
        : `<strong>${escapeHtml(b.balance)}</strong>`;
      const pending =
        b.unsynced_events > 0
          ? `<span class="badge badge-pending">${escapeHtml(b.unsynced_events)}</span>`
          : `<span class="badge badge-ok">0</span>`;

      return `
        <tr>
          <td class="mono">${escapeHtml(b.sku)}</td>
          <td>${escapeHtml(b.name)}</td>
          <td class="num">${balance}</td>
          <td>${escapeHtml(b.unit)}</td>
          <td class="num">${pending}</td>
          <td>
            <button type="button" class="btn btn-secondary btn-small"
                    data-sku="${escapeHtml(b.sku)}">
              ${escapeHtml(t("btnMove"))}
            </button>
          </td>
        </tr>`;
    })
    .join("");
}

/** Paints the immutable ledger tail, flagging each event's sync state. */
export function renderHistory(history) {
  const tbody = byId("historyBody");

  if (history.length === 0) {
    tbody.innerHTML = emptyRow("emptyHistory");
    return;
  }

  tbody.innerHTML = history
    .map((ev) => {
      const state = ev.synced
        ? `<span class="badge badge-ok">${escapeHtml(t("stateSynced"))}</span>`
        : `<span class="badge badge-pending">${escapeHtml(t("statePending"))}</span>`;
      const timestamp = String(ev.created_at).replace("T", " ").slice(0, 19);

      return `
        <tr>
          <td class="mono">${escapeHtml(timestamp)}</td>
          <td class="mono">${escapeHtml(ev.sku)}</td>
          <td class="num mono">${escapeHtml(ev.delta_qty)}</td>
          <td class="mono">${escapeHtml(ev.reason)}</td>
          <td>${state}</td>
          <td>${escapeHtml(ev.note || "—")}</td>
        </tr>`;
    })
    .join("");
}
