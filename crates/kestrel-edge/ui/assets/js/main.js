// Entry point: owns the page's state, wires events, drives the refresh loop.
//
// This is the only module that holds mutable state or touches both the API and
// the renderers; everything else stays independently readable and testable.

import * as api from "./api.js";
import { byId, showToast } from "./dom.js";
import { applyI18n, toggleLang } from "./i18n.js";
import { filterBalances, renderBalances, renderHistory, renderStatus } from "./render.js";

const REFRESH_INTERVAL_MS = 15000;

/** Last balances fetched, so filtering is instant and needs no round trip. */
let cachedBalances = [];

function currentFilters() {
  return {
    query: byId("searchInput").value,
    onlyNegative: byId("onlyNegativeChk").checked
  };
}

/** Repaints the balances table from cache, applying the live filters. */
function repaintBalances() {
  renderBalances(filterBalances(cachedBalances, currentFilters()));
}

/**
 * Refreshes every region from the node's local API.
 *
 * All three requests go out in parallel: on a Raspberry Pi serving a tablet
 * over local Wi-Fi, serialising them is the difference between a snappy panel
 * and a visible stutter every 15 seconds.
 */
async function refreshAll() {
  try {
    const [status, balances, history] = await Promise.all([
      api.getStatus(),
      api.getBalances(),
      api.getHistory(40)
    ]);

    renderStatus(status);
    cachedBalances = balances;
    repaintBalances();
    renderHistory(history);
  } catch (err) {
    showToast(err.message, true);
  }
}

/** Prefills the movement form with a SKU picked from the balances table. */
function selectSkuForMove(sku) {
  byId("moveSku").value = sku;
  byId("moveQty").focus();
}

async function onMoveSubmit(event) {
  event.preventDefault();
  try {
    const result = await api.recordMove({
      sku: byId("moveSku").value,
      qty: byId("moveQty").value,
      reason: byId("moveReason").value,
      note: byId("moveNote").value,
      noNegative: byId("moveNoNegative").checked
    });

    byId("moveQty").value = "";
    byId("moveNote").value = "";
    showToast(
      `Recorded ${result.event.delta_qty} ${result.event.reason} -> new balance: ${result.new_balance}`
    );
    await refreshAll();
  } catch (err) {
    showToast(err.message, true);
  }
}

async function onItemSubmit(event) {
  event.preventDefault();
  try {
    const item = await api.createItem({
      sku: byId("itemSku").value,
      name: byId("itemName").value,
      unit: byId("itemUnit").value
    });

    byId("itemForm").reset();
    showToast(`Added item ${item.sku} (${item.name})`);
    await refreshAll();
  } catch (err) {
    showToast(err.message, true);
  }
}

function wireEvents() {
  byId("langToggle").addEventListener("click", () => {
    toggleLang();
    applyI18n();
    repaintBalances();
    refreshAll();
  });

  byId("refreshBtn").addEventListener("click", refreshAll);
  byId("searchInput").addEventListener("input", repaintBalances);
  byId("onlyNegativeChk").addEventListener("change", repaintBalances);

  // One delegated listener for every row's Move button: rows are replaced on
  // each refresh, so per-row listeners would have to be re-attached each time.
  byId("balancesBody").addEventListener("click", (event) => {
    const button = event.target.closest("button[data-sku]");
    if (button) {
      selectSkuForMove(button.dataset.sku);
    }
  });

  byId("moveForm").addEventListener("submit", onMoveSubmit);
  byId("itemForm").addEventListener("submit", onItemSubmit);
}

applyI18n();
wireEvents();
refreshAll();
setInterval(refreshAll, REFRESH_INTERVAL_MS);
