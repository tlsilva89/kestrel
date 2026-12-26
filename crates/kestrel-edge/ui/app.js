const I18N = {
  en: {
    subtitle: "Offline-First Field Logistics Node",
    downloadBatch: "Export Signed USB Batch",
    refresh: "Refresh",
    nodeId: "Node ID",
    pendingSync: "Pending Sync Events",
    catalogItems: "Catalog SKUs",
    negativeAlerts: "Negative Stock Alerts",
    walMode: "SQLite WAL + synchronous=FULL",
    stockBalances: "Inventory Balances",
    searchPlaceholder: "Search SKU or name...",
    onlyNegative: "Negative only",
    colName: "Name",
    colBalance: "Balance",
    colUnit: "Unit",
    colPending: "Pending",
    colAction: "Action",
    recordMove: "Record Stock Movement",
    qtyLabel: "Delta Qty",
    reasonLabel: "Reason",
    noteLabel: "Field Note (UTF-8 / Ukrainian)",
    strictNoNeg: "Block if balance drops below zero",
    submitMove: "Record Immutable Event",
    addItem: "Register New SKU Offline",
    itemNameLabel: "Name (EN / Ukrainian)",
    unitLabel: "Unit",
    submitItem: "Add Catalog Item",
    recentEvents: "Recent Immutable Ledger Events",
    colTime: "Timestamp (UTC)",
    colDelta: "Delta",
    colReason: "Reason",
    colState: "Sync State",
    colNote: "Note",
    btnMove: "Move",
    stateSynced: "synced",
    statePending: "pending",
    emptyBalances: "No items registered yet.",
    emptyHistory: "No stock events recorded yet."
  },
  ua: {
    subtitle: "Автономний польовий вузол логістики",
    downloadBatch: "Експорт підписаного USB-пакета",
    refresh: "Оновити",
    nodeId: "ID Вузла",
    pendingSync: "Подій очікує синхронізації",
    catalogItems: "Позицій у каталозі",
    negativeAlerts: "Сповіщення від’ємного залишку",
    walMode: "SQLite WAL + synchronous=FULL",
    stockBalances: "Поточні залишки",
    searchPlaceholder: "Пошук за SKU або назвою...",
    onlyNegative: "Лише від’ємні",
    colName: "Назва",
    colBalance: "Залишок",
    colUnit: "Од.",
    colPending: "Очікує",
    colAction: "Дія",
    recordMove: "Записати рух запасів",
    qtyLabel: "Кількість (дельта)",
    reasonLabel: "Причина",
    noteLabel: "Примітка (UTF-8 / Українська)",
    strictNoNeg: "Заборонити від’ємний залишок",
    submitMove: "Записати незмінну подію",
    addItem: "Додати новий SKU офлайн",
    itemNameLabel: "Назва (Українська / EN)",
    unitLabel: "Одиниця виміру",
    submitItem: "Додати до каталогу",
    recentEvents: "Останні події незмінного журналу",
    colTime: "Час (UTC)",
    colDelta: "Дельта",
    colReason: "Причина",
    colState: "Статус",
    colNote: "Примітка",
    btnMove: "Рух",
    stateSynced: "синхронізовано",
    statePending: "очікує",
    emptyBalances: "Поки немає зареєстрованих товарів.",
    emptyHistory: "Поки немає записаних подій."
  }
};

let currentLang = localStorage.getItem("kestrel_lang") || "en";
let cachedBalances = [];

function t(key) {
  return (I18N[currentLang] && I18N[currentLang][key]) || I18N.en[key] || key;
}

function applyI18n() {
  document.querySelectorAll("[data-i18n]").forEach((el) => {
    el.textContent = t(el.dataset.i18n);
  });
  document.querySelectorAll("[data-i18n-placeholder]").forEach((el) => {
    el.placeholder = t(el.dataset.i18nPlaceholder);
  });
  document.getElementById("langToggle").textContent = currentLang === "en" ? "Українська" : "English";
}

function showToast(msg, isError = false) {
  const toast = document.getElementById("toast");
  toast.textContent = msg;
  toast.className = `toast ${isError ? "err" : "ok"}`;
  setTimeout(() => {
    toast.className = "toast hidden";
  }, 5000);
}

function escapeHtml(str) {
  return String(str ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

async function fetchJson(url, opts) {
  const res = await fetch(url, opts);
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.error || `HTTP ${res.status}`);
  }
  return data;
}

function renderBalances() {
  const query = document.getElementById("searchInput").value.trim().toLowerCase();
  const onlyNeg = document.getElementById("onlyNegativeChk").checked;
  const tbody = document.getElementById("balancesBody");

  const filtered = cachedBalances.filter((row) => {
    if (onlyNeg && !row.is_negative) return false;
    if (!query) return true;
    return row.sku.toLowerCase().includes(query) || row.name.toLowerCase().includes(query);
  });

  if (filtered.length === 0) {
    tbody.innerHTML = `<tr><td colspan="6" style="color: var(--muted)">${escapeHtml(t("emptyBalances"))}</td></tr>`;
    return;
  }

  tbody.innerHTML = filtered
    .map((b) => {
      const balBadge = b.is_negative
        ? `<span class="badge badge-neg">${escapeHtml(b.balance)}</span>`
        : `<strong>${escapeHtml(b.balance)}</strong>`;
      const pendingBadge =
        b.unsynced_events > 0
          ? `<span class="badge badge-pending">${b.unsynced_events}</span>`
          : `<span class="badge badge-ok">0</span>`;
      return `
        <tr>
          <td class="mono">${escapeHtml(b.sku)}</td>
          <td>${escapeHtml(b.name)}</td>
          <td class="num">${balBadge}</td>
          <td>${escapeHtml(b.unit)}</td>
          <td class="num">${pendingBadge}</td>
          <td>
            <button type="button" class="btn btn-secondary btn-small" onclick="selectSkuForMove('${escapeHtml(b.sku)}')">
              ${escapeHtml(t("btnMove"))}
            </button>
          </td>
        </tr>`;
    })
    .join("");
}

window.selectSkuForMove = function selectSkuForMove(sku) {
  const input = document.getElementById("moveSku");
  input.value = sku;
  document.getElementById("moveQty").focus();
};

async function refreshAll() {
  try {
    const [status, balances, history] = await Promise.all([
      fetchJson("/api/edge/status"),
      fetchJson("/api/edge/balances"),
      fetchJson("/api/edge/history?limit=40")
    ]);

    document.getElementById("statNodeId").textContent = status.node_id;
    document.getElementById("statPubKey").textContent = `Ed25519: ${status.ed25519_public_key.slice(0, 16)}...`;
    document.getElementById("statPending").textContent = status.pending_events;
    document.getElementById("statItems").textContent = status.total_items;
    document.getElementById("statNegative").textContent = status.negative_items;
    document.getElementById("statLastPush").textContent = `Last push: ${status.last_push_at || "never"}`;
    document.getElementById("statLastPull").textContent = `Last pull: ${status.last_pull_server_time || "never"}`;
    document.getElementById("negativeCard").classList.toggle("alert", status.negative_items > 0);

    cachedBalances = balances;
    renderBalances();

    const hBody = document.getElementById("historyBody");
    if (history.length === 0) {
      hBody.innerHTML = `<tr><td colspan="6" style="color: var(--muted)">${escapeHtml(t("emptyHistory"))}</td></tr>`;
    } else {
      hBody.innerHTML = history
        .map((ev) => {
          const stateBadge = ev.synced
            ? `<span class="badge badge-ok">${escapeHtml(t("stateSynced"))}</span>`
            : `<span class="badge badge-pending">${escapeHtml(t("statePending"))}</span>`;
          return `
            <tr>
              <td class="mono">${escapeHtml(ev.created_at.replace("T", " ").slice(0, 19))}</td>
              <td class="mono">${escapeHtml(ev.sku)}</td>
              <td class="num mono">${escapeHtml(ev.delta_qty)}</td>
              <td class="mono">${escapeHtml(ev.reason)}</td>
              <td>${stateBadge}</td>
              <td>${escapeHtml(ev.note || "—")}</td>
            </tr>`;
        })
        .join("");
    }
  } catch (err) {
    showToast(err.message, true);
  }
}

document.getElementById("langToggle").addEventListener("click", () => {
  currentLang = currentLang === "en" ? "ua" : "en";
  localStorage.setItem("kestrel_lang", currentLang);
  applyI18n();
  renderBalances();
  refreshAll();
});

document.getElementById("refreshBtn").addEventListener("click", refreshAll);
document.getElementById("searchInput").addEventListener("input", renderBalances);
document.getElementById("onlyNegativeChk").addEventListener("change", renderBalances);

document.getElementById("moveForm").addEventListener("submit", async (e) => {
  e.preventDefault();
  try {
    const body = {
      sku: document.getElementById("moveSku").value,
      qty: document.getElementById("moveQty").value,
      reason: document.getElementById("moveReason").value,
      note: document.getElementById("moveNote").value || null,
      no_negative: document.getElementById("moveNoNegative").checked
    };
    const res = await fetchJson("/api/edge/move", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body)
    });
    document.getElementById("moveQty").value = "";
    document.getElementById("moveNote").value = "";
    showToast(`Recorded ${res.event.delta_qty} ${res.event.reason} -> new balance: ${res.new_balance}`);
    await refreshAll();
  } catch (err) {
    showToast(err.message, true);
  }
});

document.getElementById("itemForm").addEventListener("submit", async (e) => {
  e.preventDefault();
  try {
    const body = {
      sku: document.getElementById("itemSku").value,
      name: document.getElementById("itemName").value,
      unit: document.getElementById("itemUnit").value
    };
    const item = await fetchJson("/api/edge/items", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body)
    });
    document.getElementById("itemForm").reset();
    showToast(`Added item ${item.sku} (${item.name})`);
    await refreshAll();
  } catch (err) {
    showToast(err.message, true);
  }
});

applyI18n();
refreshAll();
setInterval(refreshAll, 15000);
