// Bilingual field dictionary (English / Українська).
//
// Operators in the field switch language with one tap and the choice persists in
// localStorage, so a tablet handed between a local crew and an international
// liaison keeps each person's preference across reloads.

const DICTIONARY = {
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

const STORAGE_KEY = "kestrel_lang";
const FALLBACK_LANG = "en";

let currentLang = localStorage.getItem(STORAGE_KEY) || FALLBACK_LANG;
if (!DICTIONARY[currentLang]) {
  currentLang = FALLBACK_LANG;
}

/** The active language code (`en` or `ua`). */
export function getLang() {
  return currentLang;
}

/**
 * Translates a key, falling back to English and then to the key itself, so a
 * missing translation degrades to readable text instead of blanking the UI.
 */
export function t(key) {
  return DICTIONARY[currentLang]?.[key] ?? DICTIONARY[FALLBACK_LANG][key] ?? key;
}

/** Flips between English and Ukrainian and persists the choice. */
export function toggleLang() {
  currentLang = currentLang === "en" ? "ua" : "en";
  localStorage.setItem(STORAGE_KEY, currentLang);
  return currentLang;
}

/**
 * Re-translates every `data-i18n` / `data-i18n-placeholder` element in place.
 * Uses `textContent`, never `innerHTML`: translations are data, not markup.
 */
export function applyI18n() {
  document.querySelectorAll("[data-i18n]").forEach((el) => {
    el.textContent = t(el.dataset.i18n);
  });
  document.querySelectorAll("[data-i18n-placeholder]").forEach((el) => {
    el.placeholder = t(el.dataset.i18nPlaceholder);
  });

  const toggle = document.getElementById("langToggle");
  if (toggle) {
    toggle.textContent = currentLang === "en" ? "Українська" : "English";
  }
}
