// Small DOM helpers shared by every view.

/** `document.getElementById`, shortened because this file uses it everywhere. */
export function byId(id) {
  return document.getElementById(id);
}

/**
 * Escapes a value for interpolation into an HTML template string.
 *
 * Escapes BOTH quote characters, not just double quotes: a value may land
 * inside a single-quoted attribute, and leaving `'` unescaped would let it
 * break out of one. Field data reaching this function is operator-entered free
 * text (item names, notes, in any UTF-8 script), so it is never trusted.
 *
 * Prefer `textContent` where no markup is needed -- it cannot be escaped wrong.
 */
export function escapeHtml(str) {
  return String(str ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

/** Shows a transient status message. Always plain text, never markup. */
export function showToast(msg, isError = false) {
  const toast = byId("toast");
  if (!toast) return;

  toast.textContent = msg;
  toast.className = `toast ${isError ? "err" : "ok"}`;
  setTimeout(() => {
    toast.className = "toast hidden";
  }, 5000);
}
