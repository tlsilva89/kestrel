CREATE TABLE IF NOT EXISTS node_config (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS items (
    id TEXT PRIMARY KEY,
    sku TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    unit TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stock_events (
    event_id TEXT PRIMARY KEY,
    node_id TEXT NOT NULL,
    item_id TEXT NOT NULL REFERENCES items(id),
    delta_qty REAL NOT NULL CHECK (delta_qty != 0),
    reason TEXT NOT NULL CHECK (reason IN ('RESUPPLY', 'CONSUMED', 'DAMAGED', 'ADJUST')),
    note TEXT,
    created_at TEXT NOT NULL,
    synced INTEGER NOT NULL DEFAULT 0 CHECK (synced IN (0, 1)),
    synced_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_events_unsynced
    ON stock_events(synced, created_at, event_id);

CREATE INDEX IF NOT EXISTS idx_events_item
    ON stock_events(item_id);
