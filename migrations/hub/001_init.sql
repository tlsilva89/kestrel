CREATE TABLE IF NOT EXISTS nodes (
    node_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'edge' CHECK (role IN ('edge', 'relay')),
    token_hash TEXT NOT NULL UNIQUE,
    last_seen_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS items (
    id UUID PRIMARY KEY,
    sku TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    unit TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS stock_events (
    event_id UUID PRIMARY KEY,
    node_id TEXT NOT NULL REFERENCES nodes(node_id),
    item_id UUID NOT NULL REFERENCES items(id),
    delta_qty NUMERIC(18, 4) NOT NULL CHECK (delta_qty != 0),
    reason TEXT NOT NULL CHECK (reason IN ('RESUPPLY', 'CONSUMED', 'DAMAGED', 'ADJUST')),
    note TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_hub_events_item ON stock_events(item_id);
CREATE INDEX IF NOT EXISTS idx_hub_events_node ON stock_events(node_id);
CREATE INDEX IF NOT EXISTS idx_hub_events_item_node ON stock_events(item_id, node_id);
CREATE INDEX IF NOT EXISTS idx_hub_items_updated ON items(updated_at);
