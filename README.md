# Kestrel

**Offline-First Inventory & Supply-Chain Synchronization Engine in Rust**

<p align="left">
  <strong>Languages:</strong>
  <a href="README.md">English (EN-US)</a> ·
  <a href="README.uk.md">Українська (UK)</a> ·
  <a href="README.pt-BR.md">Português (PT-BR)</a>
</p>

> Built for mission-critical field logistics in Ukraine and other crisis or austere environments characterized by power blackouts, intermittent or jammed network links, modest edge hardware, and air-gapped forward depots.

[![CI](https://github.com/tlsilva89/kestrel/actions/workflows/ci.yml/badge.svg)](https://github.com/tlsilva89/kestrel/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/tlsilva89/kestrel?label=release)](https://github.com/tlsilva89/kestrel/releases/latest)
[![Language: Rust](https://img.shields.io/badge/language-Rust-orange.svg)](#tech-stack)
[![Architecture: Offline-First](https://img.shields.io/badge/architecture-Offline--First%20%7C%20Event%20Sourcing-blue.svg)](#system-architecture)
[![Edge DB: SQLite WAL](https://img.shields.io/badge/edge%20db-SQLite%20WAL-003B57.svg)](#data-model--event-sourcing)
[![Hub DB: PostgreSQL 16](https://img.shields.io/badge/hub%20db-PostgreSQL%2016-336791.svg)](#data-model--event-sourcing)
[![License: MIT / Apache-2.0](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-green.svg)](#license)

---

## Table of Contents

1. [Why Kestrel?](#why-kestrel)
2. [Core Engineering Guarantees](#core-engineering-guarantees)
3. [System Architecture](#system-architecture)
4. [End-to-End Operational Flows](#end-to-end-operational-flows)
   - [Guaranteed Push/Pull & Idempotency Flow](#1-guaranteed-pushpull--idempotency-flow)
   - [Edge Daemon Outbox & Backoff Lifecycle](#2-edge-daemon-outbox--backoff-lifecycle)
   - [Air-Gapped Sneakernet (USB) Transfer Flow](#3-air-gapped-sneakernet-usb-transfer-flow)
5. [Data Model & Event Sourcing](#data-model--event-sourcing)
6. [Repository Layout (Cargo Workspace)](#repository-layout-cargo-workspace)
7. [Quickstart Guide](#quickstart-guide)
   - [Edge Field Node (100% Offline)](#a-deploying-an-edge-field-node-100-offline)
   - [Central Hub Server (Docker Compose)](#b-running-the-central-hub-docker-compose)
   - [Provisioning Field Nodes & Syncing](#c-provisioning-nodes--running-sync)
   - [Sneakernet Offline Transfer (USB Drive)](#d-sneakernet-transfer-when-no-network-exists)
8. [CLI Reference](#cli-reference)
9. [REST API Reference](#rest-api-reference)
10. [Resilience, Security & Chaos Verification](#resilience-security--chaos-verification)
11. [Roadmap](#roadmap)
12. [License](#license)

---

## Why Kestrel?

Cloud-dependent warehouse and inventory tools break down immediately when connectivity is degraded, cellular towers are offline, Starlink links drop, or forward depots run on generators and battery packs.

**Kestrel** solves field supply tracking under real operational constraints:

- **100% Autonomous Field Nodes (`kestrel-edge`)**: Compiles into a single lightweight Rust binary with embedded SQLite. No Docker, no internet, and no external database required in the field—ideal for Raspberry Pi devices, mini-PCs, and ruggedized Linux laptops.
- **Immutable Event Sourcing**: Kestrel **never overwrites stock balances directly**. Every supply movement (`+50` resupply, `-2` consumed, `-1` damaged) is recorded as an immutable event identified by a locally generated **UUIDv7**. Current stock is always computed as `SUM(delta_qty)`.
- **Idempotent Convergence**: If the network drops mid-transfer and the same batch is retried five times—or transported both via USB drive and later via cellular—the Central Hub (`kestrel-hub`) deduplicates by `event_id` (`ON CONFLICT DO NOTHING`) and converges to the exact right stock total.
- **Sneakernet-Ready**: When internet access is completely unavailable, field operators export pending deltas to an integrity-checked JSON bundle (SHA-256) on a USB flash drive for physical relay to the Hub.
- **Full Ukrainian (Cyrillic / UTF-8) Support**: Item names, units, notes, and node labels natively support Ukrainian Cyrillic (e.g., `Турнікет CAT Gen 7`, `Польовий склад — Харків`) across SQLite, PostgreSQL, JSON payloads, and CLI output.

---

## Core Engineering Guarantees

| Hazard in Crisis Regions | How Kestrel Handles It |
| :--- | :--- |
| **Sudden Power Blackouts** | Edge SQLite runs in `WAL` mode with `PRAGMA synchronous = FULL`, `foreign_keys = ON`, and `busy_timeout = 5000`. USB exports use atomic write-to-temp + `fsync` + `rename`. |
| **Dropped Links & Duplicate Retries** | Outbox Pattern with UUIDv7 `event_id`s. Hub inserts with `ON CONFLICT (event_id) DO NOTHING`. Edge marks `synced = 1` **only** for explicitly acknowledged IDs inside a local transaction. |
| **Offline Catalog Creation Conflicts** | Push batches include referenced item metadata. If two offline nodes create the same `SKU` independently, the Hub resolves them canonically by `SKU`—zero Foreign Key failures. |
| **Long Outages & Slow Links** | Pending events are pushed in ordered chunks (default `500` events per request) with optional `gzip` compression and explicit HTTP timeouts. |
| **Thundering Herd After Link Recovery** | `kestrel daemon` uses **jittered exponential backoff** so dozens of field nodes do not overwhelm the Hub simultaneously when connectivity returns. |
| **Raspberry Pi Clock Drift (No RTC)** | `GET /api/v1/sync/pull` advances the Edge cursor using the **Hub's authoritative `server_time`**, never the Edge device's local clock. |
| **Compromised Field Devices & Tampered USB Drives** | Bearer tokens are stored strictly as cryptographic hashes (`SHA-256`) and verified in constant time; Edge tokens are bound to their `node_id` and can be revoked instantly. Every Edge node generates an **Ed25519 keypair** on `init` and cryptographically signs both HTTP pushes and Sneakernet USB batches—when pinned on the Hub (`node set-key`), unsigned or tampered batches are rejected immediately. |
| **Floating-Point Rounding Drift** | Domain arithmetic uses exact fixed-point decimals (`rust_decimal` / PostgreSQL `NUMERIC(18, 4)`) so fractional supplies (liters of fuel, kg of medical/food supplies) never suffer binary float drift (`0.1 + 0.2 != 0.3`). |
| **Emergency Consumption Before Resupply Entry** | Negative stock balances are permitted by default with prominent operator warnings (preventing software from blocking critical field dispatch), with an optional `--no-negative` strict mode for central depots. |

---

## System Architecture

Kestrel uses a **Hybrid Edge–Hub Architecture** separating zero-dependency offline field operation from resilient central consolidation.

```mermaid
flowchart LR
    subgraph Field["Field Operations (Intermittent / Air-Gapped)"]
        direction TB
        subgraph EdgeA["Edge Node A (e.g., edge-kharkiv-01)"]
            CLIA["kestrel CLI / Daemon (Rust)"]
            DBA[("SQLite (WAL + Outbox)\nsynced = 0 -> 1")]
            CLIA <--> DBA
        end

        subgraph EdgeB["Edge Node B (e.g., edge-dnipro-02)"]
            CLIB["kestrel CLI / Daemon (Rust)"]
            DBB[("SQLite (WAL + Outbox)\nsynced = 0 -> 1")]
            CLIB <--> DBB
        end
    end

    subgraph Transport["Resilient Transport Layer"]
        direction TB
        NET["HTTPS / JSON Delta Sync\n(Chunked + Gzip + Backoff)"]
        USB["Sneakernet Fallback (USB)\nbatch.json + SHA-256 + receipt.json"]
    end

    subgraph Central["Central Hub Infrastructure (Docker)"]
        direction TB
        HUB["Kestrel Hub Server\nREST API (Axum)\nBearer Auth + Node Binding\nON CONFLICT DO NOTHING"]
        PG[("PostgreSQL 16\nConsolidated Immutable Ledger\n(Docker Volume: pgdata)")]
        HUB <--> PG
    end

    EdgeA -- "Online Sync" --> NET
    EdgeB -- "Online Sync" --> NET
    EdgeA -. "Air-Gapped Export" .-> USB
    EdgeB -. "Air-Gapped Export" .-> USB

    NET -- "POST /api/v1/sync/push\nGET /api/v1/sync/pull" --> HUB
    USB -. "kestrel relay / kestrel-hub import" .-> HUB
```

---

## End-to-End Operational Flows

### 1. Guaranteed Push/Pull & Idempotency Flow

This sequence demonstrates what happens when an Edge node records movements offline, experiences a network cut mid-sync, and safely retries without duplicating stock changes.

```mermaid
sequenceDiagram
    autonumber
    actor Op as Field Operator
    participant Edge as kestrel-edge (SQLite WAL)
    participant Hub as kestrel-hub (Axum)
    participant PG as PostgreSQL 16

    Note over Op,Edge: Field depot is completely offline
    Op->>Edge: kestrel stock move --sku MED-TQ-01 --qty -2 --reason CONSUMED
    Edge->>Edge: Generate UUIDv7 event_id\nINSERT stock_events (synced = 0)\nPRAGMA synchronous = FULL
    Edge-->>Op: Recorded (-2.0). Local balance updated.

    Note over Edge,Hub: Link returns (Starlink / 4G) — Attempt #1
    Edge->>Hub: POST /api/v1/sync/push\nAuthorization: Bearer <token>\n{node_id, items[], events[event_id=UUIDv7]}
    Hub->>PG: BEGIN TX
    Hub->>PG: Upsert items ON CONFLICT (sku) DO NOTHING
    Hub->>PG: INSERT stock_events ON CONFLICT (event_id) DO NOTHING
    Hub->>PG: COMMIT TX
    Hub--xEdge: Connection dropped BEFORE ACK arrives!

    Note over Edge: Edge still sees synced = 0 -> Schedules jittered backoff retry

    Note over Edge,Hub: Attempt #2 (Exact same batch retried)
    Edge->>Hub: POST /api/v1/sync/push (same event_id=UUIDv7)
    Hub->>PG: INSERT ... ON CONFLICT (event_id) DO NOTHING (0 rows inserted)
    Hub-->>Edge: 200 OK { accepted: [], duplicate: [UUIDv7], server_time }
    Edge->>Edge: BEGIN TX -> UPDATE stock_events SET synced = 1 WHERE event_id IN (...) -> COMMIT

    Note over Edge,Hub: Pull latest central catalog (Clock-Skew Safe)
    Edge->>Hub: GET /api/v1/sync/pull?since=<last_pull_server_time>
    Hub->>PG: SELECT items WHERE updated_at >= since
    Hub-->>Edge: 200 OK { server_time, items[] }
    Edge->>Edge: Upsert local items & store server_time cursor
```

---

### 2. Edge Daemon Outbox & Backoff Lifecycle

```mermaid
flowchart TD
    Start(["Start kestrel daemon"]) --> Wait["Wait configured --interval\n(or listen for SIGINT/SIGTERM)"]
    Wait --> Signal{"Shutdown signal\nreceived?"}
    Signal -- "Yes" --> Graceful["Finish active TX\nRun WAL checkpoint"] --> Stop(["Clean Exit (0)"])

    Signal -- "No" --> Query["Query unsynced events\nWHERE synced = 0\nORDER BY created_at, event_id\nLIMIT batch_size"]
    Query --> HasPending{"Pending\nevents > 0?"}

    HasPending -- "Yes" --> Push["POST /api/v1/sync/push\n(Gzip + 30s timeout)"]
    Push --> PushOK{"HTTP 200 OK?"}

    PushOK -- "Yes" --> MarkSynced["Local SQLite TX:\nMark accepted + duplicate IDs\nas synced = 1"]
    MarkSynced --> ResetBackoff1["Reset backoff counter to 0"]
    ResetBackoff1 --> Query

    PushOK -- "Auth 401/403" --> AuthErr["Log critical AUTH_FAILED\nDo NOT modify local data"]
    AuthErr --> MaxWait["Sleep --max-backoff"] --> Wait

    PushOK -- "Network / 5xx" --> IncFail["Increment consecutive_failures\nCompute jittered exponential backoff"]
    IncFail --> SleepBackoff["Sleep backoff delay\n(Operator may use USB Sneakernet anytime)"]
    SleepBackoff --> Wait

    HasPending -- "No" --> Pull["GET /api/v1/sync/pull?since=cursor"]
    Pull --> PullOK{"HTTP 200 OK?"}
    PullOK -- "Yes" --> UpsertCat["Upsert catalog items\nSave Hub server_time cursor\nReset backoff"] --> Wait
    PullOK -- "Error" --> IncFail
```

---

### 3. Air-Gapped Sneakernet (USB) Transfer Flow

When a forward depot has zero network connectivity for days or weeks, Kestrel supports **lossless physical batch transport**:

```mermaid
flowchart LR
    subgraph AirGapped["Air-Gapped Field Node"]
        E1["1. kestrel export --out /mnt/usb/batch.json\nAtomic write (.tmp + fsync + rename)\nEmbeds items + events + SHA-256\nKeeps synced = 0 (Safe if USB is lost!)"]
        E4["4. (Optional) kestrel ack --in /mnt/usb/receipt.json\nVerifies node_id & SHA-256\nMarks acknowledged events synced = 1"]
    end

    USB1["USB Flash Drive\n(Physical Courier)"]

    subgraph Connected["Connected Laptop or Hub Server"]
        H2A["2a. Via Connected Relay:\nkestrel relay --file batch.json\n--hub-url ... --receipt-out receipt.json"]
        H2B["2b. Directly on Hub Host:\nkestrel-hub import --file batch.json\n--receipt-out receipt.json"]
        H3["3. Hub Verifies SHA-256 &\nRuns Idempotent PostgreSQL TX\nON CONFLICT DO NOTHING"]
    end

    E1 --> USB1
    USB1 --> H2A --> H3
    USB1 --> H2B --> H3
    H3 -. "receipt.json on return courier" .-> E4
```

> **Safety Rule**: `kestrel export` **never** marks events as `synced = 1`. If the USB drive is lost or damaged in transit, the next export or online sync will still include those events—and if the original USB arrives later, the Hub's idempotency guarantees zero duplication.

---

## Data Model & Event Sourcing

```mermaid
erDiagram
    NODES ||--o{ STOCK_EVENTS : "authenticates & emits"
    ITEMS ||--o{ STOCK_EVENTS : "tracked by"

    NODES {
        text node_id PK "e.g. edge-kharkiv-01"
        text name "Human-readable depot name (UTF-8)"
        text role "edge | relay"
        text token_hash UK "SHA-256 hex digest of Bearer token"
        timestamptz last_seen_at "Updated on authenticated sync"
        timestamptz revoked_at "Instant revocation if device lost"
        timestamptz created_at
    }

    ITEMS {
        uuid id PK "Canonical UUIDv7"
        text sku UK "Normalized code e.g. MED-TQ-01"
        text name "UTF-8 / Cyrillic supported"
        text unit "unit | box | kg | L"
        timestamptz created_at
        timestamptz updated_at "Hub server clock for pull cursor"
    }

    STOCK_EVENTS {
        uuid event_id PK "UUIDv7 generated at origin Edge"
        text node_id FK "Origin field node"
        uuid item_id FK "Canonical item reference"
        numeric delta_qty "Positive = in, Negative = out (!= 0)"
        text reason "RESUPPLY | CONSUMED | DAMAGED | ADJUST"
        text note "Optional UTF-8 field note"
        timestamptz created_at "Edge event timestamp (ISO-8601 UTC)"
        timestamptz received_at "Hub authoritative ingestion time"
    }
```

> On the Edge (SQLite), `stock_events` also stores `synced INTEGER NOT NULL DEFAULT 0` and `synced_at TEXT`, plus a `node_config` key-value table storing `node_id` and `last_pull_server_time`.

---

## Repository Layout (Cargo Workspace)

```text
kestrel/
├── .github/workflows/
│   ├── ci.yml                  # Formatting, Clippy, unit/integration tests, Docker build check
│   └── release.yml             # Cross-compiled Linux x86_64 & ARM64 (Raspberry Pi) binaries + SHA256SUMS
├── Cargo.toml                  # Cargo Workspace definition & shared dependencies
├── Dockerfile.hub              # Multi-stage non-root container build for kestrel-hub
├── docker-compose.yml          # Complete local stack: PostgreSQL 16 + kestrel-hub
├── .env.example                # Environment template (copy to .env; .env is git-ignored)
├── LICENSE-MIT                 # MIT license text
├── LICENSE-APACHE              # Apache License 2.0 text
├── README.md                   # Public documentation (EN-US)
├── README.uk.md                # Public documentation (Ukrainian / Українська)
├── README.pt-BR.md             # Public documentation (Brazilian Portuguese / PT-BR)
├── crates/
│   ├── kestrel-core/           # Pure domain models, exact decimal math, DTOs, Ed25519 crypto, SHA-256 envelopes
│   ├── kestrel-edge/           # Single-binary field CLI + daemon + embedded offline Web UI
│   │   ├── src/                # CLI, SQLite WAL layer, sync engine, backoff, web server
│   │   ├── ui/                 # Embedded offline panel; folder layout mirrors the URL namespace
│   │   │   ├── index.html      #   served at /
│   │   │   └── assets/         #   served at /assets/*  (zero CDN, zero build step)
│   │   │       ├── css/styles.css
│   │   │       └── js/         #   ES modules, no bundler
│   │   │           ├── main.js     # entry point: state, event wiring, refresh loop
│   │   │           ├── api.js      # every /api/edge/* endpoint, named once
│   │   │           ├── render.js   # pure painters for each table/card region
│   │   │           ├── i18n.js     # EN / Українська dictionary
│   │   │           └── dom.js      # byId, HTML escaping, toasts
│   │   └── tests/
│   │       └── chaos_convergence.rs  # End-to-end multi-node chaos & Sneakernet round-trip (needs PostgreSQL)
│   └── kestrel-hub/            # Central REST API server (Axum + PostgreSQL) + admin CLI
│       └── tests/
│           └── hub_integration.rs    # Auth, anti-spoofing, idempotency, cursors, key pinning (needs PostgreSQL)
└── migrations/
    ├── edge/
    │   └── 001_init.sql        # Embedded SQLite schema
    └── hub/
        ├── 001_init.sql        # Embedded PostgreSQL 16 schema
        └── 002_ed25519_public_key.sql # Ed25519 public key pinning per node
```

### Tech Stack

| Layer | Technology | Rationale |
| :--- | :--- | :--- |
| **Language** | Rust (Cargo Workspace) | Memory safety, zero GC pauses, low RAM/CPU footprint, static single-binary deploys |
| **Async Runtime** | `tokio` | Concurrent CLI/daemon timers, graceful signal handling, Axum server |
| **Edge Storage** | `sqlx` + SQLite (`WAL` + `synchronous=FULL`) | Crash-safe embedded persistence with zero daemon dependencies |
| **Hub Storage** | `sqlx` + PostgreSQL 16 | ACID transactions, concurrent multi-node ingestion, `ON CONFLICT DO NOTHING` |
| **HTTP Server / Client** | `axum` / `reqwest` (`rustls-tls` + `gzip`) | Pure-Rust TLS (seamless ARM64 cross-compilation without OpenSSL) |
| **Identifiers & Math** | `uuid` (`v7`) + `rust_decimal` | Time-ordered decentralized IDs + exact decimal inventory totals |
| **Observability** | `tracing` + `tracing-subscriber` | Structured logs ready for `systemd` / `journald` and container collectors |

---

## Quickstart Guide

### Prerequisites

- **Edge Binary Build**: Rust toolchain (`rustc` + `cargo`, stable)
- **Central Hub Stack**: Docker & Docker Compose v2

---

### A. Deploying an Edge Field Node (100% Offline)

#### Option 1 — Download Pre-Built Static Binary (Recommended for Field Devices)

Grab the latest verified single binary directly from [GitHub Releases](https://github.com/tlsilva89/kestrel/releases/latest) (no Rust toolchain or Docker required):

```bash
# Raspberry Pi 3/4/5 (ARM64 static musl binary — ~3.8 MB download)
curl -fLO https://github.com/tlsilva89/kestrel/releases/latest/download/kestrel-edge-linux-arm64-raspberrypi-static-musl.tar.gz
curl -fLO https://github.com/tlsilva89/kestrel/releases/latest/download/SHA256SUMS.txt
sha256sum -c --ignore-missing SHA256SUMS.txt
tar -xzf kestrel-edge-linux-arm64-raspberrypi-static-musl.tar.gz
sudo mv kestrel /usr/local/bin/kestrel

# Linux x86_64 servers & field laptops (static musl binary — ~4.0 MB download)
curl -fLO https://github.com/tlsilva89/kestrel/releases/latest/download/kestrel-edge-linux-x86_64-static-musl.tar.gz
curl -fLO https://github.com/tlsilva89/kestrel/releases/latest/download/SHA256SUMS.txt
sha256sum -c --ignore-missing SHA256SUMS.txt
tar -xzf kestrel-edge-linux-x86_64-static-musl.tar.gz
sudo mv kestrel /usr/local/bin/kestrel
```

#### Option 2 — Build from Source

```bash
cargo build --release -p kestrel-edge
# Binary output: ./target/release/kestrel
```

Initialize a field depot database and operate completely offline (no internet or Docker required):

```bash
# 1. Initialize local SQLite database in WAL mode
kestrel init --node-id edge-kharkiv-01 --db ./kestrel.db

# 2. Register supplies in the local catalog (UTF-8 / Ukrainian Cyrillic supported)
kestrel item add \
  --db ./kestrel.db \
  --sku MED-TQ-01 \
  --name "Турнікет CAT Gen 7 (CAT Tourniquet)" \
  --unit unit

kestrel item add \
  --db ./kestrel.db \
  --sku FUEL-DSL-01 \
  --name "Дизельне паливо (Diesel Fuel)" \
  --unit L

# 3. Record immutable stock movements offline
kestrel stock move --db ./kestrel.db \
  --sku MED-TQ-01 --qty 50 --reason RESUPPLY \
  --note "Конвой підтримки №4 / Humanitarian convoy #4"

kestrel stock move --db ./kestrel.db \
  --sku MED-TQ-01 --qty -4 --reason CONSUMED \
  --note "Медична бригада Б / Field med team B"

kestrel stock move --db ./kestrel.db \
  --sku FUEL-DSL-01 --qty 120.5 --reason RESUPPLY \
  --note "Генераторний резерв / Generator reserve"

# 4. Inspect calculated stock balances (SUM(delta_qty)) and pending sync counts
kestrel stock balance --db ./kestrel.db
```

---

### B. Running the Central Hub (Docker Compose)

First, create your environment file from the template and set a real password:

```bash
cp .env.example .env
# Edit .env: replace POSTGRES_PASSWORD with a strong value, e.g. openssl rand -hex 32
```

`.env` is git-ignored and never committed. Compose falls back to safe development
defaults if you skip this step, so the stack still starts — but **never expose a
Hub beyond localhost without setting your own `POSTGRES_PASSWORD`**.

Start PostgreSQL 16 and `kestrel-hub` with a single command:

```bash
docker compose up --build -d
```

Verify the Hub and database healthcheck:

```bash
curl -s http://localhost:8080/health
```

Expected response:

```json
{
  "status": "ok",
  "database": "connected",
  "version": "2.1.0",
  "server_time": "2026-12-26T15:35:00Z"
}
```

---

### C. Provisioning Nodes & Running Sync

Provision each field node on the Hub to generate its unique 256-bit Bearer Token (stored only as a SHA-256 hash in PostgreSQL):

```bash
docker compose exec hub kestrel-hub node add \
  --node-id edge-kharkiv-01 \
  --name "Польовий склад Харків #1"
```

> Copy the printed `kstr_...` token securely to the field node (prefer environment variable `KESTREL_TOKEN` or `--token-file` over command-line flags in production).

Run a **single sync cycle** (Push pending events + Pull central catalog updates):

```bash
export KESTREL_TOKEN="kstr_replace_with_generated_token"

kestrel sync \
  --db ./kestrel.db \
  --hub-url http://localhost:8080
```

Or run the **resilient background daemon** with the **embedded offline tablet Web UI** served over local LAN (ideal for `systemd` on a Raspberry Pi or mini-PC):

```bash
kestrel daemon \
  --db ./kestrel.db \
  --hub-url http://localhost:8080 \
  --token-file /etc/kestrel/node.token \
  --interval 30s \
  --max-backoff 5m \
  --ui-bind 0.0.0.0:3000
```

For completely air-gapped depots (without a Hub URL), serve the bilingual (**EN / Українська**) offline tablet dashboard standalone:

```bash
kestrel ui --db ./kestrel.db --bind 0.0.0.0:3000
# Open http://<raspberry-pi-lan-ip>:3000 on any local tablet (zero internet required)
```

To enforce **Ed25519 cryptographic chain-of-custody verification** on the Hub:

```bash
# 1. Print the Edge node's Ed25519 public key
kestrel key show --db ./kestrel.db

# 2. Pin it on the Hub (subsequent pushes and USB imports MUST carry a valid Ed25519 signature)
docker compose exec hub kestrel-hub node set-key \
  --node-id edge-kharkiv-01 \
  --public-key <64-char-hex-public-key>
```

Check the consolidated multi-node inventory on the Hub:

```bash
curl -s \
  -H "Authorization: Bearer $KESTREL_TOKEN" \
  http://localhost:8080/api/v1/inventory
```

---

### D. Sneakernet Transfer (When No Network Exists)

```bash
# 1. On the air-gapped Edge node: export pending batch to USB drive
#    (Atomic write + SHA-256 checksum; leaves synced = 0 until confirmed)
kestrel export --db ./kestrel.db --out /mnt/usb/edge-kharkiv-01.batch.json

# 2a. On any connected laptop with a relay token: push the USB file to the Hub
kestrel relay \
  --file /mnt/usb/edge-kharkiv-01.batch.json \
  --hub-url https://hub.example.org \
  --token-file ./relay.token \
  --receipt-out /mnt/usb/edge-kharkiv-01.receipt.json

# 2b. OR directly on the Hub server host (zero internet required on Hub either):
docker compose exec -T hub kestrel-hub import \
  --file /path/to/edge-kharkiv-01.batch.json \
  --receipt-out /path/to/edge-kharkiv-01.receipt.json

# 3. (Optional) Back at the air-gapped Edge node: apply receipt to mark events synced = 1
kestrel ack --db ./kestrel.db --in /mnt/usb/edge-kharkiv-01.receipt.json
```

---

## CLI Reference

### `kestrel` (`kestrel-edge` binary)

Global flags: `--db <PATH>` (`KESTREL_DB`, default `./kestrel.db`), `--json`, `-v/--verbose`.

| Command | Description |
| :--- | :--- |
| `kestrel init --node-id <id> --db <path>` | Creates SQLite DB, enables WAL + crash-safety PRAGMAs, runs embedded migrations, binds `node_id`, and generates an Ed25519 keypair. |
| `kestrel key show` | Prints the node's Ed25519 public key (64-char hex) for pinning on the Hub. |
| `kestrel ui --bind <addr>` | Serves the embedded offline bilingual (EN / Українська) tablet Web UI over local LAN with zero internet dependency. |
| `kestrel item add --sku <sku> --name <name> --unit <unit>` | Adds an item to the local catalog with a locally generated UUIDv7. |
| `kestrel item list [--search <text>]` | Lists local catalog items. |
| `kestrel stock move --sku <sku> --qty <n> --reason <r> [--note <text>] [--no-negative]` | Appends an immutable stock event (`synced = 0`). Reasons: `RESUPPLY`, `CONSUMED`, `DAMAGED`, `ADJUST`. |
| `kestrel stock balance [--sku <sku>] [--only-negative]` | Computes current balance per SKU via `SUM(delta_qty)` plus pending unsynced event count. |
| `kestrel stock history [--sku <sku>] [--limit <n>]` | Displays recent immutable events and their sync state (`pending` / `synced`). |
| `kestrel export --out <batch.json>` | Atomically exports all unsynced events and referenced items with a SHA-256 checksum (`synced` remains `0`). |
| `kestrel ack --in <receipt.json>` | Validates a Hub receipt checksum and marks acknowledged events as `synced = 1`. |
| `kestrel relay --file <batch.json> --hub-url <url> [--receipt-out <file>]` | Uploads a Sneakernet `batch.json` file to the Hub over HTTP. |
| `kestrel sync --hub-url <url> [--batch-size 500]` | Executes one chunked Push + cursor-based Pull cycle. |
| `kestrel daemon --hub-url <url> [--interval 30s] [--max-backoff 5m] [--ui-bind 0.0.0.0:3000]` | Continuous background sync worker with jittered exponential backoff, graceful shutdown, and optional embedded local Web UI. |

### `kestrel-hub` (Central Hub binary)

| Command | Description |
| :--- | :--- |
| `kestrel-hub serve` | Runs embedded PostgreSQL migrations and starts the Axum REST API server. |
| `kestrel-hub node add --node-id <id> --name <name> [--role edge\|relay] [--public-key <hex>]` | Registers a node, stores SHA-256 hash of a new 256-bit Bearer token (plus optional pinned Ed25519 key), prints raw token once. |
| `kestrel-hub node set-key --node-id <id> --public-key <hex>` | Pins or updates a node's Ed25519 public key to enforce cryptographic batch verification. |
| `kestrel-hub node list` | Lists registered nodes, roles, status, and `last_seen_at`. |
| `kestrel-hub node rotate --node-id <id>` | Rotates a node's Bearer token immediately. |
| `kestrel-hub node revoke --node-id <id>` | Revokes access for a lost or compromised field node immediately. |
| `kestrel-hub import --file <batch.json> [--receipt-out <file>]` | Verifies SHA-256 and ingests a Sneakernet batch directly into PostgreSQL. |

---

## REST API Reference

All `/api/v1/*` endpoints require `Authorization: Bearer <token>`.

| Method | Endpoint | Auth | Description |
| :--- | :--- | :---: | :--- |
| `GET` | `/health` | Public | Verifies API liveness and active PostgreSQL connectivity (`SELECT 1`). |
| `POST` | `/api/v1/sync/push` | Bearer | Receives a chunked event batch (plus optional referenced items). Uses canonical SKU upsert and `ON CONFLICT (event_id) DO NOTHING`. |
| `GET` | `/api/v1/sync/pull?since=<iso>` | Bearer | Returns catalog items added or updated on the Hub since `<iso>`, along with authoritative `server_time`. |
| `GET` | `/api/v1/inventory` | Bearer | Returns consolidated global stock balances per SKU and per-node breakdown (supports `?sku=` and `?node_id=` filters). |

### Example: `POST /api/v1/sync/push`

**Request:**

```json
{
  "node_id": "edge-kharkiv-01",
  "items": [
    {
      "id": "0194b1a0-1111-7000-8000-000000000002",
      "sku": "MED-TQ-01",
      "name": "Турнікет CAT Gen 7",
      "unit": "unit",
      "created_at": "2026-12-26T14:00:00Z"
    }
  ],
  "events": [
    {
      "event_id": "0194b1a2-7c3d-7000-8000-000000000001",
      "item_id": "0194b1a0-1111-7000-8000-000000000002",
      "sku": "MED-TQ-01",
      "delta_qty": -2.0,
      "reason": "CONSUMED",
      "note": "Field med team B / Бригада Б",
      "created_at": "2026-12-26T15:30:00Z"
    }
  ]
}
```

**Response (`200 OK`):**

```json
{
  "node_id": "edge-kharkiv-01",
  "server_time": "2026-12-26T15:35:10Z",
  "accepted_event_ids": ["0194b1a2-7c3d-7000-8000-000000000001"],
  "duplicate_event_ids": [],
  "rejected_events": [],
  "canonical_items": [
    {
      "id": "0194b1a0-1111-7000-8000-000000000002",
      "sku": "MED-TQ-01",
      "name": "Турнікет CAT Gen 7",
      "unit": "unit",
      "created_at": "2026-12-26T14:00:00Z"
    }
  ]
}
```

### Example: `GET /api/v1/inventory`

```json
{
  "generated_at": "2026-12-26T15:36:00Z",
  "items": [
    {
      "item_id": "0194b1a0-1111-7000-8000-000000000002",
      "sku": "MED-TQ-01",
      "name": "Турнікет CAT Gen 7",
      "unit": "unit",
      "total_balance": 76.0,
      "has_negative_node": false,
      "by_node": [
        { "node_id": "edge-dnipro-02", "balance": 30.0, "last_event_at": "2026-12-26T15:10:00Z" },
        { "node_id": "edge-kharkiv-01", "balance": 46.0, "last_event_at": "2026-12-26T15:30:00Z" }
      ]
    }
  ]
}
```

---

## Resilience, Security & Chaos Verification

Every guarantee below is covered by an automated test, so none of it has to be
taken on trust. The suites that need a database are `#[ignore]`d by default —
a plain `cargo test --workspace` reports them as *ignored*, never as passing —
and CI runs them on every push against a PostgreSQL 16 service container.

```bash
# Unit & offline tests: no database, no network, no Docker.
cargo test --workspace

# Database-backed suites: Hub API, auth, idempotency, chaos & Sneakernet.
docker compose up -d postgres
export KESTREL_TEST_DATABASE_URL="postgres://kestrel:kestrel_dev_password@localhost:5432/kestrel_hub"
cargo test -p kestrel-hub  --test hub_integration    -- --include-ignored
cargo test -p kestrel-edge --test chaos_convergence  -- --include-ignored
```

| Guarantee | Automated proof |
| :--- | :--- |
| Bearer auth: missing, malformed, unknown & revoked tokens all `401` | `hub_integration::protected_endpoints_reject_missing_invalid_and_revoked_tokens` |
| `node_id` anti-spoofing (`403`), with relay nodes still allowed | `hub_integration::edge_token_cannot_spoof_events_for_another_node` |
| Replaying a batch never duplicates a balance | `hub_integration::repeated_batches_are_idempotent_and_never_duplicate_balances` |
| Offline nodes inventing the same SKU converge, catalog never forks | `hub_integration::offline_nodes_creating_the_same_sku_converge_canonically` |
| Pull cursors follow the Hub clock and tolerate 72h edge drift | `hub_integration::pull_cursor_follows_server_clock_and_tolerates_edge_skew` |
| Inventory aggregation, filters & negative-node flagging | `hub_integration::inventory_aggregates_filters_and_flags_negative_nodes` |
| Pinned Ed25519 keys reject unsigned, tampered & foreign batches | `hub_integration::pinned_public_key_rejects_unsigned_tampered_and_foreign_batches` |
| Bad events are rejected individually, never failing the whole batch | `hub_integration::malformed_events_are_rejected_without_failing_the_whole_batch` |
| Batches for unregistered or revoked nodes are refused | `hub_integration::pushes_for_unregistered_or_revoked_target_nodes_are_refused` |
| **Full chaos run**: two nodes offline → Hub returns → exact convergence | `chaos_convergence::two_offline_nodes_converge_exactly_after_the_hub_comes_back` |
| **Sneakernet round trip**: export → import → receipt → ack, replay-safe | `chaos_convergence::sneakernet_usb_round_trip_never_acks_before_the_hub_confirms` |

The chaos test is the end-to-end one: it drives the real edge sync client over
real HTTP against a real Hub, proving that a failed sync never acks an event,
that `0.1 + 0.2` is still exactly `0.3` after the SQLite → HTTP → `NUMERIC(18,4)`
round trip, and that re-syncing adds nothing.

### Manual verification

To reproduce the same scenarios by hand against a live stack:

1. **Idempotency Proof**:
   - Export or send the exact same JSON batch to `POST /api/v1/sync/push` twice.
   - Verify the first response lists the event under `accepted_event_ids`, the second lists it under `duplicate_event_ids`, and `GET /api/v1/inventory` shows zero duplicated stock.
2. **Multi-Node Offline Chaos Test**:
   - Start PostgreSQL and Hub (`docker compose up -d`) and provision two nodes (`edge-alpha` and `edge-bravo`).
   - Simulate a total central outage: `docker compose stop hub`.
   - Record resupplies and consumptions offline on **both** Edge nodes independently (including registering the same SKU on both nodes while disconnected).
   - Restore the Hub: `docker compose start hub`.
   - Sync both Edge nodes and verify `GET /api/v1/inventory` converges to the exact combined total and per-node breakdown.
3. **Security & Anti-Spoofing Check**:
   - Requests without a token or with a revoked token return `401 Unauthorized`.
   - Attempting to push events claiming `"node_id": "edge-alpha"` using `edge-bravo`'s token returns `403 Forbidden`.

---

## Roadmap & Implemented Releases

- **`v1.0` (Implemented)**: Offline-first `kestrel-edge` (SQLite WAL + CLI + resilient daemon), `kestrel-hub` (Axum + PostgreSQL 16 + Docker Compose), chunked idempotent sync, and Sneakernet USB export/relay/import/ack.
- **`v1.1` — Embedded Local Web UI (Implemented)**: Zero-CDN bilingual (**English / Українська**) field dashboard embedded directly into `kestrel-edge` via `axum` + `rust-embed` (`kestrel ui` and `kestrel daemon --ui-bind`), enabling local-LAN tablet inspection, offline stock movements, and one-click signed USB batch downloads without internet.
- **`v1.2` — Automated ARM64 Cross-Compilation CI/CD (Implemented)**: GitHub Actions workflows ([ci.yml](.github/workflows/ci.yml) and [release.yml](.github/workflows/release.yml)) testing formatting/Clippy/Docker and releasing static & glibc binaries for Raspberry Pi (`aarch64-unknown-linux-gnu` / `musl`) and Linux x86_64 with `SHA256SUMS.txt`.
- **`v2.0` — Ed25519 Cryptographic Batch Signing (Implemented)**: Per-node Ed25519 keypairs generated at `kestrel init`, domain-separated cryptographic signatures attached to both HTTP sync pushes and Sneakernet USB `batch.json` bundles, and strict public key pinning on `kestrel-hub` (`node set-key`) to guarantee tamper-evident chain of custody even across untrusted USB couriers.

---

## License

Copyright (c) 2026 Thiago Luciano.

Dual-licensed under either of:

- **MIT License** — see [LICENSE-MIT](LICENSE-MIT)
- **Apache License, Version 2.0** — see [LICENSE-APACHE](LICENSE-APACHE)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this work by you, as defined in the Apache-2.0 license, shall
be dual-licensed as above, without any additional terms or conditions.
