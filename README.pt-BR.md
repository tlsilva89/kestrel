# Kestrel

**Motor de Sincronização Offline-First para Logística e Suprimentos em Rust**

<p align="left">
  <strong>Idiomas:</strong>
  <a href="README.md">English (EN-US)</a> ·
  <a href="README.uk.md">Українська (UK)</a> ·
  <a href="README.pt-BR.md">Português (PT-BR)</a>
</p>

> Construído para logística crítica em campo na Ucrânia e em outras regiões de crise ou conectividade austera marcadas por blackouts elétricos, links intermitentes ou bloqueados, hardware modesto na borda e depósitos avançados totalmente isolados (air-gapped).

[![CI](https://github.com/tlsilva89/kestrel/actions/workflows/ci.yml/badge.svg)](https://github.com/tlsilva89/kestrel/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/tlsilva89/kestrel?label=release)](https://github.com/tlsilva89/kestrel/releases/latest)
[![Linguagem: Rust](https://img.shields.io/badge/language-Rust-orange.svg)](#stack-tecnológica)
[![Arquitetura: Offline-First](https://img.shields.io/badge/architecture-Offline--First%20%7C%20Event%20Sourcing-blue.svg)](#arquitetura-do-sistema)
[![Banco Edge: SQLite WAL](https://img.shields.io/badge/edge%20db-SQLite%20WAL-003B57.svg)](#modelo-de-dados-e-event-sourcing)
[![Banco Hub: PostgreSQL 16](https://img.shields.io/badge/hub%20db-PostgreSQL%2016-336791.svg)](#modelo-de-dados-e-event-sourcing)
[![Licença: MIT / Apache-2.0](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-green.svg)](#licença)

---

## Sumário

1. [Por que Kestrel?](#por-que-kestrel)
2. [Garantias Críticas de Engenharia](#garantias-críticas-de-engenharia)
3. [Arquitetura do Sistema](#arquitetura-do-sistema)
4. [Fluxos Operacionais Ponta a Ponta](#fluxos-operacionais-ponta-a-ponta)
   - [Fluxo de Push/Pull Garantido e Idempotência](#1-fluxo-de-pushpull-garantido-e-idempotência)
   - [Ciclo de Vida do Outbox e Backoff do Daemon Edge](#2-ciclo-de-vida-do-outbox-e-backoff-do-daemon-edge)
   - [Transferência Física Air-Gapped via USB (Sneakernet)](#3-transferência-física-air-gapped-via-usb-sneakernet)
5. [Modelo de Dados e Event Sourcing](#modelo-de-dados-e-event-sourcing)
6. [Estrutura do Repositório (Cargo Workspace)](#estrutura-do-repositório-cargo-workspace)
7. [Guia de Início Rápido](#guia-de-início-rápido)
   - [Nó de Campo Edge (100% Offline)](#a-implantando-um-nó-de-campo-edge-100-offline)
   - [Servidor Central Hub (Docker Compose)](#b-subindo-o-servidor-central-hub-docker-compose)
   - [Provisionamento, Sync, Web UI Embarcada e Ed25519](#c-provisionando-nós-sync-web-ui-e-ed25519)
   - [Transferência Sneakernet (Pendrive USB)](#d-transferência-sneakernet-quando-não-há-rede)
8. [Referência da CLI](#referência-da-cli)
9. [Referência da API REST](#referência-da-api-rest)
10. [Verificação de Resiliência, Segurança e Teste de Caos](#verificação-de-resiliência-segurança-e-teste-de-caos)
11. [Roadmap e Versões Implementadas](#roadmap-e-versões-implementadas)
12. [Licença](#licença)

---

## Por que Kestrel?

Ferramentas de estoque dependentes de nuvem param de funcionar imediatamente quando a rede degrada, torres celulares saem do ar, o link Starlink oscila ou depósitos avançados operam em geradores e baterias.

O **Kestrel** resolve o controle de suprimentos em campo sob restrições reais:

- **Nós de Campo 100% Autônomos (`kestrel-edge`)**: Compila em um único binário leve em Rust com SQLite embarcado e painel Web UI offline embutido. Não exige Docker, internet ou banco externo em campo — ideal para Raspberry Pi, mini-PCs e laptops Linux robustos.
- **Event Sourcing Imutável**: O Kestrel **nunca sobrescreve saldos diretamente**. Toda movimentação (`+50` reposição, `-2` consumido, `-1` avariado) é gravada como um evento imutável identificado por um **UUIDv7** gerado localmente. O saldo atual é sempre `SUM(delta_qty)`.
- **Convergência Idempotente**: Se a rede cair no meio do envio e o mesmo lote for reenviado cinco vezes — ou transportado primeiro via pendrive e depois via 4G — o Hub Central (`kestrel-hub`) deduplica por `event_id` (`ON CONFLICT DO NOTHING`) e converge para o saldo exato.
- **Pronto para Sneakernet (USB)**: Quando não existe conectividade alguma, operadores exportam os deltas pendentes em um arquivo JSON com checksum **SHA-256** e assinatura criptográfica **Ed25519** em um pendrive para transporte físico até o Hub.
- **Suporte Nativo a Ucraniano (UTF-8 / Cirílico)**: Nomes de itens, unidades, notas, identificadores de depósito e o painel Web embarcado (`English / Українська`) suportam cirílico ucraniano nativamente em SQLite, PostgreSQL, JSON e CLI.

---

## Garantias Críticas de Engenharia

| Risco em Regiões de Crise | Como o Kestrel Protege a Operação |
| :--- | :--- |
| **Quedas Súbitas de Energia (Blackouts)** | SQLite no Edge opera em modo `WAL` com `PRAGMA synchronous = FULL`, `foreign_keys = ON` e `busy_timeout = 5000`. Exportações USB usam escrita atômica (`.tmp` + `fsync` + `rename`). |
| **Quedas de Link e Reenvios Duplicados** | Padrão Outbox com `event_id` em UUIDv7. Hub insere via `ON CONFLICT (event_id) DO NOTHING`. O Edge só marca `synced = 1` para IDs explicitamente confirmados dentro de uma transação local. |
| **Conflitos de Catálogo Criado Offline** | Lotes de `push` carregam os metadados dos itens referenciados. Se dois nós offline criarem o mesmo `SKU` separadamente, o Hub resolve canonicamente por `SKU` — zero erro de Foreign Key. |
| **Longos Períodos Offline e Links Lentos** | Eventos pendentes são enviados em chunks ordenados (padrão `500` eventos por requisição) com compressão `gzip` e timeouts HTTP explícitos. |
| **Tempestade de Reconexão (Thundering Herd)** | `kestrel daemon` utiliza **exponential backoff com jitter** para evitar que dezenas de nós sobrecarreguem o Hub no mesmo segundo quando o sinal volta. |
| **Deriva de Relógio no Raspberry Pi (Sem RTC)** | `GET /api/v1/sync/pull` avança o cursor do Edge usando exclusivamente o **`server_time` autoritativo do Hub**, nunca o relógio local do dispositivo. |
| **Dispositivos Comprometidos ou USB Adulterado** | Bearer tokens são armazenados apenas como hash `SHA-256` e verificados em tempo constante (`ConstantTimeEq`), vinculados ao `node_id` e revogáveis na hora. Cada nó gera um par de chaves **Ed25519** no `init` e assina pushes HTTP e lotes USB; com chave fixada no Hub (`node set-key`), lotes não assinados ou adulterados são rejeitados imediatamente. |
| **Deriva de Ponto Flutuante (IEEE 754)** | Aritmética decimal exata (`rust_decimal` / PostgreSQL `NUMERIC(18, 4)`) garante que insumos fracionados (litros de diesel, kg) nunca acumulem erro de arredondamento (`0.1 + 0.2 != 0.3`). |
| **Consumo Emergencial Antes do Lançamento de Entrada** | Saldos negativos são permitidos por padrão com alerta destacado ao operador (evitando que o software bloqueie uma entrega urgente), com modo estrito opcional `--no-negative`. |

---

## Arquitetura do Sistema

O Kestrel adota uma **Arquitetura Híbrida Edge–Hub**, separando a operação 100% offline na borda da consolidação resiliente no servidor central.

```mermaid
flowchart LR
    subgraph Field["Operação em Campo (Intermitente / Air-Gapped)"]
        direction TB
        subgraph EdgeA["Nó Edge A (ex.: edge-kharkiv-01)"]
            CLIA["kestrel CLI / Daemon / Web UI (Rust)"]
            DBA[("SQLite (WAL + Outbox)\nsynced = 0 -> 1")]
            CLIA <--> DBA
        end

        subgraph EdgeB["Nó Edge B (ex.: edge-dnipro-02)"]
            CLIB["kestrel CLI / Daemon / Web UI (Rust)"]
            DBB[("SQLite (WAL + Outbox)\nsynced = 0 -> 1")]
            CLIB <--> DBB
        end
    end

    subgraph Transport["Camada de Transporte Resiliente"]
        direction TB
        NET["Delta Sync HTTPS / JSON\n(Chunks + Gzip + Ed25519 + Backoff)"]
        USB["Fallback Sneakernet (USB)\nbatch.json + SHA-256 + Ed25519 + receipt.json"]
    end

    subgraph Central["Infraestrutura Central Hub (Docker)"]
        direction TB
        HUB["Servidor Kestrel Hub\nAPI REST (Axum)\nBearer Auth + Ed25519 Pinning\nON CONFLICT DO NOTHING"]
        PG[("PostgreSQL 16\nLedger Imutável Consolidado\n(Docker Volume: pgdata)")]
        HUB <--> PG
    end

    EdgeA -- "Sync Online" --> NET
    EdgeB -- "Sync Online" --> NET
    EdgeA -. "Exportação Air-Gapped" .-> USB
    EdgeB -. "Exportação Air-Gapped" .-> USB

    NET -- "POST /api/v1/sync/push\nGET /api/v1/sync/pull" --> HUB
    USB -. "kestrel relay / kestrel-hub import" .-> HUB
```

---

## Fluxos Operacionais Ponta a Ponta

### 1. Fluxo de Push/Pull Garantido e Idempotência

```mermaid
sequenceDiagram
    autonumber
    actor Op as Operador em Campo
    participant Edge as kestrel-edge (SQLite WAL)
    participant Hub as kestrel-hub (Axum)
    participant PG as PostgreSQL 16

    Note over Op,Edge: Depósito de campo 100% desconectado
    Op->>Edge: kestrel stock move --sku MED-TQ-01 --qty -2 --reason CONSUMED
    Edge->>Edge: Gera UUIDv7 event_id\nINSERT stock_events (synced = 0)\nPRAGMA synchronous = FULL
    Edge-->>Op: Gravado (-2.0). Saldo local atualizado.

    Note over Edge,Hub: Link retorna (Starlink / 4G) — Tentativa #1
    Edge->>Hub: POST /api/v1/sync/push\nAuthorization: Bearer <token>\n{node_id, items[], events[UUIDv7], signature}
    Hub->>PG: BEGIN TX
    Hub->>PG: Valida Ed25519 + Upsert items ON CONFLICT (sku) DO NOTHING
    Hub->>PG: INSERT stock_events ON CONFLICT (event_id) DO NOTHING
    Hub->>PG: COMMIT TX
    Hub--xEdge: Conexão cai ANTES do ACK chegar!

    Note over Edge: Edge mantém synced = 0 -> Agenda retry com jittered backoff

    Note over Edge,Hub: Tentativa #2 (Mesmo lote reenviado)
    Edge->>Hub: POST /api/v1/sync/push (mesmo event_id=UUIDv7)
    Hub->>PG: INSERT ... ON CONFLICT (event_id) DO NOTHING (0 novas linhas)
    Hub-->>Edge: 200 OK { accepted: [], duplicate: [UUIDv7], server_time }
    Edge->>Edge: BEGIN TX -> UPDATE stock_events SET synced = 1 WHERE event_id IN (...) -> COMMIT

    Note over Edge,Hub: Pull do catálogo central (Imune a Clock Skew)
    Edge->>Hub: GET /api/v1/sync/pull?since=<last_pull_server_time>
    Hub->>PG: SELECT items WHERE updated_at >= since
    Hub-->>Edge: 200 OK { server_time, items[] }
    Edge->>Edge: Atualiza catálogo local e salva server_time do Hub
```

---

### 2. Ciclo de Vida do Outbox e Backoff do Daemon Edge

```mermaid
flowchart TD
    Start(["Iniciar kestrel daemon"]) --> Wait["Aguardar --interval\n(ou sinal SIGINT/SIGTERM)"]
    Wait --> Signal{"Sinal de parada\nrecebido?"}
    Signal -- "Sim" --> Graceful["Finalizar TX ativa\nExecutar WAL checkpoint"] --> Stop(["Saída Limpa (0)"])

    Signal -- "Não" --> Query["Buscar eventos WHERE synced = 0\nORDER BY created_at, event_id\nLIMIT batch_size"]
    Query --> HasPending{"Eventos\npendentes > 0?"}

    HasPending -- "Sim" --> Push["POST /api/v1/sync/push\n(Gzip + Ed25519 + timeout 30s)"]
    Push --> PushOK{"HTTP 200 OK?"}

    PushOK -- "Sim" --> MarkSynced["TX local SQLite:\nMarcar accepted + duplicate\ncomo synced = 1"]
    MarkSynced --> ResetBackoff1["Zerar contador de falhas"]
    ResetBackoff1 --> Query

    PushOK -- "Auth 401/403" --> AuthErr["Log crítico AUTH_FAILED\nNÃO alterar dados locais"]
    AuthErr --> MaxWait["Dormir --max-backoff"] --> Wait

    PushOK -- "Rede / 5xx" --> IncFail["Incrementar consecutive_failures\nCalcular jittered exponential backoff"]
    IncFail --> SleepBackoff["Aguardar backoff\n(Operador pode exportar USB a qualquer hora)"]
    SleepBackoff --> Wait

    HasPending -- "Não" --> Pull["GET /api/v1/sync/pull?since=cursor"]
    Pull --> PullOK{"HTTP 200 OK?"}
    PullOK -- "Sim" --> UpsertCat["Upsert catálogo local\nSalvar server_time do Hub\nZerar backoff"] --> Wait
    PullOK -- "Erro" --> IncFail
```

---

### 3. Transferência Física Air-Gapped via USB (Sneakernet)

```mermaid
flowchart LR
    subgraph AirGapped["Nó de Campo Isolado (Air-Gapped)"]
        E1["1. kestrel export --out /mnt/usb/batch.json\nEscrita atômica (.tmp + fsync + rename)\nSHA-256 + assinatura Ed25519\nMantém synced = 0 (Seguro se perder o USB!)"]
        E4["4. (Opcional) kestrel ack --in /mnt/usb/receipt.json\nValida node_id e SHA-256\nMarca eventos confirmados synced = 1"]
    end

    USB1["Pendrive USB\n(Transporte Físico)"]

    subgraph Connected["Notebook Conectado ou Servidor Hub"]
        H2A["2a. Via Relay Conectado:\nkestrel relay --file batch.json\n--hub-url ... --receipt-out receipt.json"]
        H2B["2b. Direto no Host do Hub:\nkestrel-hub import --file batch.json\n--receipt-out receipt.json"]
        H3["3. Hub valida SHA-256 e Ed25519\nExecuta TX idempotente no PostgreSQL\nON CONFLICT DO NOTHING"]
    end

    E1 --> USB1
    USB1 --> H2A --> H3
    USB1 --> H2B --> H3
    H3 -. "receipt.json no retorno físico" .-> E4
```

> **Regra de Segurança**: `kestrel export` **nunca** marca eventos como `synced = 1`. Se o pendrive for perdido ou corrompido no trajeto, o próximo export ou sincronização online incluirá os mesmos eventos sem perda alguma.

---

## Modelo de Dados e Event Sourcing

```mermaid
erDiagram
    NODES ||--o{ STOCK_EVENTS : "autentica e emite"
    ITEMS ||--o{ STOCK_EVENTS : "rastreado por"

    NODES {
        text node_id PK "ex.: edge-kharkiv-01"
        text name "Nome do depósito (UTF-8 / Cirílico)"
        text role "edge | relay"
        text token_hash UK "Hash SHA-256 do Bearer token"
        text public_key "Chave pública Ed25519 fixada"
        timestamptz last_seen_at "Última sincronização autenticada"
        timestamptz revoked_at "Revogação instantânea em caso de perda"
        timestamptz created_at
    }

    ITEMS {
        uuid id PK "UUIDv7 canônico"
        text sku UK "Código normalizado ex.: MED-TQ-01"
        text name "UTF-8 / Cirílico suportado"
        text unit "unit | box | kg | L"
        timestamptz created_at
        timestamptz updated_at "Relógio do Hub para cursor pull"
    }

    STOCK_EVENTS {
        uuid event_id PK "UUIDv7 gerado na origem (Edge)"
        text node_id FK "Nó de origem"
        uuid item_id FK "Referência canônica do item"
        numeric delta_qty "Positivo = entrada, Negativo = saída"
        text reason "RESUPPLY | CONSUMED | DAMAGED | ADJUST"
        text note "Observação de campo opcional (UTF-8)"
        timestamptz created_at "Timestamp do evento no Edge (UTC)"
        timestamptz received_at "Timestamp autoritativo no Hub"
    }
```

---

## Estrutura do Repositório (Cargo Workspace)

```text
kestrel/
├── .github/workflows/
│   ├── ci.yml                  # Formatação, Clippy, testes e build Docker
│   └── release.yml             # Cross-compile Linux x86_64 e ARM64 (Raspberry Pi) + SHA256SUMS
├── Cargo.toml                  # Definição do Cargo Workspace e dependências compartilhadas
├── Dockerfile.hub              # Build multi-stage non-root para kestrel-hub
├── docker-compose.yml          # Stack local completa: PostgreSQL 16 + kestrel-hub
├── README.md                   # Documentação pública em inglês (EN-US)
├── README.uk.md                # Documentação pública em ucraniano (UK)
├── README.pt-BR.md             # Documentação pública em português (PT-BR)
├── crates/
│   ├── kestrel-core/           # Domínio puro, matemática decimal exata, DTOs, Ed25519, SHA-256
│   ├── kestrel-edge/           # Binário único CLI + daemon + Web UI offline (SQLite WAL + rust-embed)
│   └── kestrel-hub/            # Servidor REST central (Axum + PostgreSQL) + admin CLI
└── migrations/
    ├── edge/
    │   └── 001_init.sql        # Schema SQLite embarcado
    └── hub/
        ├── 001_init.sql        # Schema PostgreSQL 16 embarcado
        └── 002_ed25519_public_key.sql # Pinning de chave pública Ed25519 por nó
```

### Stack Tecnológica

| Camada | Tecnologia | Motivo |
| :--- | :--- | :--- |
| **Linguagem** | Rust (Cargo Workspace) | Segurança de memória, baixíssimo consumo de RAM/CPU e binários únicos estáticos |
| **Runtime Assíncrono** | `tokio` | Timers do daemon, graceful shutdown (`SIGINT`/`SIGTERM`), servidor Axum |
| **Persistência Edge** | `sqlx` + SQLite (`WAL` + `synchronous=FULL`) | Tolerância a queda de energia sem depender de serviços externos |
| **Persistência Hub** | `sqlx` + PostgreSQL 16 | Transações ACID, ingestão concorrente multi-nó, `ON CONFLICT DO NOTHING` |
| **HTTP / TLS / UI** | `axum` / `reqwest` (`rustls-tls`, `gzip`) / `rust-embed` | TLS 100% Rust sem OpenSSL (cross-compile ARM64 limpo) + Web UI embutida |
| **Criptografia & Matemática** | `ed25519-dalek`, `sha2`, `uuid` (`v7`), `rust_decimal` | Assinatura de lotes, IDs ordenáveis descentralizados e precisão decimal exata |

---

## Guia de Início Rápido

### A. Implantando um Nó de Campo Edge (100% Offline)

#### Opção 1 — Baixar Binário Estático Pré-Compilado (Recomendado para Campo)

Baixe o binário oficial diretamente de [GitHub Releases](https://github.com/tlsilva89/kestrel/releases/latest) (sem precisar de Rust ou Docker):

```bash
# Raspberry Pi 3/4/5 (binário estático ARM64 musl — ~3.8 MB)
curl -fLO https://github.com/tlsilva89/kestrel/releases/latest/download/kestrel-edge-linux-arm64-raspberrypi-static-musl.tar.gz
curl -fLO https://github.com/tlsilva89/kestrel/releases/latest/download/SHA256SUMS.txt
sha256sum -c --ignore-missing SHA256SUMS.txt
tar -xzf kestrel-edge-linux-arm64-raspberrypi-static-musl.tar.gz
sudo mv kestrel /usr/local/bin/kestrel

# Servidores e notebooks Linux x86_64 (binário estático musl — ~4.0 MB)
curl -fLO https://github.com/tlsilva89/kestrel/releases/latest/download/kestrel-edge-linux-x86_64-static-musl.tar.gz
curl -fLO https://github.com/tlsilva89/kestrel/releases/latest/download/SHA256SUMS.txt
sha256sum -c --ignore-missing SHA256SUMS.txt
tar -xzf kestrel-edge-linux-x86_64-static-musl.tar.gz
sudo mv kestrel /usr/local/bin/kestrel
```

#### Opção 2 — Compilar a partir do Código-Fonte

```bash
cargo build --release -p kestrel-edge
# Binário gerado: ./target/release/kestrel
```

Inicialize o depósito de campo e opere 100% desconectado:

```bash
# 1. Inicializa SQLite em modo WAL e gera par de chaves Ed25519
kestrel init --node-id edge-kharkiv-01 --db ./kestrel.db

# 2. Cadastra itens no catálogo local (UTF-8 / Cirílico ucraniano suportado)
kestrel item add --db ./kestrel.db --sku MED-TQ-01 --name "Турнікет CAT Gen 7" --unit unit
kestrel item add --db ./kestrel.db --sku FUEL-DSL-01 --name "Дизельне паливо" --unit L

# 3. Registra eventos imutáveis offline
kestrel stock move --db ./kestrel.db \
  --sku MED-TQ-01 --qty 50 --reason RESUPPLY --note "Comboio humanitário #4"

kestrel stock move --db ./kestrel.db \
  --sku MED-TQ-01 --qty -4 --reason CONSUMED --note "Equipe médica B / Бригада Б"

# 4. Consulta o saldo calculado via SUM(delta_qty)
kestrel stock balance --db ./kestrel.db
```

---

### B. Subindo o Servidor Central Hub (Docker Compose)

Crie o arquivo de ambiente a partir do template e defina uma senha real
(`.env` é ignorado pelo Git e nunca deve ser commitado):

```bash
cp .env.example .env
# Edite .env: troque POSTGRES_PASSWORD por um valor forte, ex.: openssl rand -hex 32
```

O Compose usa defaults de desenvolvimento se você pular esse passo, mas **nunca
exponha um Hub fora do localhost sem definir seu próprio `POSTGRES_PASSWORD`**.

```bash
docker compose up --build -d
curl -s http://localhost:8080/health
```

---

### C. Provisionando Nós, Sync, Web UI e Ed25519

```bash
# 1. Exibir a chave pública Ed25519 do nó de campo
kestrel key show --db ./kestrel.db

# 2. Provisionar o nó no Hub fixando a chave pública Ed25519 (o token aparece uma única vez)
docker compose exec hub kestrel-hub node add \
  --node-id edge-kharkiv-01 \
  --name "Польовий склад Харків #1" \
  --public-key <chave-hex-64-caracteres>

# 3. Executar um ciclo de sincronização Push + Pull
export KESTREL_TOKEN="kstr_seu_token"
kestrel sync --db ./kestrel.db --hub-url http://localhost:8080

# 4. Rodar o daemon em segundo plano servindo a Web UI offline para tablets na LAN
kestrel daemon \
  --db ./kestrel.db \
  --hub-url http://localhost:8080 \
  --token-file /etc/kestrel/node.token \
  --interval 30s \
  --max-backoff 5m \
  --ui-bind 0.0.0.0:3000

# Ou servir apenas a Web UI offline (EN / Українська) em depósitos sem Hub:
kestrel ui --db ./kestrel.db --bind 0.0.0.0:3000
```

---

### D. Transferência Sneakernet (Quando Não Há Rede)

```bash
# 1. No nó air-gapped: exporta lote assinado (Ed25519 + SHA-256) sem marcar synced = 1
kestrel export --db ./kestrel.db --out /mnt/usb/edge-kharkiv-01.batch.json

# 2a. Em um notebook conectado (com token de role relay):
kestrel relay \
  --file /mnt/usb/edge-kharkiv-01.batch.json \
  --hub-url https://hub.example.org \
  --token-file ./relay.token \
  --receipt-out /mnt/usb/edge-kharkiv-01.receipt.json

# 2b. OU diretamente no servidor do Hub:
docker compose exec -T hub kestrel-hub import \
  --file /path/to/edge-kharkiv-01.batch.json \
  --receipt-out /path/to/edge-kharkiv-01.receipt.json

# 3. (Opcional) De volta ao nó de campo: confirma o recibo e marca synced = 1
kestrel ack --db ./kestrel.db --in /mnt/usb/edge-kharkiv-01.receipt.json
```

---

## Referência da CLI

### `kestrel` (`kestrel-edge`)

| Comando | Descrição |
| :--- | :--- |
| `kestrel init --node-id <id> --db <path>` | Cria o SQLite WAL, aplica migrations, grava `node_id` e gera par de chaves Ed25519. |
| `kestrel key show` | Exibe a chave pública Ed25519 (64 chars hex) para fixação no Hub. |
| `kestrel ui --bind <addr>` | Serve a Web UI offline bilíngue (EN / Українська) para tablets na LAN local. |
| `kestrel item add --sku <sku> --name <name> --unit <unit>` | Cadastra item offline com UUIDv7 local. |
| `kestrel item list [--search <text>]` | Lista itens do catálogo local. |
| `kestrel stock move --sku <sku> --qty <n> --reason <r> [--note <txt>] [--no-negative]` | Grava evento imutável (`RESUPPLY`, `CONSUMED`, `DAMAGED`, `ADJUST`) com `synced = 0`. |
| `kestrel stock balance [--sku <sku>] [--only-negative]` | Calcula o saldo atual via `SUM(delta_qty)` e exibe eventos pendentes. |
| `kestrel stock history [--sku <sku>] [--limit <n>]` | Exibe o histórico recente de eventos imutáveis. |
| `kestrel export --out <batch.json>` | Exporta atomicamente eventos pendentes com SHA-256 + Ed25519 (`synced` continua `0`). |
| `kestrel ack --in <receipt.json>` | Valida recibo do Hub e marca eventos confirmados como `synced = 1`. |
| `kestrel relay --file <batch.json> --hub-url <url> [--receipt-out <file>]` | Envia arquivo `batch.json` vindo de pendrive ao Hub via HTTP. |
| `kestrel sync --hub-url <url> [--batch-size 500]` | Executa um ciclo completo de Push assinado em chunks + Pull por cursor. |
| `kestrel daemon --hub-url <url> [--interval 30s] [--max-backoff 5m] [--ui-bind <addr>]` | Worker contínuo com jittered exponential backoff, graceful shutdown e Web UI opcional. |

### `kestrel-hub`

| Comando | Descrição |
| :--- | :--- |
| `kestrel-hub serve` | Roda migrations PostgreSQL embarcadas e inicia o servidor Axum. |
| `kestrel-hub node add --node-id <id> --name <name> [--role edge\|relay] [--public-key <hex>]` | Registra nó, salva hash SHA-256 do Bearer token e chave pública Ed25519 opcional. |
| `kestrel-hub node set-key --node-id <id> --public-key <hex>` | Fixa ou atualiza a chave pública Ed25519 do nó. |
| `kestrel-hub node list` | Lista nós cadastrados, roles, status Ed25519 e `last_seen_at`. |
| `kestrel-hub node rotate --node-id <id>` | Rotaciona imediatamente o Bearer token do nó. |
| `kestrel-hub node revoke --node-id <id>` | Revoga na hora o acesso de um dispositivo perdido/comprometido. |
| `kestrel-hub import --file <batch.json> [--receipt-out <file>]` | Valida SHA-256 e Ed25519 e ingere o lote Sneakernet direto no PostgreSQL. |

---

## Referência da API REST

Todos os endpoints `/api/v1/*` exigem `Authorization: Bearer <token>`.

| Método | Endpoint | Auth | Descrição |
| :--- | :--- | :---: | :--- |
| `GET` | `/health` | Público | Verifica saúde da API e conectividade ativa com PostgreSQL (`SELECT 1`). |
| `POST` | `/api/v1/sync/push` | Bearer | Recebe lote em chunks (com assinatura Ed25519 e resolução canônica por `SKU`), usando `ON CONFLICT (event_id) DO NOTHING`. |
| `GET` | `/api/v1/sync/pull?since=<iso>` | Bearer | Retorna novos/atualizados itens desde `since` com `server_time` autoritativo. |
| `GET` | `/api/v1/inventory` | Bearer | Retorna saldo consolidado global por SKU e discriminado por nó (`?sku=`, `?node_id=`). |

---

## Verificação de Resiliência, Segurança e Teste de Caos

Todas as garantias abaixo têm teste automatizado. As suítes que dependem de banco
são `#[ignore]` por padrão — um `cargo test --workspace` puro as reporta como
*ignored*, nunca como aprovadas — e o CI as executa a cada push contra um
container de serviço PostgreSQL 16.

```bash
# Testes unitários e offline: sem banco, sem rede, sem Docker.
cargo test --workspace

# Suítes com banco: API do Hub, auth, idempotência, caos e Sneakernet.
docker compose up -d postgres
export KESTREL_TEST_DATABASE_URL="postgres://kestrel:kestrel_dev_password@localhost:5432/kestrel_hub"
cargo test -p kestrel-hub  --test hub_integration    -- --include-ignored
cargo test -p kestrel-edge --test chaos_convergence  -- --include-ignored
```

O teste de caos é o ponta a ponta: ele dirige o cliente de sync real do edge por
HTTP real contra um Hub real, provando que uma sincronização falha nunca marca
evento como sincronizado, que `0.1 + 0.2` continua exatamente `0.3` após o
trajeto SQLite → HTTP → `NUMERIC(18,4)`, e que ressincronizar não soma nada.

### Verificação manual

1. **Prova de Idempotência**: Envie o mesmo lote JSON duas vezes — o segundo envio retorna os IDs em `duplicate_event_ids` e o saldo em `/api/v1/inventory` não sofre duplicação.
2. **Teste de Caos Multi-Nó Offline**: Pare o Hub (`docker compose stop hub`), opere dois nós Edge independentemente offline (inclusive cadastrando o mesmo `SKU` em ambos), religue o Hub, sincronize e valide a convergência exata.
3. **Segurança & Anti-Fraude**: Requisições sem token ou revogadas retornam `401`; tentativas de spoofing de `node_id` ou lotes sem assinatura / adulterados para nós com Ed25519 fixado são bloqueados (`403` / erro de verificação).

---

## Roadmap e Versões Implementadas

- **`v1.0` (Implementado)**: `kestrel-edge` offline-first (SQLite WAL + CLI + daemon), `kestrel-hub` (Axum + PostgreSQL 16 + Docker Compose), sync idempotente em chunks e Sneakernet USB.
- **`v1.1` (Implementado)**: Interface Web Embarcada offline e bilíngue (**English / Українська**) para tablets na LAN local (`axum` + `rust-embed`).
- **`v1.2` (Implementado)**: CI no GitHub Actions e cross-compilation automática de binários para Raspberry Pi ARM64 e Linux x86_64 com `SHA256SUMS.txt`.
- **`v2.0` (Implementado)**: Assinatura criptográfica **Ed25519** em todos os lotes HTTP e Sneakernet USB, com pinning de chaves públicas no Hub.

---

## Licença

Copyright (c) 2026 Thiago Luciano.

Dupla licença à sua escolha:

- **MIT License** — veja [LICENSE-MIT](LICENSE-MIT)
- **Apache License, Version 2.0** — veja [LICENSE-APACHE](LICENSE-APACHE)

Salvo declaração explícita em contrário, qualquer contribuição submetida
intencionalmente para inclusão neste trabalho, conforme definido na licença
Apache-2.0, será duplamente licenciada como acima, sem termos adicionais.
