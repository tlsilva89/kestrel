# Kestrel

**Автономний (Offline-First) рушій синхронізації обліку запасів та логістики на Rust**

<p align="left">
  <strong>Мови:</strong>
  <a href="README.md">English (EN-US)</a> ·
  <a href="README.uk.md">Українська (UK)</a> ·
  <a href="README.pt-BR.md">Português (PT-BR)</a>
</p>

> Створено для критично важливої польової логістики в Україні та інших кризових або автономних регіонах з відключеннями електроенергії, нестабільним чи приглушеним зв’язком, скромним апаратним забезпеченням на периферії та ізольованими передовими складами (air-gapped).

[![CI](https://github.com/tlsilva89/kestrel/actions/workflows/ci.yml/badge.svg)](https://github.com/tlsilva89/kestrel/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/tlsilva89/kestrel?label=release)](https://github.com/tlsilva89/kestrel/releases/latest)
[![Мова: Rust](https://img.shields.io/badge/language-Rust-orange.svg)](#технологічний-стек)
[![Архітектура: Offline-First](https://img.shields.io/badge/architecture-Offline--First%20%7C%20Event%20Sourcing-blue.svg)](#архітектура-системи)
[![БД Edge: SQLite WAL](https://img.shields.io/badge/edge%20db-SQLite%20WAL-003B57.svg)](#модель-даних-та-event-sourcing)
[![БД Hub: PostgreSQL 16](https://img.shields.io/badge/hub%20db-PostgreSQL%2016-336791.svg)](#модель-даних-та-event-sourcing)
[![Ліцензія: MIT / Apache-2.0](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-green.svg)](#ліцензія)

---

## Зміст

1. [Чому Kestrel?](#чому-kestrel)
2. [Ключові інженерні гарантії](#ключові-інженерні-гарантії)
3. [Архітектура системи](#архітектура-системи)
4. [Наскрізні робочі процеси](#наскрізні-робочі-процеси)
   - [Гарантована синхронізація Push/Pull та ідемпотентність](#1-гарантована-синхронізація-pushpull-та-ідемпотентність)
   - [Життєвий цикл Outbox та Backoff демона Edge](#2-життєвий-цикл-outbox-та-backoff-демона-edge)
   - [Офлайн-перенесення через USB (Sneakernet)](#3-офлайн-перенесення-через-usb-sneakernet)
5. [Модель даних та Event Sourcing](#модель-даних-та-event-sourcing)
6. [Структура репозиторію (Cargo Workspace)](#структура-репозиторію-cargo-workspace)
7. [Швидкий старт](#швидкий-старт)
   - [Польовий вузол Edge (100% офлайн)](#а-розгортання-польового-вузла-edge-100-офлайн)
   - [Центральний сервер Hub (Docker Compose)](#б-запуск-центрального-сервера-hub-docker-compose)
   - [Реєстрація вузлів, синхронізація, Web UI та Ed25519](#в-реєстрація-вузлів-синхронізація-web-ui-та-ed25519)
   - [Передача даних через USB (Sneakernet)](#г-передача-через-usb-sneakernet-за-повної-відсутності-мережі)
8. [Довідник CLI](#довідник-cli)
9. [Довідник REST API](#довідник-rest-api)
10. [Перевірка відмовостійкості, безпеки та хаос-тестування](#перевірка-відмовостійкості-безпеки-та-хаос-тестування)
11. [Дорожня карта та реалізовані версії](#дорожня-карта-та-реалізовані-версії)
12. [Ліцензія](#ліцензія)

---

## Чому Kestrel?

Хмарні системи обліку запасів перестають працювати одразу, коли зникає мобільний зв’язок, падає канал Starlink, вимикають світло або передовий склад працює на генераторах і зарядних станціях.

**Kestrel** вирішує облік польового постачання в реальних умовах:

- **100% автономні польові вузли (`kestrel-edge`)**: Компілюється в один легкий бінарний файл Rust із вбудованим SQLite та вбудованим офлайн Web UI. У полі не потрібен Docker, інтернет або зовнішній сервер БД — ідеально для Raspberry Pi, міні-ПК і захищених ноутбуків на Linux.
- **Незмінний журнал подій (Event Sourcing)**: Kestrel **ніколи не перезаписує залишки напряму**. Кожен рух запасів (`+50` надходження, `-2` витрачено, `-1` пошкоджено) записується як незмінна подія з локально згенерованим **UUIDv7**. Поточний залишок завжди обчислюється як `SUM(delta_qty)`.
- **Ідемпотентна збіжність**: Якщо зв’язок обірветься під час передачі й той самий пакет буде відправлено повторно п’ять разів — або доставлено спочатку на USB-флешці, а потім по мережі — Центральний Hub (`kestrel-hub`) відфільтрує дублікати за `event_id` (`ON CONFLICT DO NOTHING`) і збереже точний залишок.
- **Готовність до Sneakernet (USB)**: За повної відсутності інтернету оператори експортують очікуючі зміни у JSON-пакет із контрольною сумою **SHA-256** та криптографічним підписом **Ed25519** на USB-накопичувач.
- **Повна підтримка української мови (UTF-8 / Кирилиця)**: Назви товарів, одиниці виміру, примітки, назви вузлів і вбудований планшетний Web UI (`English / Українська`) нативно підтримують українську кирилицю в SQLite, PostgreSQL, JSON і CLI.

---

## Ключові інженерні гарантії

| Ризик у польових умовах | Як Kestrel забезпечує захист |
| :--- | :--- |
| **Раптові відключення світла (блекаути)** | SQLite на Edge працює у режимі `WAL` із `PRAGMA synchronous = FULL`, `foreign_keys = ON` та `busy_timeout = 5000`. Експорт на USB виконується атомарно (`.tmp` + `fsync` + `rename`). |
| **Обриви зв’язку та дублювання пакетів** | Патерн Outbox із UUIDv7 `event_id`. Hub вставляє події через `ON CONFLICT (event_id) DO NOTHING`. Edge позначає `synced = 1` **лише** для явно підтверджених ID в одній локальній транзакції. |
| **Конфлікти каталогу, створеного офлайн** | Пакети `push` містять метадані використаних позицій. Якщо два офлайн-вузли незалежно створять однаковий `SKU`, Hub канонічно узгодить їх за `SKU` без помилок зовнішнього ключа (FK). |
| **Тривалі періоди офлайн і повільні канали** | Очікуючі події надсилаються впорядкованими порціями (за замовчуванням `500` подій за запит) із підтримкою стиснення `gzip` та явними таймаутами HTTP. |
| **Лавинне навантаження після відновлення зв’язку** | `kestrel daemon` використовує **експоненціальний backoff із jitter**, щоб десятки вузлів не перевантажили Hub в одну секунду після відновлення Starlink/4G. |
| **Збій годинника на Raspberry Pi (без RTC)** | `GET /api/v1/sync/pull` просуває курсор Edge виключно за **авторитетним `server_time` Hub**, а не за локальним годинником пристрою. |
| **Компрометація пристрою або підміна флешки** | Bearer-токени зберігаються лише у вигляді хешів `SHA-256` і перевіряються за сталий час (`ConstantTimeEq`); токени прив’язані до `node_id` і миттєво відкликаються. Кожен вузол генерує пару ключів **Ed25519** під час `init` і підписує всі HTTP-пакети та USB-експорти; при фіксації ключа на Hub (`node set-key`) непідписані або підроблені пакети блокуються. |
| **Похибки чисел із плаваючою комою** | Арифметика використовує точні десяткові числа (`rust_decimal` / PostgreSQL `NUMERIC(18, 4)`), тож дробові запаси (літри дизелю, кілограми) ніколи не мають похибки `0.1 + 0.2 != 0.3`. |
| **Термінова видача до внесення приходу** | Від’ємний залишок дозволений за замовчуванням із чітким попередженням оператору (щоб ПЗ не блокувало критичну видачу в полі), з опційним суворим прапорцем `--no-negative`. |

---

## Архітектура системи

Kestrel використовує **гібридну архітектуру Edge–Hub**, що відокремлює повністю автономну роботу на місцях від надійної централізованої консолідації.

```mermaid
flowchart LR
    subgraph Field["Польові операції (Нестабільний зв'язок / Air-Gapped)"]
        direction TB
        subgraph EdgeA["Вузол Edge A (напр., edge-kharkiv-01)"]
            CLIA["kestrel CLI / Daemon / Web UI (Rust)"]
            DBA[("SQLite (WAL + Outbox)\nsynced = 0 -> 1")]
            CLIA <--> DBA
        end

        subgraph EdgeB["Вузол Edge B (напр., edge-dnipro-02)"]
            CLIB["kestrel CLI / Daemon / Web UI (Rust)"]
            DBB[("SQLite (WAL + Outbox)\nsynced = 0 -> 1")]
            CLIB <--> DBB
        end
    end

    subgraph Transport["Відмовостійкий транспортний рівень"]
        direction TB
        NET["HTTPS / JSON Дельта-синхронізація\n(Чанки + Gzip + Ed25519 + Backoff)"]
        USB["Резерв Sneakernet (USB)\nbatch.json + SHA-256 + Ed25519 + receipt.json"]
    end

    subgraph Central["Центральна інфраструктура Hub (Docker)"]
        direction TB
        HUB["Сервер Kestrel Hub\nREST API (Axum)\nBearer Auth + Ed25519 Pinning\nON CONFLICT DO NOTHING"]
        PG[("PostgreSQL 16\nКонсолідований незмінний журнал\n(Docker Volume: pgdata)")]
        HUB <--> PG
    end

    EdgeA -- "Онлайн-синхронізація" --> NET
    EdgeB -- "Онлайн-синхронізація" --> NET
    EdgeA -. "Офлайн-експорт" .-> USB
    EdgeB -. "Офлайн-експорт" .-> USB

    NET -- "POST /api/v1/sync/push\nGET /api/v1/sync/pull" --> HUB
    USB -. "kestrel relay / kestrel-hub import" .-> HUB
```

---

## Наскрізні робочі процеси

### 1. Гарантована синхронізація Push/Pull та ідемпотентність

```mermaid
sequenceDiagram
    autonumber
    actor Op as Оператор у полі
    participant Edge as kestrel-edge (SQLite WAL)
    participant Hub as kestrel-hub (Axum)
    participant PG as PostgreSQL 16

    Note over Op,Edge: Польовий склад повністю без інтернету
    Op->>Edge: kestrel stock move --sku MED-TQ-01 --qty -2 --reason CONSUMED
    Edge->>Edge: Генерація UUIDv7 event_id\nINSERT stock_events (synced = 0)\nPRAGMA synchronous = FULL
    Edge-->>Op: Записано (-2.0). Локальний залишок оновлено.

    Note over Edge,Hub: Зв'язок з'явився (Starlink / 4G) — Спроба №1
    Edge->>Hub: POST /api/v1/sync/push\nAuthorization: Bearer <token>\n{node_id, items[], events[UUIDv7], signature}
    Hub->>PG: BEGIN TX
    Hub->>PG: Перевірка підпису Ed25519 + Upsert items ON CONFLICT (sku) DO NOTHING
    Hub->>PG: INSERT stock_events ON CONFLICT (event_id) DO NOTHING
    Hub->>PG: COMMIT TX
    Hub--xEdge: Обрив з'єднання ДО отримання ACK!

    Note over Edge: На Edge досі synced = 0 -> Повтор із jittered backoff

    Note over Edge,Hub: Спроба №2 (Повтор того самого пакета)
    Edge->>Hub: POST /api/v1/sync/push (той самий event_id=UUIDv7)
    Hub->>PG: INSERT ... ON CONFLICT (event_id) DO NOTHING (0 нових рядків)
    Hub-->>Edge: 200 OK { accepted: [], duplicate: [UUIDv7], server_time }
    Edge->>Edge: BEGIN TX -> UPDATE stock_events SET synced = 1 WHERE event_id IN (...) -> COMMIT

    Note over Edge,Hub: Завантаження оновлень каталогу (стійке до збою годинника)
    Edge->>Hub: GET /api/v1/sync/pull?since=<last_pull_server_time>
    Hub->>PG: SELECT items WHERE updated_at >= since
    Hub-->>Edge: 200 OK { server_time, items[] }
    Edge->>Edge: Оновлення локального каталогу та збереження server_time
```

---

### 2. Життєвий цикл Outbox та Backoff демона Edge

```mermaid
flowchart TD
    Start(["Запуск kestrel daemon"]) --> Wait["Очікування --interval\n(або сигналу SIGINT/SIGTERM)"]
    Wait --> Signal{"Отримано сигнал\nзавершення?"}
    Signal -- "Так" --> Graceful["Завершити активну TX\nВиконати WAL checkpoint"] --> Stop(["Чистий вихід (0)"])

    Signal -- "Ні" --> Query["Вибірка подій WHERE synced = 0\nORDER BY created_at, event_id\nLIMIT batch_size"]
    Query --> HasPending{"Є очікуючі\nподії?"}

    HasPending -- "Так" --> Push["POST /api/v1/sync/push\n(Gzip + Ed25519 + таймаут 30s)"]
    Push --> PushOK{"HTTP 200 OK?"}

    PushOK -- "Так" --> MarkSynced["Локальна TX SQLite:\nПозначити accepted + duplicate\nяк synced = 1"]
    MarkSynced --> ResetBackoff1["Скинути лічильник помилок у 0"]
    ResetBackoff1 --> Query

    PushOK -- "Auth 401/403" --> AuthErr["Записати критичний лог AUTH_FAILED\nНЕ змінювати локальні дані"]
    AuthErr --> MaxWait["Пауза --max-backoff"] --> Wait

    PushOK -- "Мережа / 5xx" --> IncFail["Збільшити consecutive_failures\nОбчислити jittered exponential backoff"]
    IncFail --> SleepBackoff["Очікування backoff\n(Оператор може експортувати USB у будь-який момент)"]
    SleepBackoff --> Wait

    HasPending -- "Ні" --> Pull["GET /api/v1/sync/pull?since=cursor"]
    Pull --> PullOK{"HTTP 200 OK?"}
    PullOK -- "Так" --> UpsertCat["Оновити каталог товарів\nЗберегти server_time Hub\nСкинути backoff"] --> Wait
    PullOK -- "Помилка" --> IncFail
```

---

### 3. Офлайн-перенесення через USB (Sneakernet)

```mermaid
flowchart LR
    subgraph AirGapped["Ізольований польовий вузол (Air-Gapped)"]
        E1["1. kestrel export --out /mnt/usb/batch.json\nАтомарний запис (.tmp + fsync + rename)\nSHA-256 + підпис Ed25519\nЗалишає synced = 0 (Безпечно при втраті USB!)"]
        E4["4. (Опційно) kestrel ack --in /mnt/usb/receipt.json\nПеревіряє node_id та SHA-256\nПозначає підтверджені події synced = 1"]
    end

    USB1["USB-флешка\n(Фізичний кур'єр)"]

    subgraph Connected["Ноутбук з інтернетом або сервер Hub"]
        H2A["2a. Через Relay із мережею:\nkestrel relay --file batch.json\n--hub-url ... --receipt-out receipt.json"]
        H2B["2b. Напряму на сервері Hub:\nkestrel-hub import --file batch.json\n--receipt-out receipt.json"]
        H3["3. Hub перевіряє SHA-256 та Ed25519\nВиконує ідемпотентну TX PostgreSQL\nON CONFLICT DO NOTHING"]
    end

    E1 --> USB1
    USB1 --> H2A --> H3
    USB1 --> H2B --> H3
    H3 -. "receipt.json зі зворотним кур'єром" .-> E4
```

> **Правило безпеки**: `kestrel export` **ніколи** не змінює `synced` на `1`. Якщо флешку загублено або пошкоджено в дорозі, наступний експорт або онлайн-синхронізація збереже всі події без втрат.

---

## Модель даних та Event Sourcing

```mermaid
erDiagram
    NODES ||--o{ STOCK_EVENTS : "автентифікує та створює"
    ITEMS ||--o{ STOCK_EVENTS : "обліковується через"

    NODES {
        text node_id PK "напр. edge-kharkiv-01"
        text name "Назва складу (UTF-8 / Кирилиця)"
        text role "edge | relay"
        text token_hash UK "SHA-256 хеш Bearer-токена"
        text public_key "Закріплений публічний ключ Ed25519"
        timestamptz last_seen_at "Час останньої синхронізації"
        timestamptz revoked_at "Миттєве відкликання при втраті пристрою"
        timestamptz created_at
    }

    ITEMS {
        uuid id PK "Канонічний UUIDv7"
        text sku UK "Нормалізований код напр. MED-TQ-01"
        text name "Повна підтримка UTF-8 / Української"
        text unit "unit | box | kg | L"
        timestamptz created_at
        timestamptz updated_at "Серверний час Hub для курсора pull"
    }

    STOCK_EVENTS {
        uuid event_id PK "UUIDv7 згенерований на Edge"
        text node_id FK "Вузол-джерело"
        uuid item_id FK "Канонічне посилання на товар"
        numeric delta_qty "Плюс = надходження, Мінус = витрата"
        text reason "RESUPPLY | CONSUMED | DAMAGED | ADJUST"
        text note "Опційна примітка (UTF-8)"
        timestamptz created_at "Час події на Edge (ISO-8601 UTC)"
        timestamptz received_at "Авторитетний час прийому на Hub"
    }
```

---

## Структура репозиторію (Cargo Workspace)

```text
kestrel/
├── .github/workflows/
│   ├── ci.yml                  # Перевірка rustfmt, Clippy, тестів і збірки Docker
│   └── release.yml             # Крос-компіляція Linux x86_64 і ARM64 (Raspberry Pi) + SHA256SUMS
├── Cargo.toml                  # Опис Cargo Workspace і спільних залежностей
├── Dockerfile.hub              # Багатоетапна збірка (non-root) для kestrel-hub
├── docker-compose.yml          # Повний локальний стек: PostgreSQL 16 + kestrel-hub
├── README.md                   # Документація англійською (EN-US)
├── README.uk.md                # Документація українською (UK)
├── README.pt-BR.md             # Документація португальською (PT-BR)
├── crates/
│   ├── kestrel-core/           # Чиста доменна логіка, десяткова математика, DTO, Ed25519, SHA-256
│   ├── kestrel-edge/           # Єдиний бінарник CLI + daemon + офлайн Web UI (SQLite WAL + rust-embed)
│   └── kestrel-hub/            # Центральний REST-сервер (Axum + PostgreSQL) + admin CLI
└── migrations/
    ├── edge/
    │   └── 001_init.sql        # Вбудована схема SQLite
    └── hub/
        ├── 001_init.sql        # Вбудована схема PostgreSQL 16
        └── 002_ed25519_public_key.sql # Фіксація публічного ключа Ed25519 для вузлів
```

### Технологічний стек

| Рівень | Технологія | Переваги |
| :--- | :--- | :--- |
| **Мова** | Rust (Cargo Workspace) | Безпека пам’яті, мінімальне споживання RAM/CPU, один статичний бінарний файл |
| **Асинхронний рушій** | `tokio` | Таймери демона, коректне завершення (`SIGINT`/`SIGTERM`), сервер Axum |
| **Сховище Edge** | `sqlx` + SQLite (`WAL` + `synchronous=FULL`) | Стійкість до раптового зникнення живлення без зовнішніх сервісів |
| **Сховище Hub** | `sqlx` + PostgreSQL 16 | ACID-транзакції, паралельний прийом із десятків вузлів, `ON CONFLICT DO NOTHING` |
| **HTTP / TLS / UI** | `axum` / `reqwest` (`rustls-tls`, `gzip`) / `rust-embed` | Чистий Rust TLS без OpenSSL (легка крос-компіляція ARM64) + вбудований Web UI |
| **Криптографія та математика** | `ed25519-dalek`, `sha2`, `uuid` (`v7`), `rust_decimal` | Підпис пакетів, децентралізовані впорядковані ID та точні десяткові залишки |

---

## Швидкий старт

### А. Розгортання польового вузла Edge (100% офлайн)

#### Варіант 1 — Завантажити готовий статичний бінарний файл (Рекомендовано для поля)

Завантажте останній перевірений бінарник із [GitHub Releases](https://github.com/tlsilva89/kestrel/releases/latest) (не потребує Rust або Docker):

```bash
# Raspberry Pi 3/4/5 (ARM64 статичний musl бінарник — ~3.8 MB)
curl -fLO https://github.com/tlsilva89/kestrel/releases/latest/download/kestrel-edge-linux-arm64-raspberrypi-static-musl.tar.gz
curl -fLO https://github.com/tlsilva89/kestrel/releases/latest/download/SHA256SUMS.txt
sha256sum -c --ignore-missing SHA256SUMS.txt
tar -xzf kestrel-edge-linux-arm64-raspberrypi-static-musl.tar.gz
sudo mv kestrel /usr/local/bin/kestrel

# Сервери та польові ноутбуки Linux x86_64 (статичний musl бінарник — ~4.0 MB)
curl -fLO https://github.com/tlsilva89/kestrel/releases/latest/download/kestrel-edge-linux-x86_64-static-musl.tar.gz
curl -fLO https://github.com/tlsilva89/kestrel/releases/latest/download/SHA256SUMS.txt
sha256sum -c --ignore-missing SHA256SUMS.txt
tar -xzf kestrel-edge-linux-x86_64-static-musl.tar.gz
sudo mv kestrel /usr/local/bin/kestrel
```

#### Варіант 2 — Збірка з вихідного коду

```bash
cargo build --release -p kestrel-edge
# Готовий файл: ./target/release/kestrel
```

Ініціалізуйте базу польового складу та працюйте 100% офлайн:

```bash
# 1. Ініціалізація SQLite у режимі WAL + генерація пари ключів Ed25519
kestrel init --node-id edge-kharkiv-01 --db ./kestrel.db

# 2. Реєстрація позицій у локальному каталозі
kestrel item add --db ./kestrel.db --sku MED-TQ-01 --name "Турнікет CAT Gen 7" --unit unit
kestrel item add --db ./kestrel.db --sku FUEL-DSL-01 --name "Дизельне паливо" --unit L

# 3. Запис незмінних подій руху запасів офлайн
kestrel stock move --db ./kestrel.db \
  --sku MED-TQ-01 --qty 50 --reason RESUPPLY --note "Конвой підтримки №4"

kestrel stock move --db ./kestrel.db \
  --sku MED-TQ-01 --qty -4 --reason CONSUMED --note "Медична бригада Б"

# 4. Перевірка поточних залишків (SUM(delta_qty))
kestrel stock balance --db ./kestrel.db
```

---

### Б. Запуск центрального сервера Hub (Docker Compose)

Спочатку створіть файл середовища з шаблону та задайте справжній пароль
(`.env` ігнорується Git і ніколи не комітиться):

```bash
cp .env.example .env
# Відредагуйте .env: замініть POSTGRES_PASSWORD надійним значенням, напр.: openssl rand -hex 32
```

Якщо пропустити цей крок, Compose використає типові значення для розробки, але
**ніколи не відкривайте Hub поза localhost без власного `POSTGRES_PASSWORD`**.

```bash
docker compose up --build -d
curl -s http://localhost:8080/health
```

---

### В. Реєстрація вузлів, синхронізація, Web UI та Ed25519

```bash
# 1. Отримайте публічний ключ Ed25519 польового вузла
kestrel key show --db ./kestrel.db

# 2. Зареєструйте вузол на Hub із закріпленим ключем Ed25519 (токен показується один раз!)
docker compose exec hub kestrel-hub node add \
  --node-id edge-kharkiv-01 \
  --name "Польовий склад Харків #1" \
  --public-key <64-символьний-hex-ключ>

# 3. Одноразова синхронізація Push + Pull
export KESTREL_TOKEN="kstr_ваш_токен"
kestrel sync --db ./kestrel.db --hub-url http://localhost:8080

# 4. Фоновий демон із вбудованим планшетним Web UI у локальній мережі (LAN)
kestrel daemon \
  --db ./kestrel.db \
  --hub-url http://localhost:8080 \
  --token-file /etc/kestrel/node.token \
  --interval 30s \
  --max-backoff 5m \
  --ui-bind 0.0.0.0:3000

# Або лише автономний планшетний Web UI на повністю ізольованому складі (без Hub):
kestrel ui --db ./kestrel.db --bind 0.0.0.0:3000
```

---

### Г. Передача через USB (Sneakernet) за повної відсутності мережі

```bash
# 1. На ізольованому вузлі: експорт підписаного Ed25519 пакета на USB (synced лишається 0)
kestrel export --db ./kestrel.db --out /mnt/usb/edge-kharkiv-01.batch.json

# 2a. На ноутбуці з інтернетом (через Relay-токен):
kestrel relay \
  --file /mnt/usb/edge-kharkiv-01.batch.json \
  --hub-url https://hub.example.org \
  --token-file ./relay.token \
  --receipt-out /mnt/usb/edge-kharkiv-01.receipt.json

# 2b. АБО напряму на сервері Hub:
docker compose exec -T hub kestrel-hub import \
  --file /path/to/edge-kharkiv-01.batch.json \
  --receipt-out /path/to/edge-kharkiv-01.receipt.json

# 3. (Опційно) На польовому вузлі після повернення флешки: підтвердження отримання
kestrel ack --db ./kestrel.db --in /mnt/usb/edge-kharkiv-01.receipt.json
```

---

## Довідник CLI

### `kestrel` (`kestrel-edge`)

| Команда | Призначення |
| :--- | :--- |
| `kestrel init --node-id <id> --db <path>` | Створює SQLite WAL, виконує міграції, прив’язує `node_id` і генерує ключі Ed25519. |
| `kestrel key show` | Виводить публічний ключ Ed25519 вузла для закріплення на Hub. |
| `kestrel ui --bind <addr>` | Запускає вбудований офлайн Web UI (`English / Українська`) у локальній мережі. |
| `kestrel item add --sku <sku> --name <name> --unit <unit>` | Реєструє товар офлайн із локальним UUIDv7. |
| `kestrel item list [--search <text>]` | Відображає локальний каталог товарів. |
| `kestrel stock move --sku <sku> --qty <n> --reason <r> [--note <txt>] [--no-negative]` | Додає незмінну подію (`RESUPPLY`, `CONSUMED`, `DAMAGED`, `ADJUST`) зі статусом `synced = 0`. |
| `kestrel stock balance [--sku <sku>] [--only-negative]` | Обчислює поточний залишок `SUM(delta_qty)` та кількість несинхронізованих подій. |
| `kestrel stock history [--sku <sku>] [--limit <n>]` | Виводить історію останніх подій журналу. |
| `kestrel export --out <batch.json>` | Атомарно експортує пакет із SHA-256 та підписом Ed25519 (`synced` залишається `0`). |
| `kestrel ack --in <receipt.json>` | Перевіряє квитанцію Hub і позначає підтверджені події як `synced = 1`. |
| `kestrel relay --file <batch.json> --hub-url <url> [--receipt-out <file>]` | Пересилає USB-пакет на Hub по HTTP. |
| `kestrel sync --hub-url <url> [--batch-size 500]` | Виконує один цикл підписаного Push + курсорного Pull. |
| `kestrel daemon --hub-url <url> [--interval 30s] [--max-backoff 5m] [--ui-bind <addr>]` | Фонова синхронізація з jittered backoff, graceful shutdown та опційним локальним Web UI. |

### `kestrel-hub`

| Команда | Призначення |
| :--- | :--- |
| `kestrel-hub serve` | Запускає міграції PostgreSQL та REST API сервер Axum. |
| `kestrel-hub node add --node-id <id> --name <name> [--role edge\|relay] [--public-key <hex>]` | Створює вузол, зберігає SHA-256 хеш токена й опційний ключ Ed25519. |
| `kestrel-hub node set-key --node-id <id> --public-key <hex>` | Закріплює або оновлює публічний ключ Ed25519 для вузла. |
| `kestrel-hub node list` | Список усіх вузлів, ролей, статусу Ed25519 та `last_seen_at`. |
| `kestrel-hub node rotate --node-id <id>` | Миттєва ротація Bearer-токена вузла. |
| `kestrel-hub node revoke --node-id <id>` | Миттєве блокування втраченого або скомпрометованого вузла. |
| `kestrel-hub import --file <batch.json> [--receipt-out <file>]` | Перевіряє SHA-256 та Ed25519 і завантажує Sneakernet-пакет напряму в PostgreSQL. |

---

## Довідник REST API

Усі ендпоінти `/api/v1/*` вимагають заголовок `Authorization: Bearer <token>`.

| Метод | Ендпоінт | Авторизація | Опис |
| :--- | :--- | :---: | :--- |
| `GET` | `/health` | Публічний | Перевіряє стан API та підключення до PostgreSQL (`SELECT 1`). |
| `POST` | `/api/v1/sync/push` | Bearer | Приймає чанк подій (з підписом Ed25519 та канонічним узгодженням `SKU`), `ON CONFLICT (event_id) DO NOTHING`. |
| `GET` | `/api/v1/sync/pull?since=<iso>` | Bearer | Повертає оновлення каталогу з `since` разом із серверним `server_time`. |
| `GET` | `/api/v1/inventory` | Bearer | Повертає зведений глобальний залишок за кожним SKU та розподіл по вузлах (`?sku=`, `?node_id=`). |

---

## Перевірка відмовостійкості, безпеки та хаос-тестування

Кожна гарантія нижче покрита автоматизованим тестом. Набори, яким потрібна база
даних, позначені `#[ignore]`: звичайний `cargo test --workspace` показує їх як
*ignored*, а не як пройдені. CI запускає їх при кожному push проти сервісного
контейнера PostgreSQL 16.

```bash
# Модульні та офлайн-тести: без бази даних, без мережі, без Docker.
cargo test --workspace

# Набори з базою даних: API Hub, автентифікація, ідемпотентність, хаос, Sneakernet.
docker compose up -d postgres
export KESTREL_TEST_DATABASE_URL="postgres://kestrel:kestrel_dev_password@localhost:5432/kestrel_hub"
cargo test -p kestrel-hub  --test hub_integration    -- --include-ignored
cargo test -p kestrel-edge --test chaos_convergence  -- --include-ignored
```

Хаос-тест є наскрізним: він керує справжнім клієнтом синхронізації Edge через
справжній HTTP до справжнього Hub, доводячи, що невдала синхронізація ніколи не
підтверджує подію, що `0.1 + 0.2` лишається точно `0.3` після шляху
SQLite → HTTP → `NUMERIC(18,4)`, і що повторна синхронізація нічого не додає.

### Перевірка вручну

1. **Доказ ідемпотентності**: Надішліть однаковий JSON-пакет двічі — другий запит поверне всі ID у `duplicate_event_ids`, а залишок у `/api/v1/inventory` залишиться незмінним.
2. **Хаос-тест із двома офлайн-вузлами**: Зупиніть Hub (`docker compose stop hub`), проведіть операції на двох незалежних вузлах Edge (включно зі створенням однакового `SKU` офлайн), запустіть Hub знову та переконайтеся у точній збіжності залишків.
3. **Захист від підробки та компрометації**: Запити без токена або з відкликаним токеном отримують `401`; спроба підмінити `node_id` або надіслати непідписаний/змінений пакет для вузла із закріпленим Ed25519-ключем блокується (`403` / помилка верифікації).

---

## Дорожня карта та реалізовані версії

- **`v1.0` (Реалізовано)**: Автономний `kestrel-edge` (SQLite WAL + CLI + демон), `kestrel-hub` (Axum + PostgreSQL 16 + Docker Compose), чанкова ідемпотентна синхронізація та Sneakernet USB.
- **`v1.1` (Реалізовано)**: Вбудований двомовний (**English / Українська**) планшетний Web UI без інтернету (`axum` + `rust-embed`).
- **`v1.2` (Реалізовано)**: GitHub Actions CI та автоматична крос-компіляція релізів для Raspberry Pi ARM64 і Linux x86_64 із `SHA256SUMS.txt`.
- **`v2.0` (Реалізовано)**: Криптографічний підпис пакетів **Ed25519** та закріплення публічних ключів на Hub для захисту ланцюга постачання навіть при фізичній передачі через USB.

---

## Ліцензія

Copyright (c) 2026 Thiago Luciano.

Подвійна ліцензія на ваш вибір:

- **MIT License** — див. [LICENSE-MIT](LICENSE-MIT)
- **Apache License, Version 2.0** — див. [LICENSE-APACHE](LICENSE-APACHE)

Якщо ви прямо не зазначите інше, будь-який внесок, свідомо поданий для
включення до цієї роботи, як це визначено ліцензією Apache-2.0, буде подвійно
ліцензовано, як зазначено вище, без жодних додаткових умов.
