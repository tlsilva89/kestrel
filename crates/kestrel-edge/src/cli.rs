use clap::{Args, Parser, Subcommand};
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "kestrel",
    version,
    about = "Offline-first field inventory & logistics synchronization CLI/Daemon (Rust)"
)]
pub struct Cli {
    /// Path to local SQLite database file
    #[arg(
        long,
        global = true,
        env = "KESTREL_DB",
        default_value = "./kestrel.db"
    )]
    pub db: PathBuf,

    /// Emit machine-readable JSON output
    #[arg(long, global = true, default_value_t = false)]
    pub json: bool,

    /// Enable verbose diagnostic logging
    #[arg(short, long, global = true, default_value_t = false)]
    pub verbose: bool,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Initialize local SQLite database in WAL mode, bind node_id, and generate Ed25519 keypair
    Init {
        #[arg(long, env = "KESTREL_NODE_ID")]
        node_id: String,
    },

    /// Inspect the node's Ed25519 cryptographic identity
    Key {
        #[command(subcommand)]
        command: KeyCommands,
    },

    /// Serve the embedded offline tablet Web UI over local LAN (no internet required)
    Ui {
        #[arg(long, env = "KESTREL_UI_BIND", default_value = "0.0.0.0:3000")]
        bind: String,
    },

    /// Manage local item catalog
    Item {
        #[command(subcommand)]
        command: ItemCommands,
    },

    /// Record stock movements and inspect balances/history
    Stock {
        #[command(subcommand)]
        command: StockCommands,
    },

    /// Export pending unsynced events to an integrity-checked Sneakernet JSON bundle
    Export {
        #[arg(long)]
        out: PathBuf,
    },

    /// Apply a Hub Sneakernet receipt to mark acknowledged events as synced = 1
    Ack {
        #[arg(long = "in")]
        input: PathBuf,
    },

    /// Upload a Sneakernet batch.json file to the Hub over HTTP
    Relay {
        #[arg(long)]
        file: PathBuf,

        #[command(flatten)]
        auth: HubConnectionArgs,

        #[arg(long, default_value_t = 500)]
        batch_size: usize,

        #[arg(long)]
        receipt_out: Option<PathBuf>,
    },

    /// Execute a single chunked Push + cursor Pull synchronization cycle
    Sync {
        #[command(flatten)]
        auth: HubConnectionArgs,

        #[arg(long, default_value_t = 500)]
        batch_size: usize,
    },

    /// Run continuously in the background with jittered exponential backoff (and optional local Web UI)
    Daemon {
        #[command(flatten)]
        auth: HubConnectionArgs,

        #[arg(long, default_value_t = 500)]
        batch_size: usize,

        #[arg(long, default_value = "30s")]
        interval: String,

        #[arg(long, default_value = "5m")]
        max_backoff: String,

        /// Optional local LAN address to serve the embedded offline Web UI (e.g. 0.0.0.0:3000)
        #[arg(long, env = "KESTREL_UI_BIND")]
        ui_bind: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum KeyCommands {
    /// Print this node's Ed25519 public key (64-char hex) for pinning on the Hub
    Show,
}

#[derive(Debug, Args)]
pub struct HubConnectionArgs {
    #[arg(long, env = "KESTREL_HUB_URL")]
    pub hub_url: String,

    #[arg(long, env = "KESTREL_TOKEN")]
    pub token: Option<String>,

    #[arg(long, env = "KESTREL_TOKEN_FILE")]
    pub token_file: Option<PathBuf>,
}

#[derive(Debug, Subcommand)]
pub enum ItemCommands {
    /// Register a new supply item offline with a local UUIDv7
    Add {
        #[arg(long)]
        sku: String,

        #[arg(long)]
        name: String,

        #[arg(long)]
        unit: String,
    },

    /// List local catalog items
    List {
        #[arg(long)]
        search: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum StockCommands {
    /// Record an immutable stock movement (synced = 0)
    Move {
        #[arg(long)]
        sku: String,

        #[arg(long, allow_hyphen_values = true)]
        qty: String,

        #[arg(long)]
        reason: String,

        #[arg(long)]
        note: Option<String>,

        /// Block operation if balance would drop below zero
        #[arg(long, default_value_t = false)]
        no_negative: bool,
    },

    /// Show current stock balances computed via SUM(delta_qty)
    Balance {
        #[arg(long)]
        sku: Option<String>,

        #[arg(long, default_value_t = false)]
        only_negative: bool,
    },

    /// Show recent immutable stock events
    History {
        #[arg(long)]
        sku: Option<String>,

        #[arg(long, default_value_t = 50)]
        limit: i64,
    },
}
