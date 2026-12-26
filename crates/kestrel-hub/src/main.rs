use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use kestrel_core::{ExportEnvelope, NodeRole, PushRequest, ReceiptEnvelope, SignatureStatus};
use kestrel_hub::config::HubConfig;
use kestrel_hub::db::{
    create_node, get_node_public_key, ingest_push_batch, list_nodes, open_hub_pool, revoke_node,
    rotate_node_token, set_node_public_key,
};
use kestrel_hub::routes::build_router;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use tokio::net::TcpListener;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "kestrel-hub",
    version,
    about = "Kestrel Central Hub REST server (Axum + PostgreSQL) & Admin CLI"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start the HTTP REST API server (default)
    Serve,

    /// Provision and manage field node credentials
    Node {
        #[command(subcommand)]
        command: NodeCommands,
    },

    /// Directly import an offline Sneakernet batch.json into PostgreSQL
    Import {
        #[arg(long)]
        file: PathBuf,

        #[arg(long)]
        receipt_out: Option<PathBuf>,
    },
}

#[derive(Debug, Subcommand)]
enum NodeCommands {
    /// Register a new field or relay node and print its one-time Bearer token
    Add {
        #[arg(long)]
        node_id: String,

        #[arg(long)]
        name: String,

        #[arg(long, default_value = "edge")]
        role: String,

        /// Optional Ed25519 public key (64-char hex) to pin for cryptographic verification
        #[arg(long)]
        public_key: Option<String>,
    },

    /// Pin or update an Ed25519 public key for an existing node
    SetKey {
        #[arg(long)]
        node_id: String,

        #[arg(long)]
        public_key: String,
    },

    /// List registered nodes
    List,

    /// Rotate a node's Bearer token immediately
    Rotate {
        #[arg(long)]
        node_id: String,
    },

    /// Revoke a node's access immediately
    Revoke {
        #[arg(long)]
        node_id: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(env_filter).init();

    let cli = Cli::parse();
    let config = HubConfig::from_env()?;
    let pool = open_hub_pool(&config.database_url, config.db_max_connections).await?;

    match cli.command.unwrap_or(Commands::Serve) {
        Commands::Serve => {
            let app = build_router(pool, config.max_body_bytes);
            let listener = TcpListener::bind(config.bind_addr)
                .await
                .with_context(|| format!("failed to bind {}", config.bind_addr))?;

            info!(bind_addr = %config.bind_addr, "kestrel-hub listening");
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown_signal())
                .await
                .context("axum server exited with error")?;
        }

        Commands::Node { command } => match command {
            NodeCommands::Add {
                node_id,
                name,
                role,
                public_key,
            } => {
                let parsed_role = NodeRole::from_str(&role)?;
                let (record, raw_token) =
                    create_node(&pool, &node_id, &name, parsed_role, public_key.as_deref()).await?;
                println!(
                    "Provisioned node '{}' ({}) [role: {}, ed25519_pinned: {}]",
                    record.node_id,
                    record.name,
                    record.role,
                    record.public_key.is_some()
                );
                println!("Bearer Token (save securely; shown only once):");
                println!("{raw_token}");
            }
            NodeCommands::SetKey {
                node_id,
                public_key,
            } => {
                let normalized = set_node_public_key(&pool, &node_id, &public_key).await?;
                println!("Pinned Ed25519 public key for '{node_id}': {normalized}");
            }
            NodeCommands::List => {
                let nodes = list_nodes(&pool).await?;
                if nodes.is_empty() {
                    println!("No nodes provisioned.");
                } else {
                    println!(
                        "{:<22} {:<8} {:<10} {:<10} {:<24} NAME",
                        "NODE_ID", "ROLE", "STATUS", "ED25519", "LAST_SEEN_AT"
                    );
                    println!("{}", "-".repeat(104));
                    for n in nodes {
                        let status = if n.revoked_at.is_some() {
                            "REVOKED"
                        } else {
                            "ACTIVE"
                        };
                        let key_state = if n.public_key.is_some() {
                            "pinned"
                        } else {
                            "unpinned"
                        };
                        let last_seen = n
                            .last_seen_at
                            .map(|t| t.format("%Y-%m-%d %H:%M:%S UTC").to_string())
                            .unwrap_or_else(|| "never".to_string());
                        println!(
                            "{:<22} {:<8} {:<10} {:<10} {:<24} {}",
                            n.node_id, n.role, status, key_state, last_seen, n.name
                        );
                    }
                }
            }
            NodeCommands::Rotate { node_id } => {
                let raw_token = rotate_node_token(&pool, &node_id).await?;
                println!("Rotated token for node '{node_id}' (save securely; shown only once):");
                println!("{raw_token}");
            }
            NodeCommands::Revoke { node_id } => {
                revoke_node(&pool, &node_id).await?;
                println!(
                    "Revoked node '{node_id}'. All API requests from this node are now blocked."
                );
            }
        },

        Commands::Import { file, receipt_out } => {
            let raw = fs::read(&file)
                .with_context(|| format!("failed to read sneakernet file {}", file.display()))?;
            let envelope: ExportEnvelope = serde_json::from_slice(&raw)
                .with_context(|| format!("invalid JSON in {}", file.display()))?;
            envelope
                .verify()
                .context("sneakernet batch SHA-256 verification failed")?;

            let pinned_key = get_node_public_key(&pool, &envelope.node_id).await?;
            let sig_status = envelope
                .verify_signature(pinned_key.as_deref())
                .context("sneakernet Ed25519 signature verification failed")?;
            let sig_verified = matches!(sig_status, SignatureStatus::Verified { .. });

            let req = PushRequest {
                node_id: envelope.node_id.clone(),
                items: envelope.items,
                events: envelope.events,
                public_key: envelope.public_key,
                signature: envelope.signature,
            };

            let resp = ingest_push_batch(&pool, &req, Some(sig_verified))
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;

            println!(
                "Imported sneakernet batch for '{}' -> accepted: {}, duplicates: {}, rejected: {}, ed25519_verified: {}",
                resp.node_id,
                resp.accepted_event_ids.len(),
                resp.duplicate_event_ids.len(),
                resp.rejected_events.len(),
                resp.signature_verified
            );

            if let Some(receipt_path) = receipt_out {
                let mut acked = resp.accepted_event_ids;
                acked.extend(resp.duplicate_event_ids);
                let receipt = ReceiptEnvelope::new(resp.node_id, resp.server_time, acked);
                write_atomic(&receipt_path, &serde_json::to_vec_pretty(&receipt)?)?;
                println!("Saved receipt to {}", receipt_path.display());
            }
        }
    }

    Ok(())
}

fn write_atomic(target: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let parent = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let tmp = parent.join(format!(
        ".kestrel-receipt.tmp.{}",
        kestrel_core::new_uuid_v7()
    ));
    {
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, target)?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
