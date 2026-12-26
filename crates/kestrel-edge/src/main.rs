use anyhow::{bail, Context, Result};
use clap::Parser;
use kestrel_core::{parse_and_validate_qty, ReceiptEnvelope, StockReason};
use kestrel_edge::atomic::write_atomic;
use kestrel_edge::cli::{Cli, Commands, ItemCommands, KeyCommands, StockCommands};
use kestrel_edge::db::{
    add_item, build_signed_export_envelope, ensure_node_keypair, get_balances, get_history,
    init_node, list_items, mark_events_synced, open_edge_pool, record_stock_move, require_node_id,
};
use kestrel_edge::sync::{
    build_http_client, relay_batch_file, resolve_token, run_daemon, sync_once, SyncError,
};
use kestrel_edge::web::serve_edge_ui;
use serde_json::json;
use std::net::SocketAddr;
use std::process::ExitCode;
use std::str::FromStr;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();

    let default_level = if cli.verbose { "debug" } else { "info" };
    let env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_level));

    tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .with_writer(std::io::stderr)
        .init();

    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err:#}");
            if err.downcast_ref::<SyncError>().is_some() {
                ExitCode::from(3)
            } else {
                ExitCode::from(1)
            }
        }
    }
}

async fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Commands::Init { node_id } => {
            let pool = open_edge_pool(&cli.db, true).await?;
            let (id, public_key) = init_node(&pool, &node_id).await?;
            if cli.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "status": "initialized",
                        "node_id": id,
                        "ed25519_public_key": public_key,
                        "db": cli.db.display().to_string(),
                        "journal_mode": "WAL"
                    }))?
                );
            } else {
                println!(
                    "Initialized Kestrel edge node '{}' at {} (SQLite WAL + synchronous=FULL)",
                    id,
                    cli.db.display()
                );
                println!("Ed25519 Public Key (pin on Hub with `kestrel-hub node set-key`):");
                println!("{public_key}");
            }
        }

        Commands::Key { command } => {
            let pool = open_edge_pool(&cli.db, false).await?;
            let node_id = require_node_id(&pool).await?;
            let (_, public_key) = ensure_node_keypair(&pool).await?;
            match command {
                KeyCommands::Show => {
                    if cli.json {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&json!({
                                "node_id": node_id,
                                "ed25519_public_key": public_key
                            }))?
                        );
                    } else {
                        println!("node_id: {node_id}");
                        println!("ed25519_public_key: {public_key}");
                    }
                }
            }
        }

        Commands::Ui { bind } => {
            let pool = open_edge_pool(&cli.db, false).await?;
            let _ = require_node_id(&pool).await?;
            let addr: SocketAddr = bind
                .parse()
                .with_context(|| format!("invalid --bind address '{bind}'"))?;
            serve_edge_ui(pool, addr).await?;
        }

        Commands::Item { command } => {
            let pool = open_edge_pool(&cli.db, false).await?;
            match command {
                ItemCommands::Add { sku, name, unit } => {
                    let item = add_item(&pool, &sku, &name, &unit).await?;
                    if cli.json {
                        println!("{}", serde_json::to_string_pretty(&item)?);
                    } else {
                        println!(
                            "Added item {} ({}) [unit: {}, id: {}]",
                            item.sku, item.name, item.unit, item.id
                        );
                    }
                }
                ItemCommands::List { search } => {
                    let items = list_items(&pool, search.as_deref()).await?;
                    if cli.json {
                        println!("{}", serde_json::to_string_pretty(&items)?);
                    } else if items.is_empty() {
                        println!("No items registered in local catalog.");
                    } else {
                        println!("{:<18} {:<36} {:<10} ID", "SKU", "NAME", "UNIT");
                        println!("{}", "-".repeat(104));
                        for item in items {
                            println!(
                                "{:<18} {:<36} {:<10} {}",
                                item.sku, item.name, item.unit, item.id
                            );
                        }
                    }
                }
            }
        }

        Commands::Stock { command } => {
            let pool = open_edge_pool(&cli.db, false).await?;
            match command {
                StockCommands::Move {
                    sku,
                    qty,
                    reason,
                    note,
                    no_negative,
                } => {
                    let parsed_reason = StockReason::from_str(&reason)?;
                    let parsed_qty = parse_and_validate_qty(&qty, parsed_reason)?;
                    let (event, new_balance) = record_stock_move(
                        &pool,
                        &sku,
                        parsed_qty,
                        parsed_reason,
                        note.as_deref(),
                        no_negative,
                    )
                    .await?;

                    let is_negative = new_balance.is_sign_negative() && !new_balance.is_zero();
                    if is_negative {
                        eprintln!(
                            "WARN: SKU '{}' balance is now negative ({new_balance})",
                            event.sku.as_deref().unwrap_or(&sku)
                        );
                    }

                    if cli.json {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&json!({
                                "event": event,
                                "new_balance": new_balance.to_string(),
                                "is_negative": is_negative
                            }))?
                        );
                    } else {
                        println!(
                            "Recorded {} {} for SKU '{}' (event_id: {}, synced: 0) -> new balance: {}",
                            event.delta_qty,
                            event.reason,
                            event.sku.as_deref().unwrap_or(&sku),
                            event.event_id,
                            new_balance
                        );
                    }
                }

                StockCommands::Balance { sku, only_negative } => {
                    let balances = get_balances(&pool, sku.as_deref(), only_negative).await?;
                    if cli.json {
                        println!("{}", serde_json::to_string_pretty(&balances)?);
                    } else if balances.is_empty() {
                        println!("No matching inventory items found.");
                    } else {
                        println!(
                            "{:<18} {:<34} {:>12} {:<8} {:>8} STATUS",
                            "SKU", "NAME", "BALANCE", "UNIT", "PENDING"
                        );
                        println!("{}", "-".repeat(94));
                        for b in balances {
                            let status = if b.is_negative { "NEGATIVE!" } else { "OK" };
                            println!(
                                "{:<18} {:<34} {:>12} {:<8} {:>8} {}",
                                b.sku, b.name, b.balance, b.unit, b.unsynced_events, status
                            );
                        }
                    }
                }

                StockCommands::History { sku, limit } => {
                    let rows = get_history(&pool, sku.as_deref(), limit).await?;
                    if cli.json {
                        println!("{}", serde_json::to_string_pretty(&rows)?);
                    } else if rows.is_empty() {
                        println!("No stock events recorded.");
                    } else {
                        println!(
                            "{:<22} {:<16} {:>10} {:<10} {:<8} NOTE",
                            "TIMESTAMP (UTC)", "SKU", "DELTA", "REASON", "STATE"
                        );
                        println!("{}", "-".repeat(100));
                        for r in rows {
                            let state = if r.synced { "synced" } else { "pending" };
                            println!(
                                "{:<22} {:<16} {:>10} {:<10} {:<8} {}",
                                r.created_at.format("%Y-%m-%d %H:%M:%S"),
                                r.sku,
                                r.delta_qty,
                                r.reason,
                                state,
                                r.note.as_deref().unwrap_or("-")
                            );
                        }
                    }
                }
            }
        }

        Commands::Export { out } => {
            let pool = open_edge_pool(&cli.db, false).await?;
            let envelope = build_signed_export_envelope(&pool).await?;
            let event_count = envelope.events.len();
            let item_count = envelope.items.len();
            let bytes = serde_json::to_vec_pretty(&envelope)?;
            write_atomic(&out, &bytes)
                .with_context(|| format!("failed to write export bundle {}", out.display()))?;

            if cli.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "file": out.display().to_string(),
                        "node_id": envelope.node_id,
                        "items_exported": item_count,
                        "events_exported": event_count,
                        "payload_sha256": envelope.payload_sha256,
                        "ed25519_signed": envelope.signature.is_some(),
                        "ed25519_public_key": envelope.public_key,
                        "events_marked_synced": false
                    }))?
                );
            } else {
                println!(
                    "Exported {} pending events ({} catalog items) to {} [sha256: {}, ed25519_signed: true]",
                    event_count,
                    item_count,
                    out.display(),
                    envelope.payload_sha256
                );
                println!("Note: events remain marked synced = 0 until confirmed by Hub or `kestrel ack`.");
            }
        }

        Commands::Ack { input } => {
            let pool = open_edge_pool(&cli.db, false).await?;
            let local_node_id = require_node_id(&pool).await?;

            let raw = std::fs::read(&input)
                .with_context(|| format!("failed to read receipt file {}", input.display()))?;
            let receipt: ReceiptEnvelope = serde_json::from_slice(&raw)
                .with_context(|| format!("invalid JSON in receipt file {}", input.display()))?;
            receipt
                .verify()
                .context("sneakernet receipt checksum verification failed")?;

            if receipt.node_id != local_node_id {
                bail!(
                    "receipt is for node '{}', but local database belongs to '{}'",
                    receipt.node_id,
                    local_node_id
                );
            }

            let updated = mark_events_synced(&pool, &receipt.acknowledged_event_ids).await?;
            if cli.json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "node_id": local_node_id,
                        "receipt_events": receipt.acknowledged_event_ids.len(),
                        "marked_synced": updated
                    }))?
                );
            } else {
                println!(
                    "Verified receipt for '{}': marked {} events as synced = 1 (out of {} acknowledged).",
                    local_node_id,
                    updated,
                    receipt.acknowledged_event_ids.len()
                );
            }
        }

        Commands::Relay {
            file,
            auth,
            batch_size,
            receipt_out,
        } => {
            let token = resolve_token(auth.token, auth.token_file.as_deref())?;
            let client = build_http_client()?;
            let report = relay_batch_file(
                &client,
                &auth.hub_url,
                &token,
                &file,
                batch_size,
                receipt_out.as_deref(),
            )
            .await?;

            if cli.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "Relayed {} -> accepted: {}, duplicates: {}, rejected: {}",
                    file.display(),
                    report.accepted_events,
                    report.duplicate_events,
                    report.rejected_events
                );
                if let Some(rpath) = receipt_out {
                    println!("Saved Hub ACK receipt to {}", rpath.display());
                }
            }
        }

        Commands::Sync { auth, batch_size } => {
            let pool = open_edge_pool(&cli.db, false).await?;
            let token = resolve_token(auth.token, auth.token_file.as_deref())?;
            let client = build_http_client()?;
            let report = sync_once(&pool, &client, &auth.hub_url, &token, batch_size).await?;

            if cli.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "Sync complete -> chunks: {}, accepted: {}, duplicates: {}, rejected: {}, pulled items: {}",
                    report.pushed_chunks,
                    report.accepted_events,
                    report.duplicate_events,
                    report.rejected_events,
                    report.pulled_items
                );
            }
        }

        Commands::Daemon {
            auth,
            batch_size,
            interval,
            max_backoff,
            ui_bind,
        } => {
            let pool = open_edge_pool(&cli.db, false).await?;
            let _ = require_node_id(&pool).await?;
            let token = resolve_token(auth.token, auth.token_file.as_deref())?;
            let interval_dur = humantime::parse_duration(&interval)
                .with_context(|| format!("invalid --interval '{interval}'"))?;
            let max_backoff_dur = humantime::parse_duration(&max_backoff)
                .with_context(|| format!("invalid --max-backoff '{max_backoff}'"))?;

            if let Some(bind_raw) = ui_bind {
                let ui_addr: SocketAddr = bind_raw
                    .parse()
                    .with_context(|| format!("invalid --ui-bind address '{bind_raw}'"))?;
                let ui_pool = pool.clone();
                tokio::try_join!(
                    run_daemon(
                        &pool,
                        &auth.hub_url,
                        &token,
                        batch_size,
                        interval_dur,
                        max_backoff_dur,
                    ),
                    serve_edge_ui(ui_pool, ui_addr)
                )?;
            } else {
                run_daemon(
                    &pool,
                    &auth.hub_url,
                    &token,
                    batch_size,
                    interval_dur,
                    max_backoff_dur,
                )
                .await?;
            }
        }
    }

    Ok(())
}
