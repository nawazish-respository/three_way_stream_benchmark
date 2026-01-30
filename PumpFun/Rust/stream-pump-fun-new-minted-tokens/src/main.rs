use {
    backoff::{future::retry, ExponentialBackoff},
    clap::Parser as ClapParser,
    dashmap::DashMap,
    futures::{stream::StreamExt, sink::SinkExt},
    log::info,
    std::{
        collections::HashMap,
        env,
        sync::Arc,
        time::{Duration, Instant},
    },
    solana_sdk::{
        hash::Hash,
        message::{v0::LoadedAddresses, MessageHeader},
        pubkey::Pubkey,
        signature::Signature,
        transaction::Result as TransactionResult,
        message::v0::MessageAddressTableLookup,
        transaction_context::TransactionReturnData,
    },
    solana_transaction_status::{TransactionTokenBalance, Rewards},
    tokio::time::sleep,
    tonic::transport::ClientTlsConfig,
    yellowstone_grpc_client::{GeyserGrpcClient, Interceptor},
    yellowstone_grpc_proto::{
        geyser::SubscribeRequestFilterTransactions,
        prelude::{subscribe_update::UpdateOneof, CommitmentLevel, SubscribeRequest, SubscribeRequestPing},
    },
};

mod processor;
mod pumpportal_client;
mod pumpportal_stream;

use processor::TransactionProcessor;
use processor::types::DecodedInstruction;
use pumpportal_stream::run_pumpportal_stream;

type TxnFilterMap = HashMap<String, SubscribeRequestFilterTransactions>;

const PUMPFUN_PROGRAM_ID: &str = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P";
const TOKEN_PROGRAM_ID: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const TOKEN_2022_PROGRAM_ID: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";

/// Provider identification for detection tracking
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Provider {
    Rabbit,
    Yellowstone,
    PumpPortal,
}

impl std::fmt::Display for Provider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Provider::Rabbit => write!(f, "Rabbit"),
            Provider::Yellowstone => write!(f, "Yellowstone"),
            Provider::PumpPortal => write!(f, "PumpPortal"),
        }
    }
}

#[derive(Debug, Clone, ClapParser)]
#[clap(author, version, about)]
struct Args {
    #[clap(long)] endpoint: String,
    #[clap(long)] x_token: String,

    #[clap(long)] rabbit_endpoint: String,
    #[clap(long)] rabbit_x_token: String,

    #[clap(long, default_value = "600")] timeout_dur: u64, // seconds
}

impl Args {
    async fn connect(&self, endpoint: &str, token: &str) -> anyhow::Result<GeyserGrpcClient<impl Interceptor>> {
        let client = GeyserGrpcClient::build_from_shared(endpoint.to_owned())?
            .x_token(Some(token.to_owned()))?
            .tls_config(ClientTlsConfig::new().with_native_roots())?
            .connect()
            .await?;
        Ok(client)
    }

    fn build_txn_request(&self) -> SubscribeRequest {
        let mut transactions: TxnFilterMap = HashMap::new();
        transactions.insert(
            "client".to_string(),
            SubscribeRequestFilterTransactions {
                vote: None,
                failed: None,
                account_include: vec![],
                account_exclude: vec![],
                account_required: vec![],
                signature: None,
            },
        );

        SubscribeRequest {
            transactions,
            commitment: Some(CommitmentLevel::Processed as i32),
            ..Default::default()
        }
    }
}

#[derive(Clone, Debug)]
pub struct ParsedConfirmedTransactionWithStatusMeta {
    pub slot: u64,
    pub transaction: ParsedTransaction,
    pub meta: ParsedTransactionStatusMeta,
    pub block_time: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct ParsedTransaction {
    pub signatures: Vec<Signature>,
    pub message: ParsedMessage,
}

#[derive(Clone, Debug)]
pub struct ParsedMessage {
    pub header: MessageHeader,
    pub account_keys: Vec<Pubkey>,
    pub recent_blockhash: Hash,
    pub instructions: Vec<DecodedInstruction>,
    pub address_table_lookups: Vec<MessageAddressTableLookup>,
}

#[derive(Clone, Debug)]
pub struct ParsedTransactionStatusMeta {
    pub status: TransactionResult<()>,
    pub fee: u64,
    pub pre_balances: Vec<u64>,
    pub post_balances: Vec<u64>,
    pub inner_instructions: Vec<DecodedInstruction>,
    pub log_messages: Option<Vec<String>>,
    pub pre_token_balances: Option<Vec<TransactionTokenBalance>>,
    pub post_token_balances: Option<Vec<TransactionTokenBalance>>,
    pub rewards: Option<Rewards>,
    pub loaded_addresses: LoadedAddresses,
    pub return_data: Option<TransactionReturnData>,
    pub compute_units_consumed: Option<u64>,
}

/// Detection record with monotonic timestamp for unbiased latency measurement.
/// 
/// CRITICAL: `receive_instant` is captured IMMEDIATELY when data hits our system,
/// BEFORE any parsing or processing. This ensures fair comparison across providers.
#[derive(Debug, Clone)]
pub struct Detection {
    /// Token mint address (used for correlation across providers)
    pub token: String,
    /// Transaction signature
    pub signature: String,
    /// Monotonic instant captured IMMEDIATELY on message receipt (before parsing)
    pub receive_instant: Instant,
    /// Nanoseconds since program start (for reporting)
    pub receive_nanos: u128,
}

/// Per-token detection record across all three providers.
/// Uses Option to track which providers have detected the token.
#[derive(Debug, Clone, Default)]
pub struct TokenDetections {
    pub rabbit: Option<Detection>,
    pub yellowstone: Option<Detection>,
    pub pumpportal: Option<Detection>,
}

/// Global baseline instant for converting monotonic Instants to comparable values.
/// Set once at program start.
pub struct Baseline {
    pub instant: Instant,
}

impl Baseline {
    pub fn new() -> Self {
        Self { instant: Instant::now() }
    }

    /// Convert an Instant to nanoseconds since baseline
    #[inline(always)]
    pub fn nanos_since(&self, instant: Instant) -> u128 {
        instant.saturating_duration_since(self.instant).as_nanos()
    }
}

/// Lock-free detection map: token_mint -> TokenDetections
/// Using DashMap for concurrent access without mutex contention.
pub type DetectionMap = DashMap<String, TokenDetections>;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    unsafe {
        env::set_var(
            env_logger::DEFAULT_FILTER_ENV,
            env::var_os(env_logger::DEFAULT_FILTER_ENV).unwrap_or_else(|| "info".into()),
        );
    }
    env_logger::init();
    let args = Arc::new(Args::parse());

    info!("Starting UNBIASED latency comparison...");
    info!("Timeout: {}s", args.timeout_dur);
    info!("Using monotonic clock (std::time::Instant) for timestamps");
    info!("Timestamps captured IMMEDIATELY on message receipt, BEFORE parsing");

    let (tx_rabbit, tx_yellow) = (args.rabbit_endpoint.clone(), args.endpoint.clone());
    let (token_rabbit, token_yellow) = (args.rabbit_x_token.clone(), args.x_token.clone());
    let timeout = args.timeout_dur;

    // Global baseline for all timestamp comparisons
    let baseline = Arc::new(Baseline::new());
    
    // Lock-free detection map using DashMap
    let detections: Arc<DetectionMap> = Arc::new(DashMap::new());

    let geyser_task = run_stream(
        Provider::Yellowstone,
        args.clone(),
        tx_yellow,
        token_yellow,
        args.build_txn_request(),
        detections.clone(),
        baseline.clone(),
    );

    let rabbit_task = run_stream(
        Provider::Rabbit,
        args.clone(),
        tx_rabbit,
        token_rabbit,
        args.build_txn_request(),
        detections.clone(),
        baseline.clone(),
    );

    let pumpportal_task_handle = tokio::spawn(run_pumpportal_stream(
        Provider::PumpPortal,
        detections.clone(),
        baseline.clone(),
    ));

    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to listen for Ctrl+C");
    };

    info!("Press Ctrl+C to stop early, or wait for timeout...");

    tokio::select! {
        _ = sleep(Duration::from_secs(timeout)) => {
            info!("\n Timeout reached. Stopping streams...");
        }
        _ = ctrl_c => {
            info!("\n Interrupted by user (Ctrl+C). Cleaning up...");
        }
        _ = futures::future::join(geyser_task, rabbit_task) => {}
    }

    // Abort PumpPortal task to ensure Unix socket connection is closed
    pumpportal_task_handle.abort();
    info!("PumpPortal stream task aborted");

    print_latency_report(&detections, &baseline);

    Ok(())
}

async fn run_stream(
    provider: Provider,
    args: Arc<Args>,
    endpoint: String,
    token: String,
    request: SubscribeRequest,
    detections: Arc<DetectionMap>,
    baseline: Arc<Baseline>,
) {
    let _: Result<(), anyhow::Error> = retry(ExponentialBackoff::default(), || {
        let provider = provider;
        let args = args.clone();
        let request = request.clone();
        let detections = detections.clone();
        let baseline = baseline.clone();
        let endpoint = endpoint.clone();
        let token = token.clone();

        async move {
            let mut client = args.connect(&endpoint, &token).await
                .map_err(backoff::Error::transient)?;

            let (mut tx, mut stream) = client.subscribe().await
                .map_err(|e| backoff::Error::transient(anyhow::anyhow!(e)))?;
            let processor = TransactionProcessor::new()
                .map_err(backoff::Error::transient)?;

            tx.send(request.clone()).await
                 .map_err(|e| backoff::Error::transient(anyhow::anyhow!(e)))?;

            let mut sig_file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(format!("/tmp/{:?}_signatures_{}.txt", provider, chrono::Utc::now().timestamp()))
                .unwrap();

            while let Some(msg) = stream.next().await {
                // ============================================================
                // CRITICAL: Capture timestamp IMMEDIATELY on message receipt
                // This is the FIRST operation after receiving data from the wire.
                // NO parsing, NO deserialization, NO allocations before this.
                // ============================================================
                let receive_instant = Instant::now();
                let receive_nanos = baseline.nanos_since(receive_instant);
                
                let Ok(update) = msg else { break };

                if let Some(UpdateOneof::Transaction(txn)) = update.update_oneof {
                    // Parsing happens AFTER timestamp capture - this is correct
                    if let Ok(Some(pump_tx)) = processor.process_transaction_update(txn) {
                        let sig = pump_tx.transaction.signatures.first().unwrap().to_string();

                        // Find create or createV2 instruction and extract mint address
                        let create_ix = pump_tx.transaction.message.instructions
                            .iter()
                            .chain(pump_tx.meta.inner_instructions.iter())
                            .find(|ix| ix.name == "create" || ix.name == "createV2");
                        
                        if let Some(ix) = create_ix {
                            if let Some(mint_account) = ix.accounts.first() {
                                let mint = mint_account.pubkey.to_string();
                                
                                // Write signature to file
                                use std::io::Write;
                                writeln!(sig_file, "{}", sig).unwrap();
                                sig_file.flush().unwrap();

                                info!("[{:?}] Detected token {} at +{}ns", provider, mint, receive_nanos);
                                
                                // Lock-free insertion using DashMap
                                let detection = Detection {
                                    token: mint.clone(),
                                    signature: sig,
                                    receive_instant,
                                    receive_nanos,
                                };
                                
                                // Update the appropriate provider slot
                                let mut entry = detections.entry(mint).or_default();
                                match provider {
                                    Provider::Rabbit => entry.rabbit = Some(detection),
                                    Provider::Yellowstone => entry.yellowstone = Some(detection),
                                    Provider::PumpPortal => entry.pumpportal = Some(detection),
                                }
                            }
                        }
                    }
                } else if let Some(UpdateOneof::Ping(_)) = update.update_oneof {
                    let _ = tx.send(SubscribeRequest {
                        ping: Some(SubscribeRequestPing { id: 1 }),
                        ..Default::default()
                    }).await;
                }
            }
            Err(backoff::Error::transient(anyhow::anyhow!("Stream ended; retrying")))
        }
    }).await;
}

fn print_latency_report(detections: &DetectionMap, _baseline: &Baseline) {
    use comfy_table::{Table, presets::UTF8_FULL, modifiers::UTF8_ROUND_CORNERS};

    let mut table = Table::new();
    table.load_preset(UTF8_FULL).apply_modifier(UTF8_ROUND_CORNERS);
    table.set_header(vec![
        "#", "Token", "Signature", 
        "Rabbit (ns)", "Yellow (ns)", "Pump (ns)",
        "Fastest", "R-diff (µs)", "Y-diff (µs)", "P-diff (µs)"
    ]);

    let mut idx = 0;
    let mut rabbit_wins = 0;
    let mut yellow_wins = 0;
    let mut pump_wins = 0;
    let mut all_three_count = 0;

    // Collect all entries for iteration
    let entries: Vec<_> = detections.iter().map(|e| (e.key().clone(), e.value().clone())).collect();

    for (token, detection) in entries.iter() {
        let rabbit = &detection.rabbit;
        let yellow = &detection.yellowstone;
        let pump = &detection.pumpportal;

        // Only show tokens detected by at least 2 streams
        let detected_count = [rabbit.is_some(), yellow.is_some(), pump.is_some()].iter().filter(|&&x| x).count();
        if detected_count < 2 {
            continue;
        }

        // Find earliest detection time using nanoseconds
        let mut times: Vec<(&str, u128)> = vec![];
        if let Some(r) = rabbit { times.push(("Rabbit", r.receive_nanos)); }
        if let Some(y) = yellow { times.push(("Yellow", y.receive_nanos)); }
        if let Some(p) = pump { times.push(("Pump", p.receive_nanos)); }
        
        if times.len() == 3 { all_three_count += 1; }
        
        times.sort_by_key(|(_, t)| *t);
        let (fastest_name, earliest_nanos) = times[0];

        // Track wins
        match fastest_name {
            "Rabbit" => rabbit_wins += 1,
            "Yellow" => yellow_wins += 1,
            "Pump" => pump_wins += 1,
            _ => {}
        }

        // Calculate differences in microseconds for readability
        let rabbit_diff_us = rabbit.as_ref().map(|r| (r.receive_nanos - earliest_nanos) / 1000).unwrap_or(0);
        let yellow_diff_us = yellow.as_ref().map(|y| (y.receive_nanos - earliest_nanos) / 1000).unwrap_or(0);
        let pump_diff_us = pump.as_ref().map(|p| (p.receive_nanos - earliest_nanos) / 1000).unwrap_or(0);

        table.add_row(vec![
            idx.to_string(),
            token.chars().take(12).collect::<String>() + "...",
            rabbit.as_ref().or(yellow.as_ref()).or(pump.as_ref())
                .map(|d| d.signature.chars().take(12).collect::<String>() + "...")
                .unwrap_or_default(),
            rabbit.as_ref().map(|r| r.receive_nanos.to_string()).unwrap_or_else(|| "-".to_string()),
            yellow.as_ref().map(|y| y.receive_nanos.to_string()).unwrap_or_else(|| "-".to_string()),
            pump.as_ref().map(|p| p.receive_nanos.to_string()).unwrap_or_else(|| "-".to_string()),
            fastest_name.to_string(),
            if rabbit.is_some() { rabbit_diff_us.to_string() } else { "-".to_string() },
            if yellow.is_some() { yellow_diff_us.to_string() } else { "-".to_string() },
            if pump.is_some() { pump_diff_us.to_string() } else { "-".to_string() },
        ]);
        idx += 1;
    }

    println!("\n╔══════════════════════════════════════════════════════════════════════════════╗");
    println!("║             UNBIASED 3-WAY TOKEN LAUNCH LATENCY COMPARISON                   ║");
    println!("║  Timestamps captured IMMEDIATELY on message receipt (before parsing)         ║");
    println!("║  Using monotonic clock (std::time::Instant) with nanosecond precision        ║");
    println!("╚══════════════════════════════════════════════════════════════════════════════╝");
    println!("{table}");
    
    let total_comparisons = rabbit_wins + yellow_wins + pump_wins;
    println!("\n┌─────────────────────────────────────────┐");
    println!("│            WIN STATISTICS               │");
    println!("├─────────────────────────────────────────┤");
    println!("│ Rabbit wins:      {:>5} ({:>5.1}%)        │", rabbit_wins, 
        if total_comparisons > 0 { rabbit_wins as f64 / total_comparisons as f64 * 100.0 } else { 0.0 });
    println!("│ Yellowstone wins: {:>5} ({:>5.1}%)        │", yellow_wins,
        if total_comparisons > 0 { yellow_wins as f64 / total_comparisons as f64 * 100.0 } else { 0.0 });
    println!("│ PumpPortal wins:  {:>5} ({:>5.1}%)        │", pump_wins,
        if total_comparisons > 0 { pump_wins as f64 / total_comparisons as f64 * 100.0 } else { 0.0 });
    println!("│ Detected by all 3: {:>5}                │", all_three_count);
    println!("└─────────────────────────────────────────┘");

    // Calculate percentile-based head-to-head comparisons
    print_percentile_analysis(&entries);

    println!("\nExiting...");
}

fn calculate_percentile(sorted_values: &[i64], percentile: f64) -> i64 {
    if sorted_values.is_empty() {
        return 0;
    }
    let index = (percentile / 100.0 * (sorted_values.len() - 1) as f64).round() as usize;
    sorted_values[index]
}

fn print_percentile_analysis(entries: &[(String, TokenDetections)]) {
    let mut rabbit_vs_pump_diffs: Vec<i64> = vec![];
    let mut yellow_vs_pump_diffs: Vec<i64> = vec![];
    let mut rabbit_vs_yellow_diffs: Vec<i64> = vec![];
    
    for (_token, detection) in entries.iter() {
        let rabbit = &detection.rabbit;
        let yellow = &detection.yellowstone;
        let pump = &detection.pumpportal;

        // Rabbit vs PumpPortal (positive = Rabbit faster)
        if let (Some(r), Some(p)) = (rabbit, pump) {
            let diff = (p.receive_nanos as i128 - r.receive_nanos as i128) / 1000; // to microseconds
            rabbit_vs_pump_diffs.push(diff as i64);
        }
        
        // Yellowstone vs PumpPortal (positive = Yellowstone faster)
        if let (Some(y), Some(p)) = (yellow, pump) {
            let diff = (p.receive_nanos as i128 - y.receive_nanos as i128) / 1000;
            yellow_vs_pump_diffs.push(diff as i64);
        }
        
        // Rabbit vs Yellowstone (positive = Rabbit faster)
        if let (Some(r), Some(y)) = (rabbit, yellow) {
            let diff = (y.receive_nanos as i128 - r.receive_nanos as i128) / 1000;
            rabbit_vs_yellow_diffs.push(diff as i64);
        }
    }
    
    println!("\n┌─────────────────────────────────────────────────────────────────┐");
    println!("│           HEAD-TO-HEAD LATENCY ANALYSIS (microseconds)          │");
    println!("│   Positive values = first provider is faster by that amount     │");
    println!("└─────────────────────────────────────────────────────────────────┘");
    
    if !rabbit_vs_pump_diffs.is_empty() {
        rabbit_vs_pump_diffs.sort();
        let mean: f64 = rabbit_vs_pump_diffs.iter().sum::<i64>() as f64 / rabbit_vs_pump_diffs.len() as f64;
        println!("\n  Rabbit vs PumpPortal ({} common tokens):", rabbit_vs_pump_diffs.len());
        println!("    mean:  {:>8.1}µs", mean);
        println!("    p25:   {:>8}µs", calculate_percentile(&rabbit_vs_pump_diffs, 25.0));
        println!("    p50:   {:>8}µs (median)", calculate_percentile(&rabbit_vs_pump_diffs, 50.0));
        println!("    p75:   {:>8}µs", calculate_percentile(&rabbit_vs_pump_diffs, 75.0));
        println!("    p90:   {:>8}µs", calculate_percentile(&rabbit_vs_pump_diffs, 90.0));
        println!("    p99:   {:>8}µs", calculate_percentile(&rabbit_vs_pump_diffs, 99.0));
    }
    
    if !yellow_vs_pump_diffs.is_empty() {
        yellow_vs_pump_diffs.sort();
        let mean: f64 = yellow_vs_pump_diffs.iter().sum::<i64>() as f64 / yellow_vs_pump_diffs.len() as f64;
        println!("\n  Yellowstone vs PumpPortal ({} common tokens):", yellow_vs_pump_diffs.len());
        println!("    mean:  {:>8.1}µs", mean);
        println!("    p25:   {:>8}µs", calculate_percentile(&yellow_vs_pump_diffs, 25.0));
        println!("    p50:   {:>8}µs (median)", calculate_percentile(&yellow_vs_pump_diffs, 50.0));
        println!("    p75:   {:>8}µs", calculate_percentile(&yellow_vs_pump_diffs, 75.0));
        println!("    p90:   {:>8}µs", calculate_percentile(&yellow_vs_pump_diffs, 90.0));
        println!("    p99:   {:>8}µs", calculate_percentile(&yellow_vs_pump_diffs, 99.0));
    }
    
    if !rabbit_vs_yellow_diffs.is_empty() {
        rabbit_vs_yellow_diffs.sort();
        let mean: f64 = rabbit_vs_yellow_diffs.iter().sum::<i64>() as f64 / rabbit_vs_yellow_diffs.len() as f64;
        println!("\n  Rabbit vs Yellowstone ({} common tokens):", rabbit_vs_yellow_diffs.len());
        println!("    mean:  {:>8.1}µs", mean);
        println!("    p25:   {:>8}µs", calculate_percentile(&rabbit_vs_yellow_diffs, 25.0));
        println!("    p50:   {:>8}µs (median)", calculate_percentile(&rabbit_vs_yellow_diffs, 50.0));
        println!("    p75:   {:>8}µs", calculate_percentile(&rabbit_vs_yellow_diffs, 75.0));
        println!("    p90:   {:>8}µs", calculate_percentile(&rabbit_vs_yellow_diffs, 90.0));
        println!("    p99:   {:>8}µs", calculate_percentile(&rabbit_vs_yellow_diffs, 99.0));
    }
}
