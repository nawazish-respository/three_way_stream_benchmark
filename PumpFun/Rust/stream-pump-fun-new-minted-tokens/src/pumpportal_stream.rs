use dashmap::DashMap;
use log::info;
use std::sync::Arc;

use crate::pumpportal_client::{PumpPortalClient, TimestampedEvent};
use crate::{Baseline, Detection, Provider, TokenDetections};

const PUMPPORTAL_SOCKET_PATH: &str = "/tmp/pumpfun_events.sock";

/// Run the PumpPortal stream with proper timestamp handling.
/// 
/// CRITICAL FOR UNBIASED BENCHMARKING:
/// - NO tokio::spawn in the hot path (avoids scheduler latency jitter)
/// - Timestamp is captured IMMEDIATELY in pumpportal_client BEFORE JSON parsing
/// - The pre-captured timestamp is passed through and used directly
/// - Uses lock-free DashMap for concurrent storage without mutex contention
pub async fn run_pumpportal_stream(
    provider: Provider,
    detections: Arc<DashMap<String, TokenDetections>>,
    baseline: Arc<Baseline>,
) {
    let client = PumpPortalClient::new(PUMPPORTAL_SOCKET_PATH.to_string());
    
    loop {
        match client.connect().await {
            Ok(stream) => {
                info!("[{:?}] Connected to PumpPortal Unix socket", provider);
                
                // Clone Arc references for the closure
                let detections_ref = detections.clone();
                let baseline_ref = baseline.clone();
                
                // Process events synchronously in this task - NO tokio::spawn
                // This eliminates scheduler latency variance that would bias measurements
                let result = PumpPortalClient::read_events(stream, move |timestamped_event: TimestampedEvent| {
                    // Use the ALREADY-CAPTURED timestamp from when data hit the socket
                    // This timestamp was captured BEFORE JSON parsing in pumpportal_client
                    let receive_instant = timestamped_event.receive_instant;
                    let receive_nanos = baseline_ref.nanos_since(receive_instant);
                    let event = timestamped_event.event;
                    
                    // Only process events with both mint and signature
                    if let (Some(mint), Some(signature)) = (event.mint, event.signature) {
                        info!("[{:?}] Detected token {} at +{}ns", provider, mint, receive_nanos);
                        
                        let mint_str: String = mint;
                        let sig_str: String = signature;
                        
                        // Lock-free insertion using DashMap
                        let detection = Detection {
                            token: mint_str.clone(),
                            signature: sig_str,
                            receive_instant,
                            receive_nanos,
                        };
                        
                        // Update PumpPortal slot
                        let mut entry = detections_ref.entry(mint_str).or_default();
                        entry.pumpportal = Some(detection);
                    }
                }).await;
                
                if let Err(e) = result {
                    info!("[{:?}] PumpPortal stream error: {}, reconnecting...", provider, e);
                }
            }
            Err(e) => {
                info!("[{:?}] Failed to connect to PumpPortal: {}, retrying in 5s...", provider, e);
                tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
            }
        }
    }
}
