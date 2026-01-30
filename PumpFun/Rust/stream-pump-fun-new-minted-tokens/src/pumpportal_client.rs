use anyhow::Result;
use log::{info, warn};
use serde::{Deserialize, Serialize};
use std::time::Instant;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::UnixStream;

/// PumpPortal event from Unix socket
#[derive(Debug, Deserialize, Serialize)]
pub struct PumpPortalEvent {
    pub signature: Option<String>,
    pub mint: Option<String>,
    #[serde(rename = "txType")]
    pub tx_type: Option<String>,
    #[serde(rename = "timestamp")]
    pub timestamp: Option<i64>,
}

/// Event with timestamp captured IMMEDIATELY on receipt (before JSON parsing)
#[derive(Debug)]
pub struct TimestampedEvent {
    /// The parsed event data
    pub event: PumpPortalEvent,
    /// Monotonic instant captured IMMEDIATELY when data was received from socket
    /// This is captured BEFORE JSON deserialization to ensure unbiased measurement
    pub receive_instant: Instant,
}

/// Client for reading PumpPortal events from Unix socket
pub struct PumpPortalClient {
    socket_path: String,
}

impl PumpPortalClient {
    pub fn new(socket_path: String) -> Self {
        Self { socket_path }
    }

    /// Connect to Unix socket and return stream
    pub async fn connect(&self) -> Result<UnixStream> {
        info!("Connecting to PumpPortal Unix socket: {}", self.socket_path);
        let stream = UnixStream::connect(&self.socket_path).await?;
        info!("Connected to PumpPortal Unix socket");
        Ok(stream)
    }

    /// Read events from Unix socket stream.
    /// 
    /// CRITICAL FOR UNBIASED BENCHMARKING:
    /// - Timestamp is captured IMMEDIATELY when a line is received from the socket
    /// - This happens BEFORE JSON deserialization
    /// - The callback receives the pre-captured timestamp along with the parsed event
    /// - This ensures the timestamp reflects true wire arrival time, not parsing completion time
    pub async fn read_events<F>(stream: UnixStream, mut callback: F) -> Result<()>
    where
        F: FnMut(TimestampedEvent) + Send + 'static,
    {
        let reader = BufReader::new(stream);
        let mut lines = reader.lines();

        while let Some(line) = lines.next_line().await? {
            // ============================================================
            // CRITICAL: Capture timestamp IMMEDIATELY on line receipt
            // This is the FIRST operation after receiving data from the socket.
            // NO parsing, NO deserialization, NO allocations before this.
            // This ensures fair comparison with gRPC streams.
            // ============================================================
            let receive_instant = Instant::now();
            
            // Now parse the JSON (AFTER timestamp capture)
            match serde_json::from_str::<PumpPortalEvent>(&line) {
                Ok(event) => {
                    // Filter for create events only
                    if let Some(tx_type) = &event.tx_type {
                        if tx_type == "create" {
                            callback(TimestampedEvent {
                                event,
                                receive_instant,
                            });
                        }
                    }
                }
                Err(e) => {
                    warn!("Failed to parse PumpPortal event: {}", e);
                }
            }
        }

        Ok(())
    }
}
