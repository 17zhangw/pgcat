/// Query latency tracking and CSV logging.
use crossbeam_queue::ArrayQueue;
use log::{debug, error};
use once_cell::sync::OnceCell;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;

use crate::errors::Error;

/// Entry type: query or transaction
#[derive(Clone)]
enum EntryType {
    Query,
    Transaction,
}

/// A single query or transaction latency measurement
#[derive(Clone)]
struct QueryLatencyEntry {
    timestamp_s: u64,   // Unix timestamp in seconds
    pool_name: String,  // Pool name
    username: String,   // Username
    latency_ms: u32,    // Latency in milliseconds
    entry_type: EntryType,  // Query or Transaction
}

/// Global query latency logger instance
pub static QUERY_LATENCY_LOGGER: OnceCell<QueryLatencyLogger> = OnceCell::new();

/// Configuration for the query latency logger
pub struct LatencyLoggerConfig {
    pub enabled: bool,
    pub log_dual: bool,
    pub log_queries: bool,
    pub log_transactions: bool,
    pub buffer_size: usize,
    pub flush_interval_secs: u64,
    pub csv_path: String,
    pub csv_path_client: String,
}

/// Query latency logger with circular buffer and CSV output
pub struct QueryLatencyLogger {
    buffer: Arc<ArrayQueue<QueryLatencyEntry>>,
    client_buffer: Arc<ArrayQueue<QueryLatencyEntry>>,
    output_path: String,
    output_path_client: String,
    log_dual: bool,
    log_queries: bool,
    log_transactions: bool,
}

impl QueryLatencyLogger {
    /// Create a new query latency logger
    pub fn new(config: LatencyLoggerConfig) -> Self {
        debug!(
            "Initializing query latency logger with buffer size {}, output path ({}, {}), log_queries: {}, log_transactions: {}",
            config.buffer_size, config.csv_path, config.csv_path_client, config.log_queries, config.log_transactions
        );

        QueryLatencyLogger {
            buffer: Arc::new(ArrayQueue::new(config.buffer_size)),
            client_buffer: Arc::new(ArrayQueue::new(config.buffer_size)),
            output_path: config.csv_path,
            output_path_client: config.csv_path_client,
            log_dual: config.log_dual,
            log_queries: config.log_queries,
            log_transactions: config.log_transactions,
        }
    }

    /// Record a transaction latency measurement as seen by the client (called on hot path)
    #[inline]
    pub fn record_client_transaction(&self, pool_name: &str, username: &str, latency_ms: u32) {
        // Check if query logging is enabled
        if !self.log_transactions {
            return;
        }

        let timestamp_s = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(duration) => duration.as_secs(),
            Err(_) => return, // Skip if clock is broken
        };

        let entry = QueryLatencyEntry {
            timestamp_s,
            pool_name: pool_name.to_string(),
            username: username.to_string(),
            latency_ms,
            entry_type: EntryType::Transaction,
        };

        // Push to circular buffer (overwrites oldest if full)
        let evicted = self.client_buffer.force_push(entry);
        assert!(evicted.is_none(), "Client transaction latency buffer is full - increase buffer_size");
    }

    #[inline]
    pub fn record_dual(&self, pool_name: &str, username: &str, latency_ms: u32) {
        // Check if query logging is enabled
        if !self.log_dual {
            return;
        }

        let timestamp_s = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(duration) => duration.as_secs(),
            Err(_) => return, // Skip if clock is broken
        };

        let entry = QueryLatencyEntry {
            timestamp_s,
            pool_name: pool_name.to_string(),
            username: username.to_string(),
            latency_ms,
            entry_type: EntryType::Query,
        };

        // Push to circular buffer (overwrites oldest if full)
        let evicted = self.buffer.force_push(entry);
        assert!(evicted.is_none(), "Query latency buffer is full - increase buffer_size");
    }

    /// Record a query latency measurement (called on hot path)
    #[inline]
    pub fn record(&self, pool_name: &str, username: &str, latency_ms: u32) {
        // Check if query logging is enabled
        if !self.log_queries {
            return;
        }

        let timestamp_s = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(duration) => duration.as_secs(),
            Err(_) => return, // Skip if clock is broken
        };

        let entry = QueryLatencyEntry {
            timestamp_s,
            pool_name: pool_name.to_string(),
            username: username.to_string(),
            latency_ms,
            entry_type: EntryType::Query,
        };

        // Push to circular buffer (overwrites oldest if full)
        let evicted = self.buffer.force_push(entry);
        assert!(evicted.is_none(), "Query latency buffer is full - increase buffer_size");
    }

    /// Record a transaction latency measurement (called on hot path)
    #[inline]
    pub fn record_transaction(&self, pool_name: &str, username: &str, latency_ms: u32) {
        // Check if transaction logging is enabled
        if !self.log_transactions {
            return;
        }

        let timestamp_s = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(duration) => duration.as_secs(),
            Err(_) => return, // Skip if clock is broken
        };

        let entry = QueryLatencyEntry {
            timestamp_s,
            pool_name: pool_name.to_string(),
            username: username.to_string(),
            latency_ms,
            entry_type: EntryType::Transaction,
        };

        // Push to circular buffer (overwrites oldest if full)
        let evicted = self.buffer.force_push(entry);
        assert!(evicted.is_none(), "Query latency buffer is full - increase buffer_size");
    }

    /// Flush buffer contents to CSV file (called by background task)
    pub async fn flush_to_csv(&self, server: bool) -> Result<(), Error> {
        // Drain all entries from the buffer
        let mut entries = Vec::with_capacity(10000);
        if server {
            while let Some(entry) = self.buffer.pop() {
                entries.push(entry);
            }
        } else {
            while let Some(entry) = self.client_buffer.pop() {
                entries.push(entry);
            }
        }

        if entries.is_empty() {
            return Ok(());
        }

        debug!("Flushing {} query latency entries to CSV", entries.len());

        // Open file for append (create if doesn't exist)
        let outfile = if server {
            &self.output_path
        } else {
            &self.output_path_client
        };

        // Check if file is empty or doesn't exist (need to write header)
        let needs_header = match tokio::fs::metadata(&outfile).await {
            Ok(metadata) => metadata.len() == 0,
            Err(_) => true, // File doesn't exist
        };

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&outfile)
            .await
            .map_err(|e| {
                Error::SocketError(format!("Failed to open latency CSV file: {}", e))
            })?;

        // Write CSV header if needed
        if needs_header {
            let header = "timestamp_s,pool,username,type,latency_s\n";
            file.write_all(header.as_bytes()).await.map_err(|e| {
                Error::SocketError(format!("Failed to write CSV header: {}", e))
            })?;
        }

        // Write CSV lines
        for entry in entries {
            let entry_type_char = match entry.entry_type {
                EntryType::Query => 'Q',
                EntryType::Transaction => 'T',
            };

            // Convert milliseconds to seconds with 3 decimal places
            let latency_s = entry.latency_ms as f64 / 1000.0;

            let line = format!(
                "{},{},{},{},{:.3}\n",
                entry.timestamp_s,
                entry.pool_name,
                entry.username,
                entry_type_char,
                latency_s
            );

            file.write_all(line.as_bytes()).await.map_err(|e| {
                Error::SocketError(format!("Failed to write to latency CSV file: {}", e))
            })?;
        }

        // Ensure data is written to disk
        file.flush().await.map_err(|e| {
            Error::SocketError(format!("Failed to flush latency CSV file: {}", e))
        })?;

        Ok(())
    }

    /// Spawn background task to periodically flush buffer to CSV
    pub fn spawn_flush_task(logger: Arc<QueryLatencyLogger>, interval_secs: u64) {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(interval_secs));

            loop {
                interval.tick().await;
                if let Err(e) = logger.flush_to_csv(true).await {
                    error!("Failed to flush query latencies to CSV: {}", e);
                }

                if let Err(e) = logger.flush_to_csv(false).await {
                    error!("Failed to flush client query latencies to CSV: {}", e);
                }
            }
        });
    }
}

/// Initialize the global query latency logger
pub fn init_logger(config: LatencyLoggerConfig) -> Result<(), Error> {
    if !config.enabled {
        debug!("Query latency logging is disabled");
        return Ok(());
    }

    let flush_interval = config.flush_interval_secs;
    let logger = QueryLatencyLogger::new(config);
    let logger_arc = Arc::new(logger);

    QUERY_LATENCY_LOGGER
        .set((*logger_arc).clone())
        .map_err(|_| Error::SocketError("Query latency logger already initialized".to_string()))?;

    // Spawn background flush task
    QueryLatencyLogger::spawn_flush_task(logger_arc, flush_interval);

    debug!("Query latency logger initialized successfully");
    Ok(())
}

// We need Clone for the logger to work with OnceCell
impl Clone for QueryLatencyLogger {
    fn clone(&self) -> Self {
        QueryLatencyLogger {
            buffer: Arc::clone(&self.buffer),
            client_buffer: Arc::clone(&self.client_buffer),
            output_path: self.output_path.clone(),
            output_path_client: self.output_path_client.clone(),
            log_dual: self.log_dual,
            log_queries: self.log_queries,
            log_transactions: self.log_transactions,
        }
    }
}
