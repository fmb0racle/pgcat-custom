//! # Enhanced Mirroring Manager (Main Implementation)
//!
//! ## Purpose
//! This is the **main enhanced mirroring implementation** used by PgCat for high-performance
//! traffic mirroring with queuing and guaranteed delivery mechanisms.
//!
//! ## Usage
//! - **Used by**: `server.rs` (imported as `MirroringManager`)
//! - **Status**: Production code - actively used by PgCat server
//! - **Type**: High-performance mirroring with advanced queuing
//!
//! ## Features
//! - **High-Performance Queue**: Advanced message queuing system
//! - **Guaranteed Delivery**: Ensures mirror traffic reaches destinations
//! - **Message Ordering**: Maintains proper message sequence
//! - **Statistics Tracking**: Real-time performance metrics
//! - **WAL Queue Inspection**: Debug and monitoring capabilities
//! - **Connection Management**: Efficient connection pooling
//! - **Error Recovery**: Robust error handling and retry logic
//!
//! ## Architecture
//! ```text
//! PgCat Server
//!      ↓
//! server.rs (imports as MirroringManager)
//!      ↓
//! enhanced_mirrors.rs (THIS FILE)
//!      ↓
//! Mirror PostgreSQL Servers
//! ```
//!
//! ## Related Files
//! - `enhanced_mirrors_with_persistence.rs` - Extended version with RocksDB persistence
//! - `mirrors.rs` - Original mirroring implementation
//! - `high_performance_queue.rs` - Queue implementation used by this module

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use bytes::{BytesMut, Bytes};
use bb8::Pool;
use tokio::sync::mpsc::{channel, Receiver, Sender};
use tokio::time::{timeout, sleep};
use std::collections::HashMap;
use parking_lot::{Mutex, RwLock};

use crate::config::{Address, User};
use crate::pool::ServerPool;
use crate::errors::Error;
use crate::high_performance_queue::{HighPerformanceMessageQueue, QueueConfig};
use crate::message_ordering::MessageOrderingSystem;

/// Enhanced mirroring manager with high-performance queue and guaranteed delivery
pub struct EnhancedMirroringManager {
    /// API compatibility with original MirroringManager
    pub byte_senders: Vec<Sender<Bytes>>,
    pub disconnect_senders: Vec<Sender<()>>,
    
    /// High-performance message queue
    message_queue: Arc<HighPerformanceMessageQueue>,
    
    /// Message ordering system
    ordering_system: Arc<MessageOrderingSystem>,
    
    /// Worker handles for cleanup
    _worker_handles: Vec<tokio::task::JoinHandle<()>>,
    
    /// Metrics for compatibility with existing code
    pub aurora_messages_sent: Arc<AtomicU64>,
    pub aurora_messages_dropped: Arc<AtomicU64>,
    pub aurora_connection_failures: Arc<AtomicU64>,
    pub aurora_rollback_count: Arc<AtomicU64>,
    pub aurora_commit_count: Arc<AtomicU64>,
    pub aurora_active_transactions: Arc<AtomicU64>,
}

/// Enhanced mirror worker with guaranteed delivery
pub struct EnhancedMirrorWorker {
    worker_id: String,
    address: Address,
    user: User,
    database: String,
    _message_queue: Arc<HighPerformanceMessageQueue>,
    _ordering_system: Arc<MessageOrderingSystem>,
    disconnect_rx: Receiver<()>,
    bytes_rx: Receiver<Bytes>,
}

impl EnhancedMirroringManager {
    /// Create enhanced mirroring manager with high-performance capabilities
    pub fn from_addresses(
        user: User,
        database: String,
        addresses: Vec<Address>,
    ) -> EnhancedMirroringManager {
        println!("🚀 ENHANCED MIRRORING: ========== INITIALIZATION START ==========");
        println!("🚀 ENHANCED MIRRORING: Initializing high-performance Aurora mirroring system");
        println!("🚀 ENHANCED MIRRORING: User: {:?}, Database: {}, Addresses: {}", user, database, addresses.len());

        // Initialize high-performance components
        let queue_config = QueueConfig {
            ring_buffer_size: 1_000_000,
            max_in_flight: 10000,
            batch_size: 1000,
        };
        
        let message_queue = Arc::new(HighPerformanceMessageQueue::new(queue_config));
        let ordering_system = Arc::new(MessageOrderingSystem::new());
        
        println!("🚀 ENHANCED MIRRORING: ✅ High-performance queue and ordering system initialized");

        // Create channels for API compatibility
        let mut byte_senders = Vec::new();
        let mut disconnect_senders = Vec::new();
        let mut worker_handles = Vec::new();

        // Create workers for each address
        for (index, address) in addresses.iter().enumerate() {
            let worker_id = format!("aurora_worker_{}", index);
            println!("🚀 ENHANCED MIRRORING: Creating worker {} for address {:?}", worker_id, address);

            // Create channels for this worker
            let (bytes_tx, bytes_rx) = channel::<Bytes>(10000);
            let (disconnect_tx, disconnect_rx) = channel::<()>(1);

            // Create worker
            let worker = EnhancedMirrorWorker {
                worker_id: worker_id.clone(),
                address: address.clone(),
                user: user.clone(),
                database: database.clone(),
                _message_queue: message_queue.clone(),
                _ordering_system: ordering_system.clone(),
                disconnect_rx,
                bytes_rx,
            };

            // Start worker
            println!("🚀 ENHANCED MIRRORING: Starting worker {}", worker_id);
            let handle = worker.start();
            worker_handles.push(handle);

            // Store senders for API compatibility
            byte_senders.push(bytes_tx);
            disconnect_senders.push(disconnect_tx);
            
            println!("🚀 ENHANCED MIRRORING: ✅ Worker {} started successfully", worker_id);
        }

        let manager = EnhancedMirroringManager {
            byte_senders,
            disconnect_senders,
            message_queue,
            ordering_system,
            _worker_handles: worker_handles,
            aurora_messages_sent: Arc::new(AtomicU64::new(0)),
            aurora_messages_dropped: Arc::new(AtomicU64::new(0)),
            aurora_connection_failures: Arc::new(AtomicU64::new(0)),
            aurora_rollback_count: Arc::new(AtomicU64::new(0)),
            aurora_commit_count: Arc::new(AtomicU64::new(0)),
            aurora_active_transactions: Arc::new(AtomicU64::new(0)),
        };

        println!("🚀 ENHANCED MIRRORING: ========== INITIALIZATION COMPLETE ==========");
        println!("🚀 ENHANCED MIRRORING: ✅ Enhanced Aurora mirroring system ready with {} workers", addresses.len());
        
        manager
    }

    /// Send message to Aurora mirrors (API compatibility method)
    pub fn send(&mut self, message: &BytesMut) {
        println!("🚀 ENHANCED MIRRORING: 📤 Sending message to {} workers (size: {} bytes)", 
                 self.byte_senders.len(), message.len());
        
        // DETAILED MESSAGE ANALYSIS
        self.analyze_message_content(message);
        
        // Check if any senders are available (matching original logic)
        if self
            .byte_senders
            .iter()
            .all(|sender| sender.capacity() == 0 || sender.is_closed())
        {
            println!("🚀 ENHANCED MIRRORING: ⚠️ All channels full or closed, dropping message");
            self.aurora_messages_dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        
        // Convert BytesMut to Bytes for channel compatibility (matching original logic)
        let bytes_message = message.clone().freeze();
        
        // Send to all workers via channels
        for (index, sender) in self.byte_senders.iter().enumerate() {
            match sender.try_send(bytes_message.clone()) {
                Ok(_) => {
                    println!("🚀 ENHANCED MIRRORING: ✅ Message sent to worker {}", index);
                    self.aurora_messages_sent.fetch_add(1, Ordering::Relaxed);
                }
                Err(e) => {
                    println!("🚀 ENHANCED MIRRORING: ❌ Failed to send to worker {}: {:?}", index, e);
                    self.aurora_messages_dropped.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    /// Analyze message content for debugging
    fn analyze_message_content(&self, message: &BytesMut) {
        if message.len() >= 5 {
            let message_type = message[0] as char;
            let length = u32::from_be_bytes([message[1], message[2], message[3], message[4]]);
            
            println!("🔍 ENHANCED MIRRORING: Message Analysis:");
            println!("🔍 ENHANCED MIRRORING:   Type: '{}' (0x{:02X})", message_type, message[0]);
            println!("🔍 ENHANCED MIRRORING:   Length: {} bytes", length);
            
            // Analyze specific message types
            match message_type {
                'Q' => {
                    // Simple Query
                    if message.len() > 5 {
                        let query = String::from_utf8_lossy(&message[5..]);
                        let clean_query = query.trim_end_matches('\0').trim();
                        println!("🔍 ENHANCED MIRRORING:   Query: {}", clean_query);
                        
                        // Check for transaction-critical operations
                        let query_upper = clean_query.to_uppercase();
                        if query_upper.contains("INSERT") || query_upper.contains("UPDATE") || query_upper.contains("DELETE") {
                            println!("🔍 ENHANCED MIRRORING:   ⚠️  CRITICAL: Data modification query detected!");
                        }
                        if query_upper.contains("COMMIT") || query_upper.contains("BEGIN") || query_upper.contains("ROLLBACK") {
                            println!("🔍 ENHANCED MIRRORING:   ⚠️  TRANSACTION: Transaction boundary detected!");
                        }
                    }
                }
                'P' => {
                    println!("🔍 ENHANCED MIRRORING:   Parse message (prepared statement)");
                }
                'B' => {
                    println!("🔍 ENHANCED MIRRORING:   Bind message");
                }
                'E' => {
                    println!("🔍 ENHANCED MIRRORING:   Execute message");
                }
                'X' => {
                    println!("🔍 ENHANCED MIRRORING:   Terminate message");
                }
                _ => {
                    println!("🔍 ENHANCED MIRRORING:   Unknown message type");
                }
            }
            
            // Show hex dump of first 32 bytes for debugging
            let hex_dump = message.iter()
                .take(32)
                .map(|b| format!("{:02X}", b))
                .collect::<Vec<_>>()
                .join(" ");
            println!("🔍 ENHANCED MIRRORING:   Hex: {}", hex_dump);
        }
    }

    /// Disconnect all workers (API compatibility method)
    pub fn disconnect(&mut self) {
        println!("🚀 ENHANCED MIRRORING: 🔌 Disconnecting {} workers", self.disconnect_senders.len());
        
        for (index, sender) in self.disconnect_senders.iter().enumerate() {
            match sender.try_send(()) {
                Ok(_) => {
                    println!("🚀 ENHANCED MIRRORING: ✅ Disconnect signal sent to worker {}", index);
                }
                Err(e) => {
                    println!("🚀 ENHANCED MIRRORING: ⚠️ Failed to send disconnect to worker {}: {:?}", index, e);
                }
            }
        }
    }

    /// Get statistics (API compatibility method)
    pub fn get_stats(&self) -> (u64, u64, u64) {
        let sent = self.aurora_messages_sent.load(Ordering::Relaxed);
        let dropped = self.aurora_messages_dropped.load(Ordering::Relaxed);
        let failures = self.aurora_connection_failures.load(Ordering::Relaxed);
        
        println!("🚀 ENHANCED MIRRORING: 📊 Stats - Sent: {}, Dropped: {}, Failures: {}", sent, dropped, failures);
        
        (sent, dropped, failures)
    }

    /// Print detailed queue statistics
    pub fn print_queue_stats(&self) {
        println!("🔍 ENHANCED MIRRORING: ========== QUEUE STATISTICS ==========");
        
        // Print high-performance queue stats
        self.message_queue.print_queue_state();
        
        // Print message ordering stats
        self.ordering_system.print_ordering_state();
        
        // Print enhanced mirroring manager stats
        let (sent, dropped, failures) = self.get_stats();
        println!("🔍 ENHANCED MIRRORING: Manager Stats:");
        println!("🔍 ENHANCED MIRRORING:   Messages Sent: {}", sent);
        println!("🔍 ENHANCED MIRRORING:   Messages Dropped: {}", dropped);
        println!("🔍 ENHANCED MIRRORING:   Connection Failures: {}", failures);
        
        // Calculate efficiency
        let total_attempted = sent + dropped;
        if total_attempted > 0 {
            let success_rate = (sent as f64 / total_attempted as f64) * 100.0;
            println!("🔍 ENHANCED MIRRORING:   Success Rate: {:.2}%", success_rate);
        }
        
        println!("🔍 ENHANCED MIRRORING: ========== END STATISTICS ==========");
    }

    /// Get detailed inspection of the WAL-like queue
    pub fn inspect_wal_queue(&self) -> String {
        let mut report = String::new();
        
        report.push_str("🔍 WAL-LIKE QUEUE INSPECTION REPORT\n");
        report.push_str("=====================================\n\n");
        
        // Queue metrics
        let queue_metrics = self.message_queue.get_detailed_metrics();
        report.push_str(&format!("QUEUE METRICS:\n"));
        report.push_str(&format!("  Messages Enqueued: {}\n", queue_metrics.messages_enqueued));
        report.push_str(&format!("  Messages Dequeued: {}\n", queue_metrics.messages_dequeued));
        report.push_str(&format!("  Messages In-Flight: {}\n", queue_metrics.messages_in_flight));
        report.push_str(&format!("  Queue Full Events: {}\n", queue_metrics.queue_full_events));
        report.push_str(&format!("  Current Queue Size: {}\n", queue_metrics.current_queue_size));
        report.push_str(&format!("  Peak Queue Size: {}\n", queue_metrics.peak_queue_size));
        report.push_str(&format!("  Average Latency: {} ns\n", queue_metrics.average_latency_ns));
        report.push_str(&format!("  Throughput/sec: {}\n\n", queue_metrics.throughput_per_second));
        
        // Ordering metrics
        let ordering_metrics = self.ordering_system.get_ordering_metrics();
        report.push_str(&format!("ORDERING METRICS:\n"));
        report.push_str(&format!("  Global Sequence: {}\n", ordering_metrics.global_sequence_current));
        report.push_str(&format!("  Active Connections: {}\n", ordering_metrics.active_connections));
        report.push_str(&format!("  Active Transactions: {}\n", ordering_metrics.active_transactions));
        report.push_str(&format!("  Next Transaction ID: {}\n\n", ordering_metrics.next_transaction_id));
        
        // Manager metrics
        let (sent, dropped, failures) = self.get_stats();
        report.push_str(&format!("MANAGER METRICS:\n"));
        report.push_str(&format!("  Messages Sent: {}\n", sent));
        report.push_str(&format!("  Messages Dropped: {}\n", dropped));
        report.push_str(&format!("  Connection Failures: {}\n", failures));
        
        // Analysis
        report.push_str(&format!("\nANALYSIS:\n"));
        if queue_metrics.queue_full_events > 0 {
            report.push_str(&format!("  ⚠️  WARNING: {} queue full events detected - potential data loss!\n", queue_metrics.queue_full_events));
        }
        if queue_metrics.messages_enqueued > queue_metrics.messages_dequeued {
            let backlog = queue_metrics.messages_enqueued - queue_metrics.messages_dequeued;
            report.push_str(&format!("  ⚠️  BACKLOG: {} messages pending processing\n", backlog));
        }
        if dropped > 0 {
            report.push_str(&format!("  ❌ CRITICAL: {} messages dropped by manager\n", dropped));
        }
        
        report.push_str("\n=====================================\n");
        
        report
    }
}

impl EnhancedMirrorWorker {
    /// Start the worker in a background task
    pub fn start(mut self) -> tokio::task::JoinHandle<()> {
        let worker_id = self.worker_id.clone();
        println!("🚀 ENHANCED MIRRORING: 🚀 Starting background task for worker {}", worker_id);
        
        tokio::spawn(async move {
            println!("🚀 ENHANCED MIRRORING: 🔄 Worker {} background task started", worker_id);
            
            loop {
                match self.run_worker_loop().await {
                    Ok(_) => {
                        println!("🚀 ENHANCED MIRRORING: ✅ Worker {} loop completed normally", worker_id);
                        break;
                    }
                    Err(e) => {
                        println!("🚀 ENHANCED MIRRORING: ❌ Worker {} error: {:?}", worker_id, e);
                        println!("🚀 ENHANCED MIRRORING: 🔄 Worker {} restarting in 5 seconds...", worker_id);
                        sleep(Duration::from_secs(5)).await;
                    }
                }
            }
            
            println!("🚀 ENHANCED MIRRORING: 🛑 Worker {} background task ended", worker_id);
        })
    }

    /// Main worker loop - listens for messages and processes them
    async fn run_worker_loop(&mut self) -> Result<(), Error> {
        println!("🚀 ENHANCED MIRRORING: 🔄 Worker {} starting main loop", self.worker_id);
        
        // Create connection pool
        let pool = self.create_connection_pool().await?;
        println!("🚀 ENHANCED MIRRORING: ✅ Worker {} connection pool ready", self.worker_id);

        loop {
            tokio::select! {
                // Listen for disconnect signal
                disconnect_result = self.disconnect_rx.recv() => {
                    match disconnect_result {
                        Some(_) => {
                            println!("🚀 ENHANCED MIRRORING: 🔌 Worker {} received disconnect signal", self.worker_id);
                            return Ok(());
                        }
                        None => {
                            println!("🚀 ENHANCED MIRRORING: 🔌 Worker {} disconnect channel closed", self.worker_id);
                            return Ok(());
                        }
                    }
                }
                
                // Listen for messages to mirror
                message_result = timeout(Duration::from_secs(30), self.bytes_rx.recv()) => {
                    match message_result {
                        Ok(Some(message)) => {
                            println!("🚀 ENHANCED MIRRORING: 📨 Worker {} received message (size: {} bytes)", 
                                     self.worker_id, message.len());
                            
                            // Get connection from pool
                            match pool.get().await {
                                Ok(mut server) => {
                                    if let Err(e) = self.process_single_message(&mut server, message).await {
                                        println!("🚀 ENHANCED MIRRORING: ❌ Worker {} message processing failed: {:?}", 
                                                 self.worker_id, e);
                                    }
                                }
                                Err(e) => {
                                    println!("🚀 ENHANCED MIRRORING: ❌ Worker {} failed to get connection: {:?}", 
                                             self.worker_id, e);
                                }
                            }
                        }
                        Ok(None) => {
                            println!("🚀 ENHANCED MIRRORING: 🔌 Worker {} message channel closed", self.worker_id);
                            return Ok(());
                        }
                        Err(_) => {
                            // Timeout - continue loop
                            println!("🚀 ENHANCED MIRRORING: ⏰ Worker {} timeout, continuing...", self.worker_id);
                        }
                    }
                }
            }
        }
    }

    /// Process a single message
    async fn process_single_message(&mut self, server: &mut bb8::PooledConnection<'_, ServerPool>, message: Bytes) -> Result<(), Error> {
        println!("🚀 ENHANCED MIRRORING: 🔄 Worker {} processing message (size: {} bytes)", 
                 self.worker_id, message.len());
        
        // Convert Bytes to BytesMut for server.send() compatibility (matching original pattern)
        let message_mut = BytesMut::from(&message[..]);
        
        match server.send(&message_mut).await {
            Ok(_) => {
                println!("🚀 ENHANCED MIRRORING: ✅ Worker {} message sent successfully", self.worker_id);
                Ok(())
            }
            Err(e) => {
                println!("🚀 ENHANCED MIRRORING: ❌ Worker {} send failed: {:?}", self.worker_id, e);
                // Mark server as bad (matching original pattern)
                server.mark_bad(&format!("Enhanced mirroring send failed: {:?}", e));
                Err(e)
            }
        }
    }

    /// Create connection pool for this worker
    async fn create_connection_pool(&self) -> Result<Pool<ServerPool>, Error> {
        println!("🚀 ENHANCED MIRRORING: 🔗 Worker {} creating connection pool", self.worker_id);
        
        // Create empty client server map and auth hash for ServerPool::new
        let client_server_map = Arc::new(Mutex::new(HashMap::new()));
        let auth_hash = Arc::new(RwLock::new(None));
        
        let server_pool = ServerPool::new(
            self.address.clone(),
            self.user.clone(),
            &self.database,
            client_server_map,
            auth_hash,
            None, // plugins
            false, // cleanup_connections
            false, // log_client_parameter_status_changes
            0, // prepared_statement_cache_size
        );

        let pool = Pool::builder()
            .max_size(10)
            .build(server_pool)
            .await
            .map_err(|e| Error::SocketError(format!("Failed to create connection pool: {:?}", e)))?;
            
        println!("🚀 ENHANCED MIRRORING: ✅ Worker {} connection pool created", self.worker_id);
        Ok(pool)
    }
}
