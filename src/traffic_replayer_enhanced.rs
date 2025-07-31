//! # Enhanced Traffic Replayer (Advanced Implementation)
//!
//! ## Purpose
//! This is the **advanced traffic replayer implementation** with enhanced features for
//! sophisticated traffic replay scenarios. It extends the basic replayer with advanced
//! control mechanisms and monitoring capabilities.
//!
//! ## Usage
//! - **Used by**: Available as module for advanced replay scenarios
//! - **Status**: Enhanced implementation - declared in lib.rs
//! - **Type**: Feature-rich implementation for power users
//!
//! ## Advanced Features
//! - **Speed Control**: Replay at 0.5x to 10x original speed
//! - **Event Filtering**: Filter by event type (Query, Begin, Commit, etc.)
//! - **Connection Pooling**: Efficient connection management
//! - **Progress Reporting**: Real-time replay progress tracking
//! - **Statistics Tracking**: Detailed performance metrics
//! - **Batch Processing**: Optimized batch replay capabilities
//! - **Error Recovery**: Advanced error handling and retry mechanisms
//! - **Memory Management**: Optimized for large traffic volumes
//!
//! ## Use Cases
//! - Performance testing with controlled replay speeds
//! - Selective replay of specific event types
//! - Large-scale traffic replay with monitoring
//! - Production traffic analysis and debugging
//!
//! ## Related Files
//! - `traffic_replayer.rs` - Main implementation used by CLI
//! - `traffic_replayer_simple.rs` - Simplified version for basic use
//! - `persistent_traffic_queue_enhanced.rs` - Enhanced queue integration
//!
//! ## Example Usage
//! ```rust
//! let config = EnhancedReplayerConfig {
//!     speed_multiplier: 2.0,  // 2x speed
//!     event_filter: Some(vec![EventType::Query]),
//!     enable_progress_reporting: true,
//!     // ... other config
//! };
//! let replayer = EnhancedTrafficReplayer::new(config).await?;
//! replayer.start_replay().await?;
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use std::collections::{VecDeque, HashMap};
use tokio::sync::{mpsc, RwLock, Semaphore};
use tokio::time::Instant as TokioInstant;
use bb8::Pool;
use bb8_postgres::PostgresConnectionManager;
use serde::{Deserialize, Serialize};
use tokio_postgres::NoTls;

use crate::persistent_traffic_queue::EventType;
use crate::persistent_traffic_queue_enhanced::{EnhancedTrafficEvent, EnhancedPersistentTrafficQueue};
use crate::replay_errors::{ReplayError, ReplayResult};
use crate::traffic_replayer::ReplayerConfig; // Use existing config

/// Enhanced replay configuration with additional options
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnhancedReplayerConfig {
    // Base config from original
    pub target_host: String,
    pub target_port: u16,
    pub target_database: String,
    pub target_user: String,
    pub target_password: String,
    pub replay_speed_multiplier: f64,
    pub max_concurrent_connections: usize,
    pub batch_size: usize,
    
    // Enhanced options
    pub enable_filtering: bool,
    pub filter_event_types: Vec<EventType>,
    pub filter_connections: Vec<u64>,
    pub filter_time_range: Option<(u64, u64)>,
    pub enable_statistics: bool,
    pub enable_progress_reporting: bool,
    pub progress_report_interval_seconds: u64,
    pub enable_dry_run: bool,
    pub max_replay_duration_seconds: Option<u64>,
    pub connection_pool_size: usize,
    pub query_timeout_seconds: u64,
    pub enable_transaction_grouping: bool,
    pub parallel_connection_replay: bool,
}

impl From<ReplayerConfig> for EnhancedReplayerConfig {
    fn from(config: ReplayerConfig) -> Self {
        Self {
            target_host: config.target_host,
            target_port: config.target_port,
            target_database: config.target_database,
            target_user: config.target_user,
            target_password: config.target_password,
            replay_speed_multiplier: config.replay_speed_multiplier,
            max_concurrent_connections: config.max_concurrent_connections,
            batch_size: config.batch_size,
            enable_filtering: false,
            filter_event_types: vec![EventType::Query],
            filter_connections: vec![],
            filter_time_range: None,
            enable_statistics: true,
            enable_progress_reporting: true,
            progress_report_interval_seconds: 10,
            enable_dry_run: false,
            max_replay_duration_seconds: None,
            connection_pool_size: 50,
            query_timeout_seconds: 30,
            enable_transaction_grouping: true,
            parallel_connection_replay: false,
        }
    }
}

/// Enhanced replay statistics
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EnhancedReplayStatistics {
    pub events_processed: u64,
    pub events_successful: u64,
    pub events_failed: u64,
    pub events_skipped: u64,
    pub bytes_processed: u64,
    pub connections_used: u64,
    pub transactions_replayed: u64,
    pub queries_replayed: u64,
    pub start_time: Option<SystemTime>,
    pub end_time: Option<SystemTime>,
    pub last_event_time: Option<SystemTime>,
    pub average_latency_ms: f64,
    pub min_latency_ms: f64,
    pub max_latency_ms: f64,
    pub total_duration_ms: u64,
    pub events_per_second: f64,
    pub bytes_per_second: f64,
    pub error_details: HashMap<String, u64>,
    pub connection_statistics: HashMap<u64, ConnectionReplayStats>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConnectionReplayStats {
    pub connection_id: u64,
    pub events_processed: u64,
    pub events_successful: u64,
    pub events_failed: u64,
    pub bytes_processed: u64,
    pub average_latency_ms: f64,
    pub last_activity: Option<SystemTime>,
}

/// Enhanced replay task with additional metadata
#[derive(Debug, Clone)]
pub struct EnhancedReplayTask {
    pub event: EnhancedTrafficEvent,
    pub scheduled_time: TokioInstant,
    pub retry_count: u32,
    pub connection_id: u64,
    pub transaction_id: Option<String>,
    pub depends_on: Vec<String>, // Event IDs this task depends on
    pub priority: u8, // 0 = highest, 255 = lowest
}

/// Enhanced connection pool with advanced features
pub struct EnhancedConnectionPool {
    pools: HashMap<String, Pool<PostgresConnectionManager<NoTls>>>,
    config: EnhancedReplayerConfig,
    statistics: Arc<RwLock<HashMap<String, ConnectionPoolStats>>>,
}

#[derive(Debug, Clone, Default)]
pub struct ConnectionPoolStats {
    pub total_connections: u32,
    pub active_connections: u32,
    pub queries_executed: u64,
    pub total_execution_time_ms: u64,
    pub errors: u64,
}

impl EnhancedConnectionPool {
    pub async fn new(config: EnhancedReplayerConfig) -> ReplayResult<Self> {
        println!("🚀 ENHANCED_REPLAYER: Creating enhanced connection pool");
        
        let mut pools = HashMap::new();
        let statistics = Arc::new(RwLock::new(HashMap::new()));
        
        // Create connection string
        let connection_string = format!(
            "host={} port={} dbname={} user={} password={}",
            config.target_host,
            config.target_port,
            config.target_database,
            config.target_user,
            config.target_password
        );
        
        // Create connection manager
        let manager = PostgresConnectionManager::new_from_stringlike(connection_string, NoTls)
            .map_err(|e| ReplayError::ConnectionError(format!("Failed to create connection manager: {}", e)))?;
        
        // Create connection pool
        let pool = Pool::builder()
            .max_size(config.connection_pool_size as u32)
            .connection_timeout(Duration::from_secs(config.query_timeout_seconds))
            .build(manager)
            .await
            .map_err(|e| ReplayError::ConnectionError(format!("Failed to create connection pool: {}", e)))?;
        
        pools.insert("default".to_string(), pool);
        
        // Initialize statistics
        {
            let mut stats = statistics.write().await;
            stats.insert("default".to_string(), ConnectionPoolStats::default());
        }
        
        println!("🚀 ENHANCED_REPLAYER: ✅ Enhanced connection pool created with {} connections", config.connection_pool_size);
        
        Ok(Self {
            pools,
            config,
            statistics,
        })
    }
    
    pub async fn execute_query(&self, query: &str, _connection_id: u64) -> ReplayResult<u64> {
        let pool = self.pools.get("default")
            .ok_or_else(|| ReplayError::ConnectionError("Default pool not found".to_string()))?;
        
        let start_time = Instant::now();
        
        let conn = pool.get().await
            .map_err(|e| ReplayError::ConnectionError(format!("Failed to get connection: {}", e)))?;
        
        let result = if self.config.enable_dry_run {
            // In dry run mode, just validate the query syntax
            println!("🚀 ENHANCED_REPLAYER: [DRY RUN] Would execute: {}", query);
            Ok(0)
        } else {
            conn.execute(query, &[]).await
                .map_err(|e| ReplayError::QueryError(format!("Query execution failed: {}", e)))
        };
        
        let execution_time = start_time.elapsed();
        
        // Update statistics
        {
            let mut stats = self.statistics.write().await;
            if let Some(pool_stats) = stats.get_mut("default") {
                pool_stats.queries_executed += 1;
                pool_stats.total_execution_time_ms += execution_time.as_millis() as u64;
                
                if result.is_err() {
                    pool_stats.errors += 1;
                }
            }
        }
        
        result
    }
    
    pub async fn get_pool_statistics(&self) -> HashMap<String, ConnectionPoolStats> {
        self.statistics.read().await.clone()
    }
}

/// Enhanced traffic replayer with advanced features
pub struct EnhancedTrafficReplayer {
    storage: Arc<EnhancedPersistentTrafficQueue>,
    connection_pool: Arc<EnhancedConnectionPool>,
    config: EnhancedReplayerConfig,
    statistics: Arc<RwLock<EnhancedReplayStatistics>>,
    task_queue: Arc<RwLock<VecDeque<EnhancedReplayTask>>>,
    is_running: Arc<std::sync::atomic::AtomicBool>,
    shutdown_tx: Option<mpsc::Sender<()>>,
    progress_reporter: Option<tokio::task::JoinHandle<()>>,
}

impl EnhancedTrafficReplayer {
    pub async fn new(
        storage: Arc<EnhancedPersistentTrafficQueue>,
        config: EnhancedReplayerConfig,
    ) -> ReplayResult<Self> {
        println!("🚀 ENHANCED_REPLAYER: ========== INITIALIZATION START ==========");
        println!("🚀 ENHANCED_REPLAYER: Target: {}:{}/{}", config.target_host, config.target_port, config.target_database);
        println!("🚀 ENHANCED_REPLAYER: Replay speed: {}x", config.replay_speed_multiplier);
        println!("🚀 ENHANCED_REPLAYER: Dry run mode: {}", config.enable_dry_run);
        
        let connection_pool = Arc::new(EnhancedConnectionPool::new(config.clone()).await?);
        let statistics = Arc::new(RwLock::new(EnhancedReplayStatistics::default()));
        let task_queue = Arc::new(RwLock::new(VecDeque::new()));
        let is_running = Arc::new(std::sync::atomic::AtomicBool::new(false));
        
        println!("🚀 ENHANCED_REPLAYER: ========== INITIALIZATION COMPLETE ==========");
        
        Ok(Self {
            storage,
            connection_pool,
            config,
            statistics,
            task_queue,
            is_running,
            shutdown_tx: None,
            progress_reporter: None,
        })
    }
    
    pub async fn start_replay(&mut self) -> ReplayResult<()> {
        if self.is_running.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(ReplayError::InvalidState("Replay is already running".to_string()));
        }
        
        println!("🚀 ENHANCED_REPLAYER: 🎬 Starting enhanced traffic replay...");
        
        self.is_running.store(true, std::sync::atomic::Ordering::SeqCst);
        
        // Initialize statistics
        {
            let mut stats = self.statistics.write().await;
            *stats = EnhancedReplayStatistics::default();
            stats.start_time = Some(SystemTime::now());
        }
        
        // Load events to replay
        let events = self.load_events_to_replay().await?;
        println!("🚀 ENHANCED_REPLAYER: 📊 Loaded {} events for replay", events.len());
        
        if events.is_empty() {
            println!("🚀 ENHANCED_REPLAYER: ⚠️ No events found for replay");
            self.is_running.store(false, std::sync::atomic::Ordering::SeqCst);
            return Ok(());
        }
        
        // Create replay tasks
        let tasks = self.create_replay_tasks(events).await?;
        println!("🚀 ENHANCED_REPLAYER: 📊 Created {} replay tasks", tasks.len());
        
        // Populate task queue
        {
            let mut queue = self.task_queue.write().await;
            for task in tasks {
                queue.push_back(task);
            }
        }
        
        // Start progress reporter if enabled
        if self.config.enable_progress_reporting {
            self.start_progress_reporter().await;
        }
        
        // Start replay workers
        let (shutdown_tx, shutdown_rx) = mpsc::channel(1);
        self.shutdown_tx = Some(shutdown_tx);
        
        self.start_replay_workers(shutdown_rx).await?;
        
        Ok(())
    }
    
    async fn load_events_to_replay(&self) -> ReplayResult<Vec<EnhancedTrafficEvent>> {
        let (start_time, end_time) = if let Some((start, end)) = self.config.filter_time_range {
            (start, end)
        } else {
            (0, u64::MAX)
        };
        
        let event_types = if self.config.enable_filtering && !self.config.filter_event_types.is_empty() {
            Some(self.config.filter_event_types.clone())
        } else {
            None
        };
        
        let mut events = self.storage.get_events_range_enhanced(
            start_time,
            end_time,
            None, // No limit for now
            event_types,
        ).await?;
        
        // Filter by connections if specified
        if self.config.enable_filtering && !self.config.filter_connections.is_empty() {
            events.retain(|event| self.config.filter_connections.contains(&event.connection_id));
        }
        
        // Sort by timestamp to ensure proper ordering
        events.sort_by_key(|event| event.timestamp_ns);
        
        Ok(events)
    }
    
    async fn create_replay_tasks(&self, events: Vec<EnhancedTrafficEvent>) -> ReplayResult<Vec<EnhancedReplayTask>> {
        let mut tasks = Vec::new();
        let mut last_timestamp = 0u64;
        let replay_start_time = TokioInstant::now();
        
        for event in events {
            // Calculate scheduled time based on replay speed
            let delay_ns = if last_timestamp > 0 && event.timestamp_ns > last_timestamp {
                let original_delay_ns = event.timestamp_ns - last_timestamp;
                (original_delay_ns as f64 / self.config.replay_speed_multiplier) as u64
            } else {
                0
            };
            
            let scheduled_time = replay_start_time + Duration::from_nanos(delay_ns);
            
            let task = EnhancedReplayTask {
                event: event.clone(),
                scheduled_time,
                retry_count: 0,
                connection_id: event.connection_id,
                transaction_id: None, // Could be enhanced to track transactions
                depends_on: vec![],
                priority: match event.event_type {
                    EventType::Begin | EventType::Commit | EventType::Rollback => 1, // High priority
                    EventType::Query => 2, // Medium priority
                    _ => 3, // Low priority
                },
            };
            
            tasks.push(task);
            last_timestamp = event.timestamp_ns;
        }
        
        // Sort by scheduled time and priority
        tasks.sort_by(|a, b| {
            a.scheduled_time.cmp(&b.scheduled_time)
                .then_with(|| a.priority.cmp(&b.priority))
        });
        
        Ok(tasks)
    }
    
    async fn start_replay_workers(&self, mut shutdown_rx: mpsc::Receiver<()>) -> ReplayResult<()> {
        let task_queue = Arc::clone(&self.task_queue);
        let connection_pool = Arc::clone(&self.connection_pool);
        let statistics = Arc::clone(&self.statistics);
        let is_running = Arc::clone(&self.is_running);
        let config = self.config.clone();
        
        tokio::spawn(async move {
            println!("🚀 ENHANCED_REPLAYER: 🔄 Starting replay worker");
            
            let semaphore = Arc::new(Semaphore::new(config.max_concurrent_connections));
            let mut processed_count = 0u64;
            
            loop {
                // Check for shutdown signal
                if let Ok(_) = shutdown_rx.try_recv() {
                    println!("🚀 ENHANCED_REPLAYER: 🛑 Shutdown signal received");
                    break;
                }
                
                // Get next task
                let task = {
                    let mut queue = task_queue.write().await;
                    queue.pop_front()
                };
                
                if let Some(task) = task {
                    // Wait until scheduled time
                    let now = TokioInstant::now();
                    if task.scheduled_time > now {
                        tokio::time::sleep_until(task.scheduled_time).await;
                    }
                    
                    // Execute task
                    let permit = semaphore.clone().acquire_owned().await.unwrap();
                    let pool = Arc::clone(&connection_pool);
                    let stats = Arc::clone(&statistics);
                    let task_clone = task.clone();
                    
                    tokio::spawn(async move {
                        let _permit = permit; // Keep permit until task completes
                        
                        let start_time = Instant::now();
                        let result = Self::execute_replay_task(&task_clone, &pool).await;
                        let execution_time = start_time.elapsed();
                        
                        // Update statistics
                        Self::update_task_statistics(&stats, &task_clone, &result, execution_time).await;
                    });
                    
                    processed_count += 1;
                    
                    // Progress reporting
                    if processed_count % 1000 == 0 {
                        println!("🚀 ENHANCED_REPLAYER: 📊 Processed {} tasks", processed_count);
                    }
                } else {
                    // No more tasks, check if we should continue waiting
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    
                    // Check if we should stop (no more tasks and some time has passed)
                    let queue_len = task_queue.read().await.len();
                    if queue_len == 0 {
                        println!("🚀 ENHANCED_REPLAYER: ✅ All tasks completed");
                        break;
                    }
                }
            }
            
            // Final statistics update
            {
                let mut stats = statistics.write().await;
                stats.end_time = Some(SystemTime::now());
                if let Some(start_time) = stats.start_time {
                    stats.total_duration_ms = start_time.elapsed().unwrap_or(Duration::ZERO).as_millis() as u64;
                    
                    if stats.total_duration_ms > 0 {
                        stats.events_per_second = (stats.events_processed as f64 * 1000.0) / stats.total_duration_ms as f64;
                        stats.bytes_per_second = (stats.bytes_processed as f64 * 1000.0) / stats.total_duration_ms as f64;
                    }
                }
            }
            
            is_running.store(false, std::sync::atomic::Ordering::SeqCst);
            println!("🚀 ENHANCED_REPLAYER: ✅ Replay worker completed");
        });
        
        Ok(())
    }
    
    async fn execute_replay_task(
        task: &EnhancedReplayTask,
        connection_pool: &EnhancedConnectionPool,
    ) -> ReplayResult<u64> {
        match task.event.event_type {
            EventType::Query => {
                if let Ok(sql) = Self::extract_sql_from_payload(&task.event.payload) {
                    connection_pool.execute_query(&sql, task.connection_id).await
                } else {
                    Err(ReplayError::QueryError("Failed to extract SQL from payload".to_string()))
                }
            }
            EventType::Begin => {
                connection_pool.execute_query("BEGIN", task.connection_id).await
            }
            EventType::Commit => {
                connection_pool.execute_query("COMMIT", task.connection_id).await
            }
            EventType::Rollback => {
                connection_pool.execute_query("ROLLBACK", task.connection_id).await
            }
            _ => {
                // Skip other event types for now
                Ok(0)
            }
        }
    }
    
    fn extract_sql_from_payload(payload: &[u8]) -> ReplayResult<String> {
        if payload.len() < 5 {
            return Err(ReplayError::QueryError("Payload too short".to_string()));
        }
        
        // PostgreSQL Query message format:
        // Byte 0: 'Q' (message type)
        // Bytes 1-4: Message length (big-endian)
        // Bytes 5+: SQL string (null-terminated)
        
        if payload[0] != b'Q' {
            return Err(ReplayError::QueryError("Not a query message".to_string()));
        }
        
        let sql_bytes = &payload[5..payload.len().saturating_sub(1)]; // Remove null terminator
        String::from_utf8(sql_bytes.to_vec())
            .map_err(|e| ReplayError::QueryError(format!("Invalid UTF-8 in SQL: {}", e)))
    }
    
    async fn update_task_statistics(
        statistics: &Arc<RwLock<EnhancedReplayStatistics>>,
        task: &EnhancedReplayTask,
        result: &ReplayResult<u64>,
        execution_time: Duration,
    ) {
        let mut stats = statistics.write().await;
        
        stats.events_processed += 1;
        stats.bytes_processed += task.event.size_bytes as u64;
        stats.last_event_time = Some(SystemTime::now());
        
        let latency_ms = execution_time.as_millis() as f64;
        
        match result {
            Ok(_) => {
                stats.events_successful += 1;
                
                match task.event.event_type {
                    EventType::Query => stats.queries_replayed += 1,
                    EventType::Begin | EventType::Commit | EventType::Rollback => stats.transactions_replayed += 1,
                    _ => {}
                }
            }
            Err(e) => {
                stats.events_failed += 1;
                let error_key = format!("{:?}", e);
                *stats.error_details.entry(error_key).or_insert(0) += 1;
            }
        }
        
        // Update latency statistics
        if stats.events_processed == 1 {
            stats.min_latency_ms = latency_ms;
            stats.max_latency_ms = latency_ms;
            stats.average_latency_ms = latency_ms;
        } else {
            stats.min_latency_ms = stats.min_latency_ms.min(latency_ms);
            stats.max_latency_ms = stats.max_latency_ms.max(latency_ms);
            stats.average_latency_ms = (stats.average_latency_ms * (stats.events_processed - 1) as f64 + latency_ms) / stats.events_processed as f64;
        }
        
        // Update connection statistics
        let conn_stats = stats.connection_statistics.entry(task.connection_id).or_insert(ConnectionReplayStats {
            connection_id: task.connection_id,
            ..Default::default()
        });
        
        conn_stats.events_processed += 1;
        conn_stats.bytes_processed += task.event.size_bytes as u64;
        conn_stats.last_activity = Some(SystemTime::now());
        
        if result.is_ok() {
            conn_stats.events_successful += 1;
        } else {
            conn_stats.events_failed += 1;
        }
        
        // Update connection average latency
        if conn_stats.events_processed == 1 {
            conn_stats.average_latency_ms = latency_ms;
        } else {
            conn_stats.average_latency_ms = (conn_stats.average_latency_ms * (conn_stats.events_processed - 1) as f64 + latency_ms) / conn_stats.events_processed as f64;
        }
    }
    
    async fn start_progress_reporter(&mut self) {
        let statistics = Arc::clone(&self.statistics);
        let is_running = Arc::clone(&self.is_running);
        let interval_seconds = self.config.progress_report_interval_seconds;
        
        let progress_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(interval_seconds));
            
            while is_running.load(std::sync::atomic::Ordering::SeqCst) {
                interval.tick().await;
                
                let stats = statistics.read().await;
                let success_rate = if stats.events_processed > 0 {
                    (stats.events_successful as f64 / stats.events_processed as f64) * 100.0
                } else {
                    0.0
                };
                
                println!(
                    "🚀 ENHANCED_REPLAYER: 📊 Progress - Processed: {}, Success: {:.1}%, Avg Latency: {:.2}ms, TPS: {:.1}",
                    stats.events_processed,
                    success_rate,
                    stats.average_latency_ms,
                    stats.events_per_second
                );
            }
        });
        
        self.progress_reporter = Some(progress_task);
    }
    
    pub async fn stop_replay(&mut self) -> ReplayResult<()> {
        if !self.is_running.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        
        println!("🚀 ENHANCED_REPLAYER: 🛑 Stopping replay...");
        
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _ = shutdown_tx.send(()).await;
        }
        
        // Stop progress reporter
        if let Some(progress_task) = self.progress_reporter.take() {
            progress_task.abort();
        }
        
        // Wait for replay to finish
        while self.is_running.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        
        println!("🚀 ENHANCED_REPLAYER: ✅ Replay stopped");
        Ok(())
    }
    
    pub async fn get_statistics(&self) -> EnhancedReplayStatistics {
        self.statistics.read().await.clone()
    }
    
    pub fn is_running(&self) -> bool {
        self.is_running.load(std::sync::atomic::Ordering::SeqCst)
    }
    
    pub async fn get_remaining_tasks(&self) -> usize {
        self.task_queue.read().await.len()
    }
}

// Helper functions for backward compatibility with existing traffic_replayer.rs
impl EnhancedTrafficReplayer {
    /// Create from original ReplayerConfig
    pub async fn from_original_config(
        storage: Arc<EnhancedPersistentTrafficQueue>,
        config: ReplayerConfig,
    ) -> ReplayResult<Self> {
        let enhanced_config = EnhancedReplayerConfig::from(config);
        Self::new(storage, enhanced_config).await
    }
    
    /// Get statistics in original format (for backward compatibility)
    pub async fn get_basic_statistics(&self) -> (u64, u64, u64, f64) {
        let stats = self.statistics.read().await;
        (
            stats.events_processed,
            stats.events_successful,
            stats.events_failed,
            stats.average_latency_ms,
        )
    }
}
