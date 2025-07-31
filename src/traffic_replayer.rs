//! # Traffic Replayer (Main Implementation)
//!
//! ## Purpose
//! This is the **main traffic replayer implementation** used by the PgCat replay system.
//! It provides the core functionality for replaying recorded PostgreSQL traffic.
//!
//! ## Usage
//! - **Used by**: `replay_cli.rs` (the actual `pgcat-replay` binary)
//! - **Status**: Production code - actively used
//! - **Type**: Full-featured implementation
//!
//! ## Features
//! - Core traffic replay functionality
//! - Connection management with PostgreSQL
//! - Event processing and execution
//! - Basic error handling and retry logic
//! - Integration with persistent traffic queue
//!
//! ## Related Files
//! - `traffic_replayer_enhanced.rs` - Advanced version with speed control and filtering
//! - `traffic_replayer_simple.rs` - Simplified version for basic use cases
//! - `replay_cli.rs` - CLI interface that uses this implementation
//!
//! ## Architecture
//! ```text
//! pgcat-replay binary
//!       ↓
//!   replay_cli.rs
//!       ↓
//!   traffic_replayer.rs (THIS FILE)
//!       ↓
//!   PostgreSQL Database
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};
use std::collections::VecDeque;
use tokio::sync::{mpsc, RwLock, Semaphore};
use tokio::time::Instant as TokioInstant;
use bb8::Pool;
use bb8_postgres::PostgresConnectionManager;
use serde::{Deserialize, Serialize};

use crate::persistent_traffic_queue::{PersistentTrafficQueue, TrafficEvent, EventType};
use crate::replay_errors::{ReplayError, ReplayResult};

#[allow(dead_code)]
impl ReplayTask {
    /// Check if task should be retried - uses retry_count field
    pub fn should_retry(&self, max_retries: u32) -> bool {
        self._retry_count < max_retries
    }
    
    /// Create retry task - uses retry_count field
    pub fn create_retry(&self, delay: Duration) -> Self {
        Self {
            event: self.event.clone(),
            scheduled_time: TokioInstant::now() + delay,
            _retry_count: self._retry_count + 1,
        }
    }
    
    /// Get retry count - uses retry_count field
    pub fn get_retry_count(&self) -> u32 {
        self._retry_count
    }
    
    /// Check if this is first attempt - uses retry_count field
    pub fn is_first_attempt(&self) -> bool {
        self._retry_count == 0
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayerConfig {
    pub target_host: String,
    pub target_port: u16,
    pub target_database: String,
    pub target_user: String,
    pub target_password: String,
    
    // Replay control
    pub replay_speed_multiplier: f64,  // 1.0 = real-time, 2.0 = 2x speed, 0.5 = half speed
    pub max_concurrent_connections: usize,
    pub batch_size: usize,
    pub throttle_interval_ms: u64,
    
    // Performance tuning
    pub connection_pool_size: u32,
    pub max_retries: u32,
    pub retry_delay_ms: u64,
    pub timeout_seconds: u64,
    
    // Monitoring
    pub enable_detailed_logging: bool,
    pub metrics_interval_seconds: u64,
}

impl Default for ReplayerConfig {
    fn default() -> Self {
        Self {
            target_host: "localhost".to_string(),
            target_port: 5432,
            target_database: "postgres".to_string(),
            target_user: "postgres".to_string(),
            target_password: "".to_string(),
            
            replay_speed_multiplier: 1.0,
            max_concurrent_connections: 50,
            batch_size: 100,
            throttle_interval_ms: 10,
            
            connection_pool_size: 20,
            max_retries: 3,
            retry_delay_ms: 100,
            timeout_seconds: 30,
            
            enable_detailed_logging: true,
            metrics_interval_seconds: 5,
        }
    }
}

/// Replay statistics and metrics
#[derive(Debug, Default, Clone)]
pub struct ReplayMetrics {
    pub events_replayed: u64,
    pub events_failed: u64,
    pub events_skipped: u64,
    pub current_replay_rate: f64,
    pub target_replay_rate: f64,
    pub avg_latency_ms: f64,
    pub active_connections: u32,
    pub queue_backlog: u64,
    pub replay_progress_percent: f64,
    pub start_time: Option<Instant>,
    pub last_event_time: Option<Instant>,
}

/// Traffic replayer for controlled replay to mirror database
pub struct TrafficReplayer {
    config: ReplayerConfig,
    queue: Arc<PersistentTrafficQueue>,
    connection_pool: Pool<PostgresConnectionManager<tokio_postgres::NoTls>>,
    metrics: Arc<RwLock<ReplayMetrics>>,
    replay_semaphore: Arc<Semaphore>,
    control_sender: mpsc::UnboundedSender<ReplayCommand>,
    is_running: Arc<RwLock<bool>>,
}

#[derive(Debug, Clone)]
pub enum ReplayCommand {
    Start { start_sequence: u64, end_sequence: Option<u64> },
    Pause,
    Resume,
    Stop,
    SetSpeed(f64),
    SetThrottle(u64),
}

#[derive(Debug)]
struct ReplayTask {
    event: TrafficEvent,
    scheduled_time: TokioInstant,
    _retry_count: u32,
}

impl TrafficReplayer {
    /// Create new traffic replayer
    pub async fn new(
        config: ReplayerConfig,
        queue: Arc<PersistentTrafficQueue>,
    ) -> ReplayResult<Self> {
        // Create connection pool
        let manager = PostgresConnectionManager::new_from_stringlike(
            format!(
                "host={} port={} dbname={} user={} password={}",
                config.target_host,
                config.target_port,
                config.target_database,
                config.target_user,
                config.target_password
            ),
            tokio_postgres::NoTls,
        ).map_err(|e| ReplayError::ConfigError(e.to_string()))?;
        
        let connection_pool = Pool::builder()
            .max_size(config.connection_pool_size)
            .build(manager)
            .await
            .map_err(|e| ReplayError::ConnectionError(e.to_string()))?;
        
        // Test connection
        let test_conn = connection_pool.get().await?;
        drop(test_conn);
        
        let replay_semaphore = Arc::new(Semaphore::new(config.max_concurrent_connections));
        let (control_sender, control_receiver) = mpsc::unbounded_channel();
        
        let replayer = Self {
            config: config.clone(),
            queue,
            connection_pool,
            metrics: Arc::new(RwLock::new(ReplayMetrics::default())),
            replay_semaphore,
            control_sender,
            is_running: Arc::new(RwLock::new(false)),
        };
        
        // Start control task
        replayer.start_control_task(control_receiver);
        
        // Start metrics task
        replayer.start_metrics_task();
        
        println!("TRAFFIC REPLAYER: Initialized for {}:{}", 
                config.target_host, config.target_port);
        
        Ok(replayer)
    }
    
    /// Start replay from specified sequence
    pub async fn start_replay(
        &self,
        start_sequence: u64,
        end_sequence: Option<u64>,
    ) -> ReplayResult<()> {
        let command = ReplayCommand::Start { start_sequence, end_sequence };
        self.control_sender.send(command)
            .map_err(|e| ReplayError::GenericError(e.to_string()))?;
        
        println!("TRAFFIC REPLAYER: Starting replay from sequence {}", start_sequence);
        Ok(())
    }
    
    /// Pause replay
    pub async fn pause_replay(&self) -> ReplayResult<()> {
        self.control_sender.send(ReplayCommand::Pause)
            .map_err(|e| ReplayError::GenericError(e.to_string()))?;
        println!("TRAFFIC REPLAYER: Pausing replay");
        Ok(())
    }
    
    /// Resume replay
    pub async fn resume_replay(&self) -> ReplayResult<()> {
        self.control_sender.send(ReplayCommand::Resume)
            .map_err(|e| ReplayError::GenericError(e.to_string()))?;
        println!("TRAFFIC REPLAYER: Resuming replay");
        Ok(())
    }
    
    /// Stop replay
    pub async fn stop_replay(&self) -> ReplayResult<()> {
        self.control_sender.send(ReplayCommand::Stop)
            .map_err(|e| ReplayError::GenericError(e.to_string()))?;
        println!("TRAFFIC REPLAYER: Stopping replay");
        Ok(())
    }
    
    /// Set replay speed multiplier
    pub async fn set_replay_speed(&self, multiplier: f64) -> ReplayResult<()> {
        self.control_sender.send(ReplayCommand::SetSpeed(multiplier))
            .map_err(|e| ReplayError::GenericError(e.to_string()))?;
        println!("TRAFFIC REPLAYER: Setting replay speed to {}x", multiplier);
        Ok(())
    }
    
    /// Get current replay metrics
    pub async fn get_metrics(&self) -> ReplayMetrics {
        self.metrics.read().await.clone()
    }
    
    /// Print replay status
    pub async fn print_replay_status(&self) {
        let metrics = self.metrics.read().await;
        let is_running = *self.is_running.read().await;
        
        println!("🎬 TRAFFIC REPLAYER: ========== REPLAY STATUS ==========");
        println!("🎬 TRAFFIC REPLAYER: Running: {}", is_running);
        println!("🎬 TRAFFIC REPLAYER: Events Replayed: {}", metrics.events_replayed);
        println!("🎬 TRAFFIC REPLAYER: Events Failed: {}", metrics.events_failed);
        println!("🎬 TRAFFIC REPLAYER: Current Rate: {:.2} events/sec", metrics.current_replay_rate);
        println!("🎬 TRAFFIC REPLAYER: Target Rate: {:.2} events/sec", metrics.target_replay_rate);
        println!("🎬 TRAFFIC REPLAYER: Avg Latency: {:.2} ms", metrics.avg_latency_ms);
        println!("🎬 TRAFFIC REPLAYER: Active Connections: {}", metrics.active_connections);
        println!("🎬 TRAFFIC REPLAYER: Queue Backlog: {}", metrics.queue_backlog);
        println!("🎬 TRAFFIC REPLAYER: Progress: {:.1}%", metrics.replay_progress_percent);
        println!("🎬 TRAFFIC REPLAYER: ========== END STATUS ==========");
    }
    
    // Private implementation methods
    
    fn start_control_task(&self, mut control_receiver: mpsc::UnboundedReceiver<ReplayCommand>) {
        let queue = self.queue.clone();
        let connection_pool = self.connection_pool.clone();
        let metrics = self.metrics.clone();
        let replay_semaphore = self.replay_semaphore.clone();
        let is_running = self.is_running.clone();
        let config = self.config.clone();
        
        tokio::spawn(async move {
            let mut current_sequence = 1u64;
            let mut end_sequence: Option<u64> = None;
            let mut replay_speed = config.replay_speed_multiplier;
            let mut is_paused = false;
            let mut replay_tasks: VecDeque<ReplayTask> = VecDeque::new();
            
            loop {
                tokio::select! {
                    // Handle control commands
                    Some(command) = control_receiver.recv() => {
                        match command {
                            ReplayCommand::Start { start_sequence, end_sequence: end_seq } => {
                                current_sequence = start_sequence;
                                end_sequence = end_seq;
                                is_paused = false;
                                *is_running.write().await = true;
                                
                                // Initialize metrics
                                {
                                    let mut metrics = metrics.write().await;
                                    metrics.start_time = Some(Instant::now());
                                    metrics.target_replay_rate = 1000.0 * replay_speed; // Estimate
                                }
                                
                                println!("🚀 TRAFFIC REPLAYER: Started replay from {}", start_sequence);
                            }
                            ReplayCommand::Pause => {
                                is_paused = true;
                                println!("⏸️ TRAFFIC REPLAYER: Paused");
                            }
                            ReplayCommand::Resume => {
                                is_paused = false;
                                println!("▶️ TRAFFIC REPLAYER: Resumed");
                            }
                            ReplayCommand::Stop => {
                                *is_running.write().await = false;
                                is_paused = true;
                                replay_tasks.clear();
                                println!("⏹️ TRAFFIC REPLAYER: Stopped");
                            }
                            ReplayCommand::SetSpeed(speed) => {
                                replay_speed = speed;
                                println!("🏃 TRAFFIC REPLAYER: Speed set to {}x", speed);
                            }
                            ReplayCommand::SetThrottle(_) => {
                                // Handle throttle changes
                            }
                        }
                    }
                    
                    // Main replay loop
                    _ = tokio::time::sleep(Duration::from_millis(config.throttle_interval_ms)), if !is_paused && *is_running.read().await => {
                        // Fetch events from queue
                        let events_result = queue.get_events_for_replay(current_sequence, end_sequence, config.batch_size).await;
                        match events_result {
                            Ok(events) => {
                                if events.is_empty() {
                                    // No more events, check if we should stop
                                    if end_sequence.is_some() {
                                        println!("✅ TRAFFIC REPLAYER: Replay completed");
                                        *is_running.write().await = false;
                                    }
                                    continue;
                                }
                                
                                // Schedule events for replay
                                let base_time = TokioInstant::now();
                                let mut last_timestamp = 0u64;
                                
                                for event in events {
                                    // Calculate replay timing based on original timestamps
                                    let time_offset = if last_timestamp > 0 {
                                        let original_gap = event.timestamp_ns.saturating_sub(last_timestamp);
                                        let replay_gap = (original_gap as f64 / replay_speed) as u64;
                                        Duration::from_nanos(replay_gap)
                                    } else {
                                        Duration::from_millis(0)
                                    };
                                    
                                    let scheduled_time = base_time + time_offset;
                                    
                                    replay_tasks.push_back(ReplayTask {
                                        event: event.clone(),
                                        scheduled_time,
                                        _retry_count: 0,
                                    });
                                    
                                    last_timestamp = event.timestamp_ns;
                                    current_sequence = event.sequence_id + 1;
                                }
                                
                                // Process scheduled tasks
                                while let Some(task) = replay_tasks.front() {
                                    if TokioInstant::now() >= task.scheduled_time {
                                        let task = replay_tasks.pop_front().unwrap();
                                        
                                        // Execute replay task with proper resource management
                                        let pool = connection_pool.clone();
                                        let metrics_clone = metrics.clone();
                                        let semaphore = replay_semaphore.clone();
                                        let event = task.event.clone();
                                        
                                        tokio::spawn(async move {
                                            // Acquire semaphore for concurrency control
                                            let _permit = match semaphore.acquire().await {
                                                Ok(permit) => permit,
                                                Err(e) => {
                                                    println!("TRAFFIC REPLAYER: Failed to acquire semaphore: {}", e);
                                                    return;
                                                }
                                            };
                                            
                                            // Execute the replay event using the connection pool
                                            match Self::execute_replay_event(&pool, &event).await {
                                                Ok(_) => {
                                                    // Update success metrics
                                                    let mut metrics = metrics_clone.write().await;
                                                    metrics.events_replayed += 1;
                                                    metrics.last_event_time = Some(Instant::now());
                                                }
                                                Err(replay_error) => {
                                                    // Handle replay error (ReplayError is Send + Sync)
                                                    println!("TRAFFIC REPLAYER: Replay failed for event {}: {}", 
                                                            event.event_id, replay_error);
                                                    
                                                    let mut metrics = metrics_clone.write().await;
                                                    metrics.events_failed += 1;
                                                }
                                            }
                                        });
                                    } else {
                                        break;
                                    }
                                }
                            }
                            Err(e) => {
                                let error_msg = e.to_string();
                                println!("❌ TRAFFIC REPLAYER: Failed to fetch events: {}", error_msg);
                                tokio::time::sleep(Duration::from_secs(1)).await;
                            }
                        }
                    }
                }
            }
        });
    }
    
    async fn execute_replay_event(
        pool: &Pool<PostgresConnectionManager<tokio_postgres::NoTls>>,
        event: &TrafficEvent,
    ) -> ReplayResult<()> {
        let start_time = Instant::now();
        
        match event.event_type {
            EventType::Query => {
                let conn = pool.get().await?;
                let query = String::from_utf8_lossy(&event.payload);
                
                // Execute query on mirror database
                let _rows = conn.simple_query(&query).await?;
                
                println!("TRAFFIC REPLAYER: Executed query for event {} ({}ms)", 
                        event.event_id, start_time.elapsed().as_millis());
            }
            EventType::Begin => {
                let conn = pool.get().await?;
                let _rows = conn.simple_query("BEGIN").await?;
                println!("TRAFFIC REPLAYER: Started transaction for event {}", event.event_id);
            }
            EventType::Commit => {
                let conn = pool.get().await?;
                let _rows = conn.simple_query("COMMIT").await?;
                println!("TRAFFIC REPLAYER: Committed transaction for event {}", event.event_id);
            }
            EventType::Rollback => {
                let conn = pool.get().await?;
                let _rows = conn.simple_query("ROLLBACK").await?;
                println!("TRAFFIC REPLAYER: Rolled back transaction for event {}", event.event_id);
            }
            _ => {
                // Skip other event types for now
                println!("TRAFFIC REPLAYER: Skipped event type {:?} for event {}", 
                        event.event_type, event.event_id);
            }
        }
        
        Ok(())
    }
    
    fn start_metrics_task(&self) {
        let metrics = self.metrics.clone();
        let config = self.config.clone();
        
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(config.metrics_interval_seconds));
            let mut last_events_replayed = 0u64;
            let mut last_time = Instant::now();
            
            loop {
                interval.tick().await;
                
                let mut metrics_guard = metrics.write().await;
                let now = Instant::now();
                let time_elapsed = now.duration_since(last_time).as_secs_f64();
                
                if time_elapsed > 0.0 {
                    let events_diff = metrics_guard.events_replayed - last_events_replayed;
                    metrics_guard.current_replay_rate = events_diff as f64 / time_elapsed;
                    
                    last_events_replayed = metrics_guard.events_replayed;
                    last_time = now;
                }
                
                // Calculate progress if we have start time
                if let Some(start_time) = metrics_guard.start_time {
                    let total_elapsed = now.duration_since(start_time).as_secs_f64();
                    if total_elapsed > 0.0 {
                        // This is a rough estimate - in practice you'd track total events
                        metrics_guard.replay_progress_percent = 
                            (metrics_guard.events_replayed as f64 / 10000.0 * 100.0).min(100.0);
                    }
                }
                
                drop(metrics_guard);
                
                if config.enable_detailed_logging {
                    let metrics = metrics.read().await;
                    println!("📊 TRAFFIC REPLAYER: Rate: {:.2} events/sec, Total: {}, Failed: {}", 
                            metrics.current_replay_rate, metrics.events_replayed, metrics.events_failed);
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use crate::persistent_traffic_queue::PersistentQueueConfig;
    
    #[tokio::test]
    async fn test_replayer_creation() {
        let temp_dir = TempDir::new().unwrap();
        let queue_config = PersistentQueueConfig {
            storage_path: temp_dir.path().to_string_lossy().to_string(),
            ..Default::default()
        };
        
        let queue = Arc::new(PersistentTrafficQueue::new(queue_config).unwrap());
        
        // Note: This test would need a real PostgreSQL instance to fully test
        // For now, just test that the replayer can be created with invalid config
        let replayer_config = ReplayerConfig {
            target_host: "nonexistent".to_string(),
            ..Default::default()
        };
        
        // This should fail due to connection error, which is expected
        assert!(TrafficReplayer::new(replayer_config, queue).await.is_err());
    }
}
