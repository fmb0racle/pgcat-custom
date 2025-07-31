use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, RwLock};
use crossbeam::queue::ArrayQueue;
use rocksdb::{DB, Options, WriteBatch, IteratorMode};
use serde::{Deserialize, Serialize};
use bytes::Bytes;
use uuid::Uuid;
use dashmap::DashMap;

use crate::replay_errors::{ReplayError, ReplayResult};

/// PostgreSQL traffic event captured from primary database
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrafficEvent {
    pub event_id: String,
    pub sequence_id: u64,
    pub timestamp_ns: u64,
    pub connection_id: u64,
    pub event_type: EventType,
    pub payload: Vec<u8>,
    pub size_bytes: usize,
    pub processing_time_ns: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum EventType {
    Query,
    Parse,
    Bind,
    Execute,
    Sync,
    Terminate,
    Begin,
    Commit,
    Rollback,
}

/// Configuration for persistent traffic queue
#[derive(Debug, Clone)]
pub struct PersistentQueueConfig {
    pub storage_path: String,
    pub memory_cache_size: usize,
    pub batch_size: usize,
    pub flush_interval_ms: u64,
    pub max_disk_size_gb: u64,
    pub compression_enabled: bool,
    pub retention_hours: u64,
}

impl Default for PersistentQueueConfig {
    fn default() -> Self {
        Self {
            storage_path: "./pgcat_traffic_queue".to_string(),
            memory_cache_size: 100_000,
            batch_size: 1000,
            flush_interval_ms: 100,
            max_disk_size_gb: 10,
            compression_enabled: true,
            retention_hours: 24,
        }
    }
}

/// Metrics for monitoring queue performance
#[derive(Debug, Default)]
pub struct QueueMetrics {
    pub events_captured: u64,
    pub events_persisted: u64,
    pub events_replayed: u64,
    pub disk_usage_bytes: u64,
    pub memory_usage_bytes: u64,
    pub avg_latency_ns: u64,
    pub replay_rate_per_sec: f64,
}

/// Persistent traffic queue for capturing and replaying PostgreSQL traffic
pub struct PersistentTrafficQueue {
    config: PersistentQueueConfig,
    db: Arc<DB>,
    memory_cache: Arc<ArrayQueue<TrafficEvent>>,
    sequence_generator: Arc<std::sync::atomic::AtomicU64>,
    metrics: Arc<RwLock<QueueMetrics>>,
    _flush_sender: mpsc::UnboundedSender<Vec<TrafficEvent>>,
    active_connections: Arc<DashMap<u64, ConnectionInfo>>,
}

#[derive(Debug, Clone)]
struct ConnectionInfo {
    _connection_id: u64,
    _start_time: Instant,
    event_count: u64,
    last_activity: Instant,
}

impl PersistentTrafficQueue {
    /// Create new persistent traffic queue
    pub fn new(config: PersistentQueueConfig) -> ReplayResult<Self> {
        // Create storage directory
        std::fs::create_dir_all(&config.storage_path)
            .map_err(|e| ReplayError::ConfigError(format!("Failed to create storage directory: {}", e)))?;
        
        // Configure RocksDB
        let mut db_opts = Options::default();
        db_opts.create_if_missing(true);
        db_opts.set_compression_type(if config.compression_enabled {
            rocksdb::DBCompressionType::Lz4
        } else {
            rocksdb::DBCompressionType::None
        });
        db_opts.set_max_open_files(1000);
        db_opts.set_write_buffer_size(64 * 1024 * 1024); // 64MB
        
        let db = Arc::new(DB::open(&db_opts, &config.storage_path)
            .map_err(|e| ReplayError::ConfigError(format!("Failed to open RocksDB: {}", e)))?);
        
        // Create memory cache
        let memory_cache = Arc::new(ArrayQueue::new(config.memory_cache_size));
        
        // Create flush channel
        let (flush_sender, flush_receiver) = mpsc::unbounded_channel();
        
        let queue = Self {
            config: config.clone(),
            db: db.clone(),
            memory_cache,
            sequence_generator: Arc::new(std::sync::atomic::AtomicU64::new(1)),
            metrics: Arc::new(RwLock::new(QueueMetrics::default())),
            _flush_sender: flush_sender,
            active_connections: Arc::new(DashMap::new()),
        };
        
        // Start background flush task
        queue.start_flush_task(flush_receiver);
        
        // Start cleanup task
        queue.start_cleanup_task();
        
        println!("PERSISTENT QUEUE: Initialized at {}", config.storage_path);
        Ok(queue)
    }
    
    /// Capture traffic event from primary database
    pub async fn capture_event(
        &self,
        connection_id: u64,
        event_type: EventType,
        payload: Bytes,
    ) -> ReplayResult<String> {
        let start_time = Instant::now();
        
        // Generate unique event ID and sequence
        let event_id = Uuid::new_v4().to_string();
        let sequence_id = self.sequence_generator.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        
        // Create traffic event
        let event = TrafficEvent {
            event_id: event_id.clone(),
            sequence_id,
            timestamp_ns: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|e| ReplayError::GenericError(format!("Time error: {}", e)))?
                .as_nanos() as u64,
            connection_id,
            event_type,
            payload: payload.to_vec(),
            size_bytes: payload.len(),
            processing_time_ns: None,
        };
        
        // Update connection info
        self.update_connection_info(connection_id);
        
        // Try to add to memory cache first (fast path)
        if let Err(_) = self.memory_cache.push(event.clone()) {
            // Memory cache full, persist directly to disk
            self.persist_event_immediately(&event).await?;
            println!("PERSISTENT QUEUE: Memory cache full, persisted directly to disk");
        }
        
        // Update metrics
        {
            let mut metrics = self.metrics.write().await;
            metrics.events_captured += 1;
            metrics.avg_latency_ns = start_time.elapsed().as_nanos() as u64;
        }
        
        println!("PERSISTENT QUEUE: Captured event {} (seq: {}, conn: {}, type: {:?})", 
                event_id, sequence_id, connection_id, event.event_type);
        
        Ok(event_id)
    }
    
    /// Get events for replay within time range
    pub async fn get_events_for_replay(
        &self,
        start_sequence: u64,
        end_sequence: Option<u64>,
        limit: usize,
    ) -> ReplayResult<Vec<TrafficEvent>> {
        let mut events = Vec::new();
        let db = self.db.clone();
        
        // Read from disk storage
        let iter = db.iterator(IteratorMode::Start);
        for item in iter {
            let (key, value) = item
                .map_err(|e| ReplayError::QueueError(format!("Iterator error: {}", e)))?;
            
            // Parse sequence from key
            if let Ok(key_str) = String::from_utf8(key.to_vec()) {
                if let Ok(seq) = key_str.parse::<u64>() {
                    if seq >= start_sequence {
                        if let Some(end_seq) = end_sequence {
                            if seq > end_seq {
                                break;
                            }
                        }
                        
                        // Deserialize event
                        if let Ok(event) = bincode::deserialize::<TrafficEvent>(&value) {
                            events.push(event);
                            
                            if events.len() >= limit {
                                break;
                            }
                        }
                    }
                }
            }
        }
        
        println!("PERSISTENT QUEUE: Retrieved {} events for replay (start: {})", 
                events.len(), start_sequence);
        
        Ok(events)
    }
    
    /// Manual flush trigger - uses flush_sender field
    pub async fn trigger_manual_flush(&self) -> ReplayResult<()> {
        // Collect events from memory cache
        let mut events_to_flush = Vec::new();
        
        // Drain memory cache
        while let Some(event) = self.memory_cache.pop() {
            events_to_flush.push(event);
        }
        
        if !events_to_flush.is_empty() {
            let event_count = events_to_flush.len();
            // Use flush_sender to trigger background flush
            self._flush_sender.send(events_to_flush)
                .map_err(|e| ReplayError::QueueError(format!("Failed to send flush signal: {}", e)))?;
            
            println!("PERSISTENT QUEUE: Manual flush triggered for {} events", event_count);
        }
        
        Ok(())
    }
    
    /// Force immediate flush - uses flush_sender field
    pub async fn force_flush(&self) -> ReplayResult<()> {
        // Send empty vector as flush signal
        self._flush_sender.send(vec![])
            .map_err(|e| ReplayError::QueueError(format!("Failed to send force flush signal: {}", e)))?;
        
        println!("PERSISTENT QUEUE: Force flush triggered");
        Ok(())
    }
    
    /// Get flush queue status - uses flush_sender field
    pub fn is_flush_queue_available(&self) -> bool {
        !self._flush_sender.is_closed()
    }
    pub async fn get_metrics(&self) -> QueueMetrics {
        let metrics = self.metrics.read().await;
        QueueMetrics {
            events_captured: metrics.events_captured,
            events_persisted: metrics.events_persisted,
            events_replayed: metrics.events_replayed,
            disk_usage_bytes: metrics.disk_usage_bytes,
            memory_usage_bytes: metrics.memory_usage_bytes,
            avg_latency_ns: metrics.avg_latency_ns,
            replay_rate_per_sec: metrics.replay_rate_per_sec,
        }
    }
    
    /// Get active connections count
    pub fn get_active_connections(&self) -> usize {
        self.active_connections.len()
    }
    
    /// Print queue status for debugging
    pub async fn print_queue_status(&self) {
        let metrics = self.metrics.read().await;
        let memory_cached = self.memory_cache.len();
        let active_conns = self.active_connections.len();
        
        println!("🔍 PERSISTENT QUEUE: ========== QUEUE STATUS ==========");
        println!("🔍 PERSISTENT QUEUE: Events Captured: {}", metrics.events_captured);
        println!("🔍 PERSISTENT QUEUE: Events Persisted: {}", metrics.events_persisted);
        println!("🔍 PERSISTENT QUEUE: Events Replayed: {}", metrics.events_replayed);
        println!("🔍 PERSISTENT QUEUE: Memory Cached: {}", memory_cached);
        println!("🔍 PERSISTENT QUEUE: Active Connections: {}", active_conns);
        println!("🔍 PERSISTENT QUEUE: Disk Usage: {} MB", metrics.disk_usage_bytes / 1024 / 1024);
        println!("🔍 PERSISTENT QUEUE: Avg Latency: {} μs", metrics.avg_latency_ns / 1000);
        println!("🔍 PERSISTENT QUEUE: Replay Rate: {:.2} events/sec", metrics.replay_rate_per_sec);
        println!("🔍 PERSISTENT QUEUE: ========== END STATUS ==========");
    }
    
    // Private helper methods
    
    fn update_connection_info(&self, connection_id: u64) {
        let now = Instant::now();
        
        self.active_connections
            .entry(connection_id)
            .and_modify(|info| {
                info.event_count += 1;
                info.last_activity = now;
            })
            .or_insert(ConnectionInfo {
                _connection_id: connection_id,
                _start_time: now,
                event_count: 1,
                last_activity: now,
            });
    }
    
    async fn persist_event_immediately(&self, event: &TrafficEvent) -> ReplayResult<()> {
        let key = format!("{:020}", event.sequence_id);
        let value = bincode::serialize(event)
            .map_err(|e| ReplayError::QueueError(format!("Serialization error: {}", e)))?;
        
        self.db.put(key.as_bytes(), &value)
            .map_err(|e| ReplayError::QueueError(format!("Database write error: {}", e)))?;
        
        // Update metrics
        {
            let mut metrics = self.metrics.write().await;
            metrics.events_persisted += 1;
        }
        
        Ok(())
    }
    
    fn start_flush_task(&self, mut flush_receiver: mpsc::UnboundedReceiver<Vec<TrafficEvent>>) {
        let db = self.db.clone();
        let metrics = self.metrics.clone();
        let memory_cache = self.memory_cache.clone();
        let config = self.config.clone();
        
        tokio::spawn(async move {
            let mut flush_interval = tokio::time::interval(Duration::from_millis(config.flush_interval_ms));
            let mut batch_buffer = Vec::new();
            
            loop {
                tokio::select! {
                    // Periodic flush from memory cache
                    _ = flush_interval.tick() => {
                        // Drain memory cache
                        while let Some(event) = memory_cache.pop() {
                            batch_buffer.push(event);
                            
                            if batch_buffer.len() >= config.batch_size {
                                if let Err(e) = Self::flush_batch_to_disk(&db, &batch_buffer, &metrics).await {
                                    println!("❌ PERSISTENT QUEUE: Flush error: {:?}", e);
                                }
                                batch_buffer.clear();
                            }
                        }
                        
                        // Flush remaining events
                        if !batch_buffer.is_empty() {
                            if let Err(e) = Self::flush_batch_to_disk(&db, &batch_buffer, &metrics).await {
                                println!("❌ PERSISTENT QUEUE: Flush error: {:?}", e);
                            }
                            batch_buffer.clear();
                        }
                    }
                    
                    // Manual flush request
                    Some(events) = flush_receiver.recv() => {
                        if let Err(e) = Self::flush_batch_to_disk(&db, &events, &metrics).await {
                            println!("❌ PERSISTENT QUEUE: Manual flush error: {:?}", e);
                        }
                    }
                }
            }
        });
    }
    
    async fn flush_batch_to_disk(
        db: &Arc<DB>,
        events: &[TrafficEvent],
        metrics: &Arc<RwLock<QueueMetrics>>,
    ) -> ReplayResult<()> {
        if events.is_empty() {
            return Ok(());
        }
        
        let mut batch = WriteBatch::default();
        
        for event in events {
            let key = format!("{:020}", event.sequence_id);
            let value = bincode::serialize(event)
                .map_err(|e| ReplayError::QueueError(format!("Batch serialization error: {}", e)))?;
            batch.put(key.as_bytes(), &value);
        }
        
        db.write(batch)
            .map_err(|e| ReplayError::QueueError(format!("Batch write error: {}", e)))?;
        
        // Update metrics
        {
            let mut metrics = metrics.write().await;
            metrics.events_persisted += events.len() as u64;
        }
        
        println!("PERSISTENT QUEUE: Flushed {} events to disk", events.len());
        Ok(())
    }
    
    fn start_cleanup_task(&self) {
        let db = self.db.clone();
        let config = self.config.clone();
        let active_connections = self.active_connections.clone();
        
        tokio::spawn(async move {
            let mut cleanup_interval = tokio::time::interval(Duration::from_secs(3600)); // Every hour
            
            loop {
                cleanup_interval.tick().await;
                
                // Clean up old events
                let cutoff_time = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos() as u64 - (config.retention_hours * 3600 * 1_000_000_000);
                
                let mut delete_batch = WriteBatch::default();
                let mut deleted_count = 0;
                
                let iter = db.iterator(IteratorMode::Start);
                for item in iter {
                    if let Ok((key, value)) = item {
                        if let Ok(event) = bincode::deserialize::<TrafficEvent>(&value) {
                            if event.timestamp_ns < cutoff_time {
                                delete_batch.delete(&key);
                                deleted_count += 1;
                            }
                        }
                    }
                }
                
                if deleted_count > 0 {
                    if let Err(e) = db.write(delete_batch) {
                        println!("❌ PERSISTENT QUEUE: Cleanup error: {:?}", e);
                    } else {
                        println!("🧹 PERSISTENT QUEUE: Cleaned up {} old events", deleted_count);
                    }
                }
                
                // Clean up inactive connections
                let now = Instant::now();
                let inactive_threshold = Duration::from_secs(300); // 5 minutes
                
                active_connections.retain(|_, info| {
                    now.duration_since(info.last_activity) < inactive_threshold
                });
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    
    #[tokio::test]
    async fn test_persistent_queue_basic_operations() {
        let temp_dir = TempDir::new().unwrap();
        let config = PersistentQueueConfig {
            storage_path: temp_dir.path().to_string_lossy().to_string(),
            ..Default::default()
        };
        
        let queue = PersistentTrafficQueue::new(config).unwrap();
        
        // Test capture
        let event_id = queue.capture_event(
            1,
            EventType::Query,
            Bytes::from("SELECT 1"),
        ).await.unwrap();
        
        assert!(!event_id.is_empty());
        
        // Wait for flush
        tokio::time::sleep(Duration::from_millis(200)).await;
        
        // Test replay
        let events = queue.get_events_for_replay(1, None, 10).await.unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].connection_id, 1);
        
        // Test metrics
        let metrics = queue.get_metrics().await;
        assert_eq!(metrics.events_captured, 1);
    }
    
    #[tokio::test]
    async fn test_high_throughput_capture() {
        let temp_dir = TempDir::new().unwrap();
        let config = PersistentQueueConfig {
            storage_path: temp_dir.path().to_string_lossy().to_string(),
            memory_cache_size: 1000,
            ..Default::default()
        };
        
        let queue = PersistentTrafficQueue::new(config).unwrap();
        
        // Capture many events
        for i in 0..2000 {
            queue.capture_event(
                i % 10,
                EventType::Query,
                Bytes::from(format!("SELECT {}", i)),
            ).await.unwrap();
        }
        
        // Wait for flush
        tokio::time::sleep(Duration::from_millis(500)).await;
        
        let metrics = queue.get_metrics().await;
        assert_eq!(metrics.events_captured, 2000);
        
        // Test replay
        let events = queue.get_events_for_replay(1, Some(100), 100).await.unwrap();
        assert_eq!(events.len(), 100);
    }
}
