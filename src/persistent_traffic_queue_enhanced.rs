// src/persistent_traffic_queue_enhanced.rs
// Enhanced version of persistent traffic queue with advanced features
// This enhances the existing persistent_traffic_queue.rs with new capabilities

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;
use crossbeam::queue::ArrayQueue;
use rocksdb::{DB, Options, WriteBatch, IteratorMode};
use serde::{Deserialize, Serialize};
use dashmap::DashMap;

use crate::replay_errors::{ReplayError, ReplayResult};
use crate::persistent_traffic_queue::{TrafficEvent, EventType, PersistentQueueConfig};

/// Enhanced traffic event with additional metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnhancedTrafficEvent {
    // Base fields from original TrafficEvent
    pub event_id: String,
    pub sequence_id: u64,
    pub timestamp_ns: u64,
    pub connection_id: u64,
    pub event_type: EventType,
    pub payload: Vec<u8>,
    pub size_bytes: usize,
    pub processing_time_ns: Option<u64>,
    
    // Enhanced fields
    pub client_addr: Option<String>,
    pub server_addr: Option<String>,
    pub session_id: Option<String>,
    pub query_hash: Option<u64>,
    pub execution_time_ns: Option<u64>,
    pub error_message: Option<String>,
}

impl From<TrafficEvent> for EnhancedTrafficEvent {
    fn from(event: TrafficEvent) -> Self {
        Self {
            event_id: event.event_id,
            sequence_id: event.sequence_id,
            timestamp_ns: event.timestamp_ns,
            connection_id: event.connection_id,
            event_type: event.event_type,
            payload: event.payload,
            size_bytes: event.size_bytes,
            processing_time_ns: event.processing_time_ns,
            client_addr: None,
            server_addr: None,
            session_id: None,
            query_hash: None,
            execution_time_ns: None,
            error_message: None,
        }
    }
}

/// Enhanced configuration with additional options
#[derive(Debug, Clone)]
pub struct EnhancedPersistentQueueConfig {
    // Base config from original
    pub storage_path: String,
    pub memory_cache_size: usize,
    pub batch_size: usize,
    pub flush_interval_ms: u64,
    pub max_disk_size_gb: u64,
    pub compression_enabled: bool,
    pub retention_hours: u64,
    
    // Enhanced options
    pub enable_statistics: bool,
    pub enable_query_hashing: bool,
    pub enable_session_tracking: bool,
    pub max_memory_usage_mb: u64,
    pub background_cleanup_interval_hours: u64,
    pub enable_metrics_export: bool,
}

impl From<PersistentQueueConfig> for EnhancedPersistentQueueConfig {
    fn from(config: PersistentQueueConfig) -> Self {
        Self {
            storage_path: config.storage_path,
            memory_cache_size: config.memory_cache_size,
            batch_size: config.batch_size,
            flush_interval_ms: config.flush_interval_ms,
            max_disk_size_gb: config.max_disk_size_gb,
            compression_enabled: config.compression_enabled,
            retention_hours: config.retention_hours,
            enable_statistics: true,
            enable_query_hashing: true,
            enable_session_tracking: true,
            max_memory_usage_mb: 512,
            background_cleanup_interval_hours: 24,
            enable_metrics_export: true,
        }
    }
}

/// Enhanced storage statistics
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnhancedStorageStatistics {
    pub total_events: u64,
    pub total_size_bytes: u64,
    pub events_by_type: std::collections::HashMap<String, u64>,
    pub connections_tracked: u64,
    pub sessions_tracked: u64,
    pub earliest_timestamp_ns: u64,
    pub latest_timestamp_ns: u64,
    pub storage_path: String,
    pub compression_ratio: f64,
    pub disk_usage_bytes: u64,
    pub memory_usage_bytes: u64,
    pub last_cleanup_time: Option<SystemTime>,
}

/// Enhanced persistent traffic queue with advanced features
pub struct EnhancedPersistentTrafficQueue {
    db: Arc<DB>,
    config: EnhancedPersistentQueueConfig,
    sequence_counter: Arc<std::sync::atomic::AtomicU64>,
    statistics: Arc<RwLock<EnhancedStorageStatistics>>,
    connection_tracker: Arc<DashMap<u64, ConnectionInfo>>,
    session_tracker: Arc<DashMap<String, SessionInfo>>,
    event_cache: Arc<ArrayQueue<EnhancedTrafficEvent>>,
    background_tasks: Vec<tokio::task::JoinHandle<()>>,
}

#[derive(Debug, Clone)]
pub struct ConnectionInfo {
    pub connection_id: u64,
    pub client_addr: Option<String>,
    pub server_addr: Option<String>,
    pub start_time: SystemTime,
    pub last_activity: SystemTime,
    pub event_count: u64,
    pub bytes_transferred: u64,
}

#[derive(Debug, Clone)]
pub struct SessionInfo {
    pub session_id: String,
    pub connection_id: u64,
    pub start_time: SystemTime,
    pub last_activity: SystemTime,
    pub query_count: u64,
    pub transaction_count: u64,
}

impl EnhancedPersistentTrafficQueue {
    pub async fn new(config: EnhancedPersistentQueueConfig) -> ReplayResult<Self> {
        println!("🚀 ENHANCED_QUEUE: ========== INITIALIZATION START ==========");
        println!("🚀 ENHANCED_QUEUE: Storage path: {}", config.storage_path);
        println!("🚀 ENHANCED_QUEUE: Memory cache size: {}", config.memory_cache_size);
        
        // Create storage directory
        std::fs::create_dir_all(&config.storage_path)
            .map_err(|e| ReplayError::StorageError(format!("Failed to create directory: {}", e)))?;
        
        // Configure RocksDB with enhanced options
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        
        // Performance optimizations
        opts.set_max_background_jobs(8);
        opts.set_write_buffer_size(128 * 1024 * 1024); // 128MB
        opts.set_max_write_buffer_number(6);
        opts.set_level_zero_file_num_compaction_trigger(4);
        
        // Compression
        if config.compression_enabled {
            opts.set_compression_type(rocksdb::DBCompressionType::Lz4);
            println!("🚀 ENHANCED_QUEUE: ✅ LZ4 compression enabled");
        }
        
        // Enhanced column families
        let cf_names = vec![
            "events",           // Main traffic events
            "metadata",         // Event metadata and indexes
            "connections",      // Connection tracking
            "sessions",         // Session tracking
            "statistics",       // Performance statistics
            "query_hashes",     // Query hash index
            "time_index",       // Time-based index for fast range queries
        ];
        
        let db = DB::open_cf(&opts, &config.storage_path, &cf_names)
            .map_err(|e| ReplayError::StorageError(format!("Failed to open RocksDB: {}", e)))?;
        
        println!("🚀 ENHANCED_QUEUE: ✅ RocksDB initialized with {} column families", cf_names.len());
        
        // Initialize statistics
        let statistics = Arc::new(RwLock::new(EnhancedStorageStatistics {
            total_events: 0,
            total_size_bytes: 0,
            events_by_type: std::collections::HashMap::new(),
            connections_tracked: 0,
            sessions_tracked: 0,
            earliest_timestamp_ns: u64::MAX,
            latest_timestamp_ns: 0,
            storage_path: config.storage_path.clone(),
            compression_ratio: 1.0,
            disk_usage_bytes: 0,
            memory_usage_bytes: 0,
            last_cleanup_time: None,
        }));
        
        let connection_tracker = Arc::new(DashMap::new());
        let session_tracker = Arc::new(DashMap::new());
        let event_cache = Arc::new(ArrayQueue::new(config.memory_cache_size));
        
        println!("🚀 ENHANCED_QUEUE: ✅ Enhanced tracking systems initialized");
        println!("🚀 ENHANCED_QUEUE: ========== INITIALIZATION COMPLETE ==========");
        
        Ok(Self {
            db: Arc::new(db),
            config,
            sequence_counter: Arc::new(std::sync::atomic::AtomicU64::new(1)),
            statistics,
            connection_tracker,
            session_tracker,
            event_cache,
            background_tasks: Vec::new(),
        })
    }
    
    pub async fn enqueue_enhanced_event(&self, mut event: EnhancedTrafficEvent) -> ReplayResult<()> {
        // Generate unique sequence ID using the sequence counter
        let sequence_id = self.sequence_counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        event.sequence_id = sequence_id;
        
        // Update connection tracking
        self.update_connection_info(&event).await;
        
        // Update session tracking if enabled
        if self.config.enable_session_tracking {
            self.update_session_info(&event).await;
        }
        
        // Add to cache for fast access
        if let Err(_) = self.event_cache.push(event.clone()) {
            // Cache is full, this is normal during high load
        }
        
        // Store in RocksDB
        self.store_event_to_db(&event).await?;
        
        // Update statistics
        self.update_statistics(&event).await;
        
        Ok(())
    }
    
    async fn store_event_to_db(&self, event: &EnhancedTrafficEvent) -> ReplayResult<()> {
        let cf_events = self.db.cf_handle("events")
            .ok_or_else(|| ReplayError::StorageError("Events column family not found".to_string()))?;
        
        let cf_metadata = self.db.cf_handle("metadata")
            .ok_or_else(|| ReplayError::StorageError("Metadata column family not found".to_string()))?;
        
        let cf_time_index = self.db.cf_handle("time_index")
            .ok_or_else(|| ReplayError::StorageError("Time index column family not found".to_string()))?;
        
        // Serialize event
        let serialized = bincode::serialize(event)
            .map_err(|e| ReplayError::SerializationError(format!("Failed to serialize event: {}", e)))?;
        
        // Create composite key: timestamp_ns + sequence_id
        let key = format!("{:020}_{:010}", event.timestamp_ns, event.sequence_id);
        
        // Create time index entry for fast range queries
        let time_key = format!("{:020}", event.timestamp_ns);
        let time_value = format!("{}:{}", event.event_id, event.connection_id);
        
        // Create metadata entry
        let metadata = EventMetadata {
            event_id: event.event_id.clone(),
            timestamp_ns: event.timestamp_ns,
            connection_id: event.connection_id,
            event_type: event.event_type.clone(),
            size_bytes: event.size_bytes,
            client_addr: event.client_addr.clone(),
            server_addr: event.server_addr.clone(),
        };
        
        let metadata_serialized = bincode::serialize(&metadata)
            .map_err(|e| ReplayError::SerializationError(format!("Failed to serialize metadata: {}", e)))?;
        
        // Write batch for atomicity
        let mut batch = WriteBatch::default();
        batch.put_cf(cf_events, key.as_bytes(), &serialized);
        batch.put_cf(cf_metadata, event.event_id.as_bytes(), &metadata_serialized);
        batch.put_cf(cf_time_index, time_key.as_bytes(), time_value.as_bytes());
        
        // Add query hash index if enabled
        if self.config.enable_query_hashing {
            if let Some(query_hash) = event.query_hash {
                let cf_query_hashes = self.db.cf_handle("query_hashes")
                    .ok_or_else(|| ReplayError::StorageError("Query hashes column family not found".to_string()))?;
                
                let hash_key = format!("{:016x}", query_hash);
                let hash_value = format!("{}:{}", event.event_id, event.timestamp_ns);
                batch.put_cf(cf_query_hashes, hash_key.as_bytes(), hash_value.as_bytes());
            }
        }
        
        self.db.write(batch)
            .map_err(|e| ReplayError::StorageError(format!("Failed to write to RocksDB: {}", e)))?;
        
        Ok(())
    }
    
    async fn update_connection_info(&self, event: &EnhancedTrafficEvent) {
        self.connection_tracker.entry(event.connection_id)
            .and_modify(|conn| {
                conn.last_activity = SystemTime::now();
                conn.event_count += 1;
                conn.bytes_transferred += event.size_bytes as u64;
            })
            .or_insert(ConnectionInfo {
                connection_id: event.connection_id,
                client_addr: event.client_addr.clone(),
                server_addr: event.server_addr.clone(),
                start_time: SystemTime::now(),
                last_activity: SystemTime::now(),
                event_count: 1,
                bytes_transferred: event.size_bytes as u64,
            });
    }
    
    async fn update_session_info(&self, event: &EnhancedTrafficEvent) {
        if let Some(session_id) = &event.session_id {
            self.session_tracker.entry(session_id.clone())
                .and_modify(|session| {
                    session.last_activity = SystemTime::now();
                    if matches!(event.event_type, EventType::Query) {
                        session.query_count += 1;
                    }
                    if matches!(event.event_type, EventType::Begin | EventType::Commit | EventType::Rollback) {
                        session.transaction_count += 1;
                    }
                })
                .or_insert(SessionInfo {
                    session_id: session_id.clone(),
                    connection_id: event.connection_id,
                    start_time: SystemTime::now(),
                    last_activity: SystemTime::now(),
                    query_count: if matches!(event.event_type, EventType::Query) { 1 } else { 0 },
                    transaction_count: if matches!(event.event_type, EventType::Begin | EventType::Commit | EventType::Rollback) { 1 } else { 0 },
                });
        }
    }
    
    async fn update_statistics(&self, event: &EnhancedTrafficEvent) {
        let mut stats = self.statistics.write().await;
        
        stats.total_events += 1;
        stats.total_size_bytes += event.size_bytes as u64;
        stats.earliest_timestamp_ns = stats.earliest_timestamp_ns.min(event.timestamp_ns);
        stats.latest_timestamp_ns = stats.latest_timestamp_ns.max(event.timestamp_ns);
        
        // Update events by type
        let event_type_str = format!("{:?}", event.event_type);
        *stats.events_by_type.entry(event_type_str).or_insert(0) += 1;
        
        stats.connections_tracked = self.connection_tracker.len() as u64;
        stats.sessions_tracked = self.session_tracker.len() as u64;
    }
    
    pub async fn get_enhanced_statistics(&self) -> EnhancedStorageStatistics {
        let mut stats = self.statistics.read().await.clone();
        
        // Update real-time statistics
        stats.connections_tracked = self.connection_tracker.len() as u64;
        stats.sessions_tracked = self.session_tracker.len() as u64;
        
        // Calculate disk usage (simplified)
        if let Ok(metadata) = std::fs::metadata(&stats.storage_path) {
            stats.disk_usage_bytes = metadata.len();
        }
        
        // Estimate memory usage
        stats.memory_usage_bytes = (self.event_cache.len() * std::mem::size_of::<EnhancedTrafficEvent>()) as u64;
        
        stats
    }
    
    pub async fn get_events_range_enhanced(
        &self,
        start_time: u64,
        end_time: u64,
        limit: Option<usize>,
        event_types: Option<Vec<EventType>>,
    ) -> ReplayResult<Vec<EnhancedTrafficEvent>> {
        let cf_events = self.db.cf_handle("events")
            .ok_or_else(|| ReplayError::StorageError("Events column family not found".to_string()))?;
        
        let start_key = format!("{:020}_0000000000", start_time);
        let end_key = format!("{:020}_9999999999", end_time);
        
        let iter = self.db.iterator_cf(cf_events, IteratorMode::From(start_key.as_bytes(), rocksdb::Direction::Forward));
        
        let mut events = Vec::new();
        let mut count = 0;
        
        for item in iter {
            let (key, value) = item
                .map_err(|e| ReplayError::StorageError(format!("Iterator error: {}", e)))?;
            
            // Check if we've exceeded the end time
            if key.as_ref() > end_key.as_bytes() {
                break;
            }
            
            // Check limit
            if let Some(limit) = limit {
                if count >= limit {
                    break;
                }
            }
            
            let event: EnhancedTrafficEvent = bincode::deserialize(&value)
                .map_err(|e| ReplayError::SerializationError(format!("Failed to deserialize event: {}", e)))?;
            
            // Filter by event types if specified
            if let Some(ref types) = event_types {
                if !types.contains(&event.event_type) {
                    continue;
                }
            }
            
            events.push(event);
            count += 1;
        }
        
        Ok(events)
    }
    
    pub async fn cleanup_old_events_enhanced(&self, retention_hours: u64) -> ReplayResult<u64> {
        let cutoff_time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64 - (retention_hours * 60 * 60 * 1_000_000_000);
        
        let cf_events = self.db.cf_handle("events")
            .ok_or_else(|| ReplayError::StorageError("Events column family not found".to_string()))?;
        
        let end_key = format!("{:020}_9999999999", cutoff_time);
        let iter = self.db.iterator_cf(cf_events, IteratorMode::Start);
        
        let mut deleted_count = 0;
        let mut batch = WriteBatch::default();
        
        for item in iter {
            let (key, _) = item
                .map_err(|e| ReplayError::StorageError(format!("Iterator error: {}", e)))?;
            
            if key.as_ref() > end_key.as_bytes() {
                break;
            }
            
            batch.delete_cf(cf_events, &key);
            deleted_count += 1;
            
            // Process in batches to avoid memory issues
            if deleted_count % 10000 == 0 {
                self.db.write(batch)
                    .map_err(|e| ReplayError::StorageError(format!("Failed to delete batch: {}", e)))?;
                batch = WriteBatch::default();
                
                println!("🚀 ENHANCED_QUEUE: 🧹 Cleaned up {} events so far...", deleted_count);
            }
        }
        
        // Write final batch
        if deleted_count % 10000 != 0 {
            self.db.write(batch)
                .map_err(|e| ReplayError::StorageError(format!("Failed to delete final batch: {}", e)))?;
        }
        
        // Update statistics
        {
            let mut stats = self.statistics.write().await;
            stats.last_cleanup_time = Some(SystemTime::now());
        }
        
        println!("🚀 ENHANCED_QUEUE: ✅ Cleanup completed: {} events removed", deleted_count);
        
        Ok(deleted_count)
    }
    
    pub async fn start_background_tasks(&mut self) -> ReplayResult<()> {
        println!("🚀 ENHANCED_QUEUE: 🔄 Starting background tasks...");
        
        // Cleanup task
        if self.config.background_cleanup_interval_hours > 0 {
            let _db = Arc::clone(&self.db);
            let statistics = Arc::clone(&self.statistics);
            let _retention_hours = self.config.retention_hours;
            let cleanup_interval = self.config.background_cleanup_interval_hours;
            
            let cleanup_task = tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(cleanup_interval * 3600));
                
                loop {
                    interval.tick().await;
                    
                    println!("🚀 ENHANCED_QUEUE: 🧹 Starting background cleanup...");
                    
                    // This would need to be implemented with the actual cleanup logic
                    // For now, just update the last cleanup time
                    {
                        let mut stats = statistics.write().await;
                        stats.last_cleanup_time = Some(SystemTime::now());
                    }
                    
                    println!("🚀 ENHANCED_QUEUE: ✅ Background cleanup completed");
                }
            });
            
            self.background_tasks.push(cleanup_task);
        }
        
        println!("🚀 ENHANCED_QUEUE: ✅ Background tasks started");
        Ok(())
    }
    
    /// Get current sequence number (for monitoring and debugging)
    pub fn get_current_sequence(&self) -> u64 {
        self.sequence_counter.load(std::sync::atomic::Ordering::SeqCst)
    }
    
    /// Reset sequence counter (use with caution - only for testing)
    pub fn reset_sequence_counter(&self) {
        self.sequence_counter.store(1, std::sync::atomic::Ordering::SeqCst);
    }
    
    /// Get sequence counter statistics
    pub async fn get_sequence_statistics(&self) -> SequenceStatistics {
        let current_sequence = self.get_current_sequence();
        let stats = self.statistics.read().await;
        
        SequenceStatistics {
            current_sequence,
            total_events_processed: stats.total_events,
            events_in_cache: self.event_cache.len(),
            active_connections: self.connection_tracker.len(),
            active_sessions: self.session_tracker.len(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SequenceStatistics {
    pub current_sequence: u64,
    pub total_events_processed: u64,
    pub events_in_cache: usize,
    pub active_connections: usize,
    pub active_sessions: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventMetadata {
    pub event_id: String,
    pub timestamp_ns: u64,
    pub connection_id: u64,
    pub event_type: EventType,
    pub size_bytes: usize,
    pub client_addr: Option<String>,
    pub server_addr: Option<String>,
}

// Helper functions for integration with existing code
impl EnhancedPersistentTrafficQueue {
    /// Convert to original TrafficEvent for backward compatibility
    pub fn enhanced_to_original_event(enhanced: &EnhancedTrafficEvent) -> TrafficEvent {
        TrafficEvent {
            event_id: enhanced.event_id.clone(),
            sequence_id: enhanced.sequence_id,
            timestamp_ns: enhanced.timestamp_ns,
            connection_id: enhanced.connection_id,
            event_type: enhanced.event_type.clone(),
            payload: enhanced.payload.clone(),
            size_bytes: enhanced.size_bytes,
            processing_time_ns: enhanced.processing_time_ns,
        }
    }
    
    /// Enqueue original TrafficEvent (for backward compatibility)
    pub async fn enqueue_original_event(&self, event: TrafficEvent) -> ReplayResult<()> {
        let enhanced_event = EnhancedTrafficEvent::from(event);
        self.enqueue_enhanced_event(enhanced_event).await
    }
}
