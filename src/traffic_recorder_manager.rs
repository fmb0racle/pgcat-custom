// src/traffic_recorder_manager.rs
// Traffic Recorder Manager - New module for managing traffic recording
// This integrates with your existing enhanced mirroring system

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, RwLock};
use bytes::BytesMut;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use dashmap::DashMap;

use crate::config::Config;
use crate::errors::Error;
use crate::persistent_traffic_queue::EventType;
use crate::persistent_traffic_queue_enhanced::{
    EnhancedTrafficEvent, EnhancedPersistentTrafficQueue, EnhancedPersistentQueueConfig
};

/// Configuration for traffic recording manager
#[derive(Debug, Clone)]
pub struct TrafficRecorderConfig {
    pub enabled: bool,
    pub storage_path: String,
    pub max_file_size: u64,
    pub retention_days: u32,
    pub compression_enabled: bool,
    pub buffer_size: usize,
    pub flush_interval_ms: u64,
    pub max_memory_usage: u64,
    pub enable_statistics: bool,
    pub enable_session_tracking: bool,
    pub enable_query_hashing: bool,
}

impl Default for TrafficRecorderConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            storage_path: "/var/lib/pgcat/traffic".to_string(),
            max_file_size: 10 * 1024 * 1024 * 1024, // 10GB
            retention_days: 7,
            compression_enabled: true,
            buffer_size: 100000,
            flush_interval_ms: 1000,
            max_memory_usage: 512 * 1024 * 1024, // 512MB
            enable_statistics: true,
            enable_session_tracking: true,
            enable_query_hashing: true,
        }
    }
}

/// Statistics for traffic recording
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TrafficRecorderStatistics {
    pub events_recorded: u64,
    pub events_dropped: u64,
    pub bytes_recorded: u64,
    pub connections_tracked: u64,
    pub sessions_tracked: u64,
    pub storage_errors: u64,
    pub last_flush_time: Option<SystemTime>,
    pub recording_start_time: Option<SystemTime>,
    pub events_by_type: std::collections::HashMap<String, u64>,
    pub average_event_size: f64,
    pub recording_rate_per_second: f64,
}

/// Connection information for tracking
#[derive(Debug, Clone)]
pub struct ConnectionInfo {
    pub connection_id: u64,
    pub client_addr: Option<String>,
    pub server_addr: Option<String>,
    pub start_time: SystemTime,
    pub last_activity: SystemTime,
    pub event_count: u64,
    pub bytes_transferred: u64,
    pub session_id: Option<String>,
}

/// Main traffic recorder manager
pub struct TrafficRecorderManager {
    config: TrafficRecorderConfig,
    storage: Option<Arc<EnhancedPersistentTrafficQueue>>,
    statistics: Arc<RwLock<TrafficRecorderStatistics>>,
    connection_tracker: Arc<DashMap<u64, ConnectionInfo>>,
    event_buffer: Arc<crossbeam::queue::ArrayQueue<EnhancedTrafficEvent>>,
    sequence_counter: Arc<std::sync::atomic::AtomicU64>,
    background_processor: Option<tokio::task::JoinHandle<()>>,
    shutdown_tx: Option<mpsc::Sender<()>>,
}

impl TrafficRecorderManager {
    pub async fn new(config: TrafficRecorderConfig) -> Result<Self, Error> {
        println!("🚀 TRAFFIC_RECORDER_MANAGER: ========== INITIALIZATION START ==========");
        println!("🚀 TRAFFIC_RECORDER_MANAGER: Enabled: {}", config.enabled);
        println!("🚀 TRAFFIC_RECORDER_MANAGER: Storage path: {}", config.storage_path);
        
        if !config.enabled {
            println!("🚀 TRAFFIC_RECORDER_MANAGER: ⚠️ Traffic recording is disabled");
            return Ok(Self {
                config,
                storage: None,
                statistics: Arc::new(RwLock::new(TrafficRecorderStatistics::default())),
                connection_tracker: Arc::new(DashMap::new()),
                event_buffer: Arc::new(crossbeam::queue::ArrayQueue::new(1000)), // Small buffer when disabled
                sequence_counter: Arc::new(std::sync::atomic::AtomicU64::new(1)),
                background_processor: None,
                shutdown_tx: None,
            });
        }
        
        // Create storage directory
        std::fs::create_dir_all(&config.storage_path)
            .map_err(|e| Error::StartupError(format!("Failed to create storage directory: {}", e)))?;
        
        // Initialize enhanced persistent queue
        let enhanced_config = EnhancedPersistentQueueConfig {
            storage_path: config.storage_path.clone(),
            memory_cache_size: config.buffer_size,
            batch_size: 1000,
            flush_interval_ms: config.flush_interval_ms,
            max_disk_size_gb: config.max_file_size / (1024 * 1024 * 1024),
            compression_enabled: config.compression_enabled,
            retention_hours: (config.retention_days as u64) * 24,
            enable_statistics: config.enable_statistics,
            enable_query_hashing: config.enable_query_hashing,
            enable_session_tracking: config.enable_session_tracking,
            max_memory_usage_mb: config.max_memory_usage / (1024 * 1024),
            background_cleanup_interval_hours: 24,
            enable_metrics_export: true,
        };
        
        let mut storage = EnhancedPersistentTrafficQueue::new(enhanced_config).await
            .map_err(|e| Error::StartupError(format!("Failed to initialize storage: {}", e)))?;
        
        // Start background tasks for storage
        storage.start_background_tasks().await
            .map_err(|e| Error::StartupError(format!("Failed to start background tasks: {}", e)))?;
        
        let storage = Arc::new(storage);
        
        // Initialize statistics
        let mut initial_stats = TrafficRecorderStatistics::default();
        initial_stats.recording_start_time = Some(SystemTime::now());
        
        let statistics = Arc::new(RwLock::new(initial_stats));
        let connection_tracker = Arc::new(DashMap::new());
        let event_buffer = Arc::new(crossbeam::queue::ArrayQueue::new(config.buffer_size));
        let sequence_counter = Arc::new(std::sync::atomic::AtomicU64::new(1));
        
        println!("🚀 TRAFFIC_RECORDER_MANAGER: ✅ Event buffer created with capacity: {}", config.buffer_size);
        println!("🚀 TRAFFIC_RECORDER_MANAGER: ✅ Connection tracker initialized");
        println!("🚀 TRAFFIC_RECORDER_MANAGER: ========== INITIALIZATION COMPLETE ==========");
        
        Ok(Self {
            config,
            storage: Some(storage),
            statistics,
            connection_tracker,
            event_buffer,
            sequence_counter,
            background_processor: None,
            shutdown_tx: None,
        })
    }
    
    pub async fn start_background_processor(&mut self) -> Result<(), Error> {
        if !self.config.enabled || self.storage.is_none() {
            return Ok(());
        }
        
        let (shutdown_tx, mut shutdown_rx) = mpsc::channel(1);
        self.shutdown_tx = Some(shutdown_tx);
        
        let storage = Arc::clone(self.storage.as_ref().unwrap());
        let event_buffer = Arc::clone(&self.event_buffer);
        let statistics = Arc::clone(&self.statistics);
        let flush_interval = self.config.flush_interval_ms;
        
        let processor = tokio::spawn(async move {
            println!("🚀 TRAFFIC_RECORDER_MANAGER: 🔄 Background processor started");
            
            let mut flush_timer = tokio::time::interval(
                std::time::Duration::from_millis(flush_interval)
            );
            
            let mut last_stats_update = SystemTime::now();
            
            loop {
                tokio::select! {
                    _ = flush_timer.tick() => {
                        // Process buffered events
                        let mut processed = 0;
                        let mut total_bytes = 0;
                        
                        while let Some(event) = event_buffer.pop() {
                            total_bytes += event.size_bytes;
                            
                            if let Err(e) = storage.enqueue_enhanced_event(event).await {
                                println!("🚀 TRAFFIC_RECORDER_MANAGER: ❌ Storage error: {:?}", e);
                                let mut stats = statistics.write().await;
                                stats.storage_errors += 1;
                            } else {
                                processed += 1;
                            }
                        }
                        
                        if processed > 0 {
                            let mut stats = statistics.write().await;
                            stats.events_recorded += processed;
                            stats.bytes_recorded += total_bytes as u64;
                            stats.last_flush_time = Some(SystemTime::now());
                            
                            // Update recording rate
                            if let Some(start_time) = stats.recording_start_time {
                                let duration = start_time.elapsed().unwrap_or(std::time::Duration::from_secs(1));
                                stats.recording_rate_per_second = stats.events_recorded as f64 / duration.as_secs_f64();
                            }
                            
                            // Update average event size
                            if stats.events_recorded > 0 {
                                stats.average_event_size = stats.bytes_recorded as f64 / stats.events_recorded as f64;
                            }
                            
                            println!("🚀 TRAFFIC_RECORDER_MANAGER: ✅ Processed {} events ({} bytes)", processed, total_bytes);
                        }
                        
                        // Update statistics periodically
                        if last_stats_update.elapsed().unwrap_or(std::time::Duration::ZERO).as_secs() >= 60 {
                            Self::update_periodic_statistics(&statistics, &storage).await;
                            last_stats_update = SystemTime::now();
                        }
                    }
                    _ = shutdown_rx.recv() => {
                        println!("🚀 TRAFFIC_RECORDER_MANAGER: 🛑 Background processor shutting down");
                        
                        // Process remaining events
                        let mut remaining = 0;
                        while let Some(event) = event_buffer.pop() {
                            if let Err(e) = storage.enqueue_enhanced_event(event).await {
                                println!("🚀 TRAFFIC_RECORDER_MANAGER: ❌ Final storage error: {:?}", e);
                            } else {
                                remaining += 1;
                            }
                        }
                        
                        if remaining > 0 {
                            println!("🚀 TRAFFIC_RECORDER_MANAGER: ✅ Processed {} remaining events", remaining);
                        }
                        
                        break;
                    }
                }
            }
            
            println!("🚀 TRAFFIC_RECORDER_MANAGER: ✅ Background processor stopped");
        });
        
        self.background_processor = Some(processor);
        
        Ok(())
    }
    
    async fn update_periodic_statistics(
        statistics: &Arc<RwLock<TrafficRecorderStatistics>>,
        storage: &Arc<EnhancedPersistentTrafficQueue>,
    ) {
        let storage_stats = storage.get_enhanced_statistics().await;
        let mut stats = statistics.write().await;
        stats.connections_tracked = storage_stats.connections_tracked;
        stats.sessions_tracked = storage_stats.sessions_tracked;
        
        // Update events by type from storage
        for (event_type, count) in storage_stats.events_by_type {
            stats.events_by_type.insert(event_type, count);
        }
    }
    
    pub async fn record_event(
        &self,
        connection_id: u64,
        event_type: EventType,
        payload: &[u8],
        client_addr: Option<String>,
        server_addr: Option<String>,
    ) -> Result<(), Error> {
        if !self.config.enabled {
            return Ok(());
        }
        
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64;
        
        // Generate session ID if session tracking is enabled
        let session_id = if self.config.enable_session_tracking {
            Some(format!("session_{}_{}", connection_id, now / 1_000_000_000)) // Session per second
        } else {
            None
        };
        
        // Generate query hash if enabled
        let query_hash = if self.config.enable_query_hashing && matches!(event_type, EventType::Query) {
            Some(Self::calculate_query_hash(payload))
        } else {
            None
        };
        
        let event = EnhancedTrafficEvent {
            event_id: Uuid::new_v4().to_string(),
            sequence_id: self.sequence_counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst),
            timestamp_ns: now,
            connection_id,
            event_type: event_type.clone(),
            payload: payload.to_vec(),
            size_bytes: payload.len(),
            processing_time_ns: None,
            client_addr: client_addr.clone(),
            server_addr: server_addr.clone(),
            session_id,
            query_hash,
            execution_time_ns: None,
            error_message: None,
        };
        
        // Update connection tracking
        self.update_connection_info(connection_id, client_addr, server_addr, payload.len()).await;
        
        // Buffer event for background processing
        if let Err(_) = self.event_buffer.push(event) {
            // Buffer is full, update dropped count
            let mut stats = self.statistics.write().await;
            stats.events_dropped += 1;
            println!("🚀 TRAFFIC_RECORDER_MANAGER: ⚠️ Event buffer full, dropping event");
        }
        
        Ok(())
    }
    
    async fn update_connection_info(
        &self,
        connection_id: u64,
        client_addr: Option<String>,
        server_addr: Option<String>,
        bytes_transferred: usize,
    ) {
        self.connection_tracker.entry(connection_id)
            .and_modify(|conn| {
                conn.last_activity = SystemTime::now();
                conn.event_count += 1;
                conn.bytes_transferred += bytes_transferred as u64;
            })
            .or_insert(ConnectionInfo {
                connection_id,
                client_addr,
                server_addr,
                start_time: SystemTime::now(),
                last_activity: SystemTime::now(),
                event_count: 1,
                bytes_transferred: bytes_transferred as u64,
                session_id: None,
            });
    }
    
    fn calculate_query_hash(payload: &[u8]) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        
        // Simple hash of the payload
        let mut hasher = DefaultHasher::new();
        payload.hash(&mut hasher);
        hasher.finish()
    }
    
    pub async fn get_statistics(&self) -> TrafficRecorderStatistics {
        let mut stats = self.statistics.read().await.clone();
        stats.connections_tracked = self.connection_tracker.len() as u64;
        stats
    }
    
    pub async fn get_storage_statistics(&self) -> Option<crate::persistent_traffic_queue_enhanced::EnhancedStorageStatistics> {
        if let Some(storage) = &self.storage {
            Some(storage.get_enhanced_statistics().await)
        } else {
            None
        }
    }
    
    pub async fn cleanup_old_data(&self) -> Result<u64, Error> {
        if let Some(storage) = &self.storage {
            storage.cleanup_old_events_enhanced(self.config.retention_days as u64 * 24).await
                .map_err(|e| Error::StartupError(format!("Cleanup failed: {:?}", e)))
        } else {
            Ok(0)
        }
    }
    
    pub async fn shutdown(&mut self) -> Result<(), Error> {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _ = shutdown_tx.send(()).await;
        }
        
        if let Some(processor) = self.background_processor.take() {
            let _ = processor.await;
        }
        
        println!("🚀 TRAFFIC_RECORDER_MANAGER: 🛑 Shutdown completed");
        Ok(())
    }
    
    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }
    
    pub async fn get_connection_info(&self, connection_id: u64) -> Option<ConnectionInfo> {
        self.connection_tracker.get(&connection_id).map(|entry| entry.clone())
    }
    
    pub async fn get_all_connections(&self) -> Vec<ConnectionInfo> {
        self.connection_tracker.iter().map(|entry| entry.value().clone()).collect()
    }
}

/// Helper function to parse traffic recording configuration from main Config
pub fn parse_traffic_recording_config(_config: &Config) -> TrafficRecorderConfig {
    let mut traffic_config = TrafficRecorderConfig::default();
    
    // This is a simplified implementation - you'll need to adapt this to your actual Config structure
    // The exact implementation depends on how your Config struct is organized
    
    // For now, return default config with some basic settings
    traffic_config.enabled = true; // You can set this based on config file
    traffic_config.storage_path = "/var/lib/pgcat/traffic".to_string();
    traffic_config.retention_days = 7;
    traffic_config.buffer_size = 100000;
    traffic_config.compression_enabled = true;
    
    traffic_config
}

/// Integration helper for enhanced mirroring system
pub struct TrafficRecordingIntegration;

impl TrafficRecordingIntegration {
    /// Create traffic recorder manager from config
    pub async fn create_from_config(config: &Config) -> Result<TrafficRecorderManager, Error> {
        let traffic_config = parse_traffic_recording_config(config);
        TrafficRecorderManager::new(traffic_config).await
    }
    
    /// Record a message from the enhanced mirroring system
    pub async fn record_mirroring_message(
        recorder: &TrafficRecorderManager,
        connection_id: u64,
        message: &BytesMut,
        client_addr: Option<String>,
        server_addr: Option<String>,
    ) -> Result<(), Error> {
        // Determine event type from message
        let event_type = Self::determine_event_type_from_message(message);
        
        recorder.record_event(
            connection_id,
            event_type,
            message,
            client_addr,
            server_addr,
        ).await
    }
    
    fn determine_event_type_from_message(message: &[u8]) -> EventType {
        if message.is_empty() {
            return EventType::Query;
        }
        
        match message[0] {
            b'Q' => EventType::Query,
            b'P' => EventType::Parse,
            b'B' => EventType::Bind,
            b'E' => EventType::Execute,
            b'S' => EventType::Sync,
            b'X' => EventType::Terminate,
            _ => EventType::Query, // Default fallback
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    
    #[tokio::test]
    async fn test_traffic_recorder_manager() {
        let temp_dir = TempDir::new().unwrap();
        let config = TrafficRecorderConfig {
            enabled: true,
            storage_path: temp_dir.path().to_string_lossy().to_string(),
            buffer_size: 1000,
            flush_interval_ms: 100,
            ..Default::default()
        };
        
        let mut recorder = TrafficRecorderManager::new(config).await.unwrap();
        recorder.start_background_processor().await.unwrap();
        
        // Record some events
        recorder.record_event(
            123,
            EventType::Query,
            b"SELECT 1",
            Some("127.0.0.1:5432".to_string()),
            Some("127.0.0.1:6432".to_string()),
        ).await.unwrap();
        
        // Wait for background processing
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        
        let stats = recorder.get_statistics().await;
        assert_eq!(stats.events_recorded, 1);
        assert_eq!(stats.connections_tracked, 1);
        
        recorder.shutdown().await.unwrap();
    }
    
    #[test]
    fn test_query_hash_calculation() {
        let payload1 = b"SELECT * FROM users";
        let payload2 = b"SELECT * FROM users";
        let payload3 = b"SELECT * FROM orders";
        
        let hash1 = TrafficRecorderManager::calculate_query_hash(payload1);
        let hash2 = TrafficRecorderManager::calculate_query_hash(payload2);
        let hash3 = TrafficRecorderManager::calculate_query_hash(payload3);
        
        assert_eq!(hash1, hash2); // Same query should have same hash
        assert_ne!(hash1, hash3); // Different queries should have different hashes
    }
}
