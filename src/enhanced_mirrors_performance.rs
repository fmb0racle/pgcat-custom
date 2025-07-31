// Enhanced Mirroring with REAL Performance Optimizations
// This module implements REAL batching and background flushing

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc::{channel, Sender};
use parking_lot::Mutex;
use rocksdb::{DB, WriteBatch};
use serde::{Deserialize, Serialize};

/// Real traffic event for RocksDB persistence
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MirrorTrafficEvent {
    pub timestamp_ns: u64,
    pub sequence_id: u64,
    pub payload: Vec<u8>,
    pub size_bytes: usize,
}

impl MirrorTrafficEvent {
    pub fn new(payload: &[u8]) -> Self {
        let timestamp_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        
        Self {
            timestamp_ns,
            sequence_id: timestamp_ns,
            payload: payload.to_vec(),
            size_bytes: payload.len(),
        }
    }
}

/// Performance optimization configuration
#[derive(Debug, Clone)]
pub struct PerformanceConfig {
    pub batch_size: usize,
    pub batch_timeout_ms: u64,
    pub background_flush_interval_ms: u64,
}

impl Default for PerformanceConfig {
    fn default() -> Self {
        Self {
            batch_size: 100,
            batch_timeout_ms: 1000,
            background_flush_interval_ms: 5000,
        }
    }
}

/// REAL batch processor for RocksDB writes
pub struct BatchProcessor {
    db: Arc<DB>,
    config: PerformanceConfig,
    pub stats: Arc<Mutex<BatchStats>>,  // Make public for testing
}

/// Batch processing statistics
#[derive(Debug, Default, Clone)]
pub struct BatchStats {
    pub batches_processed: u64,
    pub events_batched: u64,
    pub batch_write_errors: u64,
    pub average_batch_size: f64,
}

impl BatchProcessor {
    /// Create new batch processor
    pub fn new(db: Arc<DB>, config: PerformanceConfig) -> Self {
        Self {
            db,
            config,
            stats: Arc::new(Mutex::new(BatchStats::default())),
        }
    }
    
    /// Start REAL batch processing
    pub fn start_processing(self) -> (Sender<MirrorTrafficEvent>, tokio::task::JoinHandle<()>) {
        let (sender, mut receiver) = channel::<MirrorTrafficEvent>(1000);
        let batch_size = self.config.batch_size;
        let batch_timeout = Duration::from_millis(self.config.batch_timeout_ms);
        let flush_interval = Duration::from_millis(self.config.background_flush_interval_ms);
        
        let handle = tokio::spawn(async move {
            let mut batch_buffer = Vec::with_capacity(batch_size);
            let mut last_flush = tokio::time::Instant::now();
            let mut flush_timer = tokio::time::interval(flush_interval);
            
            println!("🚀 BATCH PROCESSOR: Started (size: {}, timeout: {}ms)", 
                    batch_size, self.config.batch_timeout_ms);
            
            loop {
                tokio::select! {
                    // Receive new events
                    event = receiver.recv() => {
                        match event {
                            Some(event) => {
                                batch_buffer.push(event);
                                
                                // Flush if batch is full or timeout reached
                                let should_flush = batch_buffer.len() >= batch_size || 
                                                 last_flush.elapsed() >= batch_timeout;
                                
                                if should_flush && !batch_buffer.is_empty() {
                                    self.flush_batch(&mut batch_buffer).await;
                                    last_flush = tokio::time::Instant::now();
                                }
                            }
                            None => {
                                // Channel closed, flush remaining and exit
                                if !batch_buffer.is_empty() {
                                    self.flush_batch(&mut batch_buffer).await;
                                }
                                println!("🚀 BATCH PROCESSOR: Shutting down");
                                break;
                            }
                        }
                    }
                    
                    // Background flush timer
                    _ = flush_timer.tick() => {
                        if !batch_buffer.is_empty() && last_flush.elapsed() >= batch_timeout {
                            self.flush_batch(&mut batch_buffer).await;
                            last_flush = tokio::time::Instant::now();
                        }
                    }
                }
            }
        });
        
        (sender, handle)
    }
    
    /// REAL batch flush implementation
    async fn flush_batch(&self, batch_buffer: &mut Vec<MirrorTrafficEvent>) {
        if batch_buffer.is_empty() {
            return;
        }
        
        let batch_size = batch_buffer.len();
        let mut write_batch = WriteBatch::default();
        let mut serialization_errors = 0;
        
        // Prepare batch write
        for event in batch_buffer.iter() {
            match bincode::serialize(event) {
                Ok(serialized) => {
                    let key = format!("event_{:020}_{:020}", event.timestamp_ns, event.sequence_id);
                    write_batch.put(key.as_bytes(), &serialized);
                }
                Err(e) => {
                    serialization_errors += 1;
                    println!("⚠️ BATCH PROCESSOR: Serialization error: {}", e);
                }
            }
        }
        
        // Execute batch write
        match self.db.write(write_batch) {
            Ok(()) => {
                let successful_writes = batch_size - serialization_errors;
                println!("💾 BATCH PROCESSOR: Flushed {} events to RocksDB", successful_writes);
                
                // Update statistics
                let mut stats = self.stats.lock();
                stats.batches_processed += 1;
                stats.events_batched += successful_writes as u64;
                stats.average_batch_size = stats.events_batched as f64 / stats.batches_processed as f64;
            }
            Err(e) => {
                println!("❌ BATCH PROCESSOR: Batch write failed: {}", e);
                let mut stats = self.stats.lock();
                stats.batch_write_errors += 1;
            }
        }
        
        batch_buffer.clear();
    }
    
    /// Get batch processing statistics
    pub fn get_stats(&self) -> BatchStats {
        self.stats.lock().clone()
    }
}

/// Test the REAL batch processing functionality
#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use rocksdb::Options;
    
    #[tokio::test]
    async fn test_real_batch_processing() {
        // Create temporary RocksDB
        let temp_dir = TempDir::new().unwrap();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        let db = Arc::new(DB::open(&opts, temp_dir.path()).unwrap());
        
        // Create batch processor
        let config = PerformanceConfig {
            batch_size: 3,
            batch_timeout_ms: 100,
            background_flush_interval_ms: 1000,
        };
        
        let processor = BatchProcessor::new(db.clone(), config);
        let (sender, handle) = processor.start_processing();
        
        // Send test events
        for i in 0..5 {
            let event = MirrorTrafficEvent::new(format!("SELECT {};", i).as_bytes());
            sender.send(event).await.unwrap();
        }
        
        // Wait for processing
        tokio::time::sleep(Duration::from_millis(200)).await;
        
        // Close and wait for completion
        drop(sender);
        handle.await.unwrap();
        
        // Verify data was written
        let iter = db.iterator(rocksdb::IteratorMode::Start);
        let mut count = 0;
        for item in iter {
            if item.is_ok() {
                count += 1;
            }
        }
        
        assert_eq!(count, 5, "Should have written 5 events");
        println!("✅ REAL batch processing test passed: {} events written", count);
    }
}
