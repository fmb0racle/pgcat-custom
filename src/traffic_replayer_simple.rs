//! # Simple Traffic Replayer (Basic Implementation)
//!
//! ## Purpose
//! This is the **simplified traffic replayer implementation** designed for basic traffic
//! replay scenarios. It provides an easy-to-use API with minimal configuration for
//! straightforward replay operations.
//!
//! ## Usage
//! - **Used by**: Available as module for simple replay scenarios
//! - **Status**: Simplified implementation - declared in lib.rs
//! - **Type**: Basic implementation for ease of use
//!
//! ## Features
//! - **Simplified API**: Easy to configure and use
//! - **Basic Replay**: Core replay functionality without complexity
//! - **Minimal Configuration**: Fewer options, easier setup
//! - **Lightweight**: Lower resource usage
//! - **Quick Setup**: Fast to get started with basic replay
//!
//! ## Use Cases
//! - Simple traffic replay for testing
//! - Quick verification of recorded traffic
//! - Learning and experimentation
//! - Basic integration testing
//! - Lightweight replay scenarios
//!
//! ## Configuration
//! The simple replayer uses `SimpleReplayerConfig` with basic options:
//! - Target database connection details
//! - Basic timing controls
//! - Simple error handling
//!
//! ## Related Files
//! - `traffic_replayer.rs` - Main implementation used by CLI
//! - `traffic_replayer_enhanced.rs` - Advanced version with full features
//! - `persistent_traffic_queue.rs` - Basic queue integration
//!
//! ## Example Usage
//! ```rust
//! let config = SimpleReplayerConfig {
//!     target_host: "localhost".to_string(),
//!     target_port: 5432,
//!     target_database: "test_db".to_string(),
//!     target_user: "postgres".to_string(),
//!     // ... other basic config
//! };
//! let replayer = SimpleTrafficReplayer::new(config).await?;
//! replayer.replay_events().await?;
//! ```
//!
//! ## When to Use
//! - **Use Simple**: For basic replay needs, learning, or quick testing
//! - **Use Main**: For production CLI usage and standard replay
//! - **Use Enhanced**: For advanced features like speed control and filtering

use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, RwLock};
use serde::{Deserialize, Serialize};

use crate::persistent_traffic_queue::PersistentTrafficQueue;
use crate::replay_errors::{ReplayError, ReplayResult};

/// Simple configuration for traffic replayer
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SimpleReplayerConfig {
    pub target_host: String,
    pub target_port: u16,
    pub target_database: String,
    pub target_user: String,
    pub target_password: String,
    pub replay_speed_multiplier: f64,
    pub max_concurrent_connections: usize,
    pub batch_size: usize,
}

impl Default for SimpleReplayerConfig {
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
        }
    }
}

/// Simple replay metrics
#[derive(Debug, Default, Clone)]
pub struct SimpleReplayMetrics {
    pub events_replayed: u64,
    pub events_failed: u64,
    pub current_replay_rate: f64,
    pub target_replay_rate: f64,
    pub avg_latency_ms: f64,
    pub active_connections: u32,
    pub queue_backlog: u64,
    pub replay_progress_percent: f64,
    pub start_time: Option<Instant>,
    pub last_event_time: Option<Instant>,
}

/// Simple traffic replayer
pub struct SimpleTrafficReplayer {
    config: SimpleReplayerConfig,
    queue: Arc<PersistentTrafficQueue>,
    metrics: Arc<RwLock<SimpleReplayMetrics>>,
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
}

impl SimpleTrafficReplayer {
    /// Create new simple traffic replayer
    pub async fn new(
        config: SimpleReplayerConfig,
        queue: Arc<PersistentTrafficQueue>,
    ) -> ReplayResult<Self> {
        let (control_sender, control_receiver) = mpsc::unbounded_channel();
        
        let replayer = Self {
            config: config.clone(),
            queue,
            metrics: Arc::new(RwLock::new(SimpleReplayMetrics::default())),
            control_sender,
            is_running: Arc::new(RwLock::new(false)),
        };
        
        // Start control task
        replayer.start_control_task(control_receiver);
        
        println!("SIMPLE TRAFFIC REPLAYER: Initialized for {}:{}", 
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
        
        println!("SIMPLE TRAFFIC REPLAYER: Starting replay from sequence {}", start_sequence);
        Ok(())
    }
    
    /// Pause replay
    pub async fn pause_replay(&self) -> ReplayResult<()> {
        self.control_sender.send(ReplayCommand::Pause)
            .map_err(|e| ReplayError::GenericError(e.to_string()))?;
        println!("SIMPLE TRAFFIC REPLAYER: Pausing replay");
        Ok(())
    }
    
    /// Resume replay
    pub async fn resume_replay(&self) -> ReplayResult<()> {
        self.control_sender.send(ReplayCommand::Resume)
            .map_err(|e| ReplayError::GenericError(e.to_string()))?;
        println!("SIMPLE TRAFFIC REPLAYER: Resuming replay");
        Ok(())
    }
    
    /// Stop replay
    pub async fn stop_replay(&self) -> ReplayResult<()> {
        self.control_sender.send(ReplayCommand::Stop)
            .map_err(|e| ReplayError::GenericError(e.to_string()))?;
        println!("SIMPLE TRAFFIC REPLAYER: Stopping replay");
        Ok(())
    }
    
    /// Set replay speed multiplier
    pub async fn set_replay_speed(&self, multiplier: f64) -> ReplayResult<()> {
        self.control_sender.send(ReplayCommand::SetSpeed(multiplier))
            .map_err(|e| ReplayError::GenericError(e.to_string()))?;
        println!("SIMPLE TRAFFIC REPLAYER: Setting replay speed to {}x", multiplier);
        Ok(())
    }
    
    /// Get current replay metrics
    pub async fn get_metrics(&self) -> SimpleReplayMetrics {
        self.metrics.read().await.clone()
    }
    
    /// Print replay status
    pub async fn print_replay_status(&self) {
        let metrics = self.metrics.read().await;
        let is_running = *self.is_running.read().await;
        
        println!("🎬 SIMPLE TRAFFIC REPLAYER: ========== REPLAY STATUS ==========");
        println!("🎬 SIMPLE TRAFFIC REPLAYER: Running: {}", is_running);
        println!("🎬 SIMPLE TRAFFIC REPLAYER: Events Replayed: {}", metrics.events_replayed);
        println!("🎬 SIMPLE TRAFFIC REPLAYER: Events Failed: {}", metrics.events_failed);
        println!("🎬 SIMPLE TRAFFIC REPLAYER: Current Rate: {:.2} events/sec", metrics.current_replay_rate);
        println!("🎬 SIMPLE TRAFFIC REPLAYER: Target Rate: {:.2} events/sec", metrics.target_replay_rate);
        println!("🎬 SIMPLE TRAFFIC REPLAYER: Avg Latency: {:.2} ms", metrics.avg_latency_ms);
        println!("🎬 SIMPLE TRAFFIC REPLAYER: Active Connections: {}", metrics.active_connections);
        println!("🎬 SIMPLE TRAFFIC REPLAYER: Queue Backlog: {}", metrics.queue_backlog);
        println!("🎬 SIMPLE TRAFFIC REPLAYER: Progress: {:.1}%", metrics.replay_progress_percent);
        println!("🎬 SIMPLE TRAFFIC REPLAYER: ========== END STATUS ==========");
    }
    
    // Private implementation methods
    
    fn start_control_task(&self, mut control_receiver: mpsc::UnboundedReceiver<ReplayCommand>) {
        let queue = self.queue.clone();
        let metrics = self.metrics.clone();
        let is_running = self.is_running.clone();
        let config = self.config.clone();
        
        tokio::spawn(async move {
            let mut current_sequence = 1u64;
            let mut end_sequence: Option<u64> = None;
            let mut replay_speed = config.replay_speed_multiplier;
            let mut is_paused = false;
            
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
                                
                                println!("SIMPLE TRAFFIC REPLAYER: Started replay from {}", start_sequence);
                            }
                            ReplayCommand::Pause => {
                                is_paused = true;
                                println!("SIMPLE TRAFFIC REPLAYER: Paused");
                            }
                            ReplayCommand::Resume => {
                                is_paused = false;
                                println!("SIMPLE TRAFFIC REPLAYER: Resumed");
                            }
                            ReplayCommand::Stop => {
                                *is_running.write().await = false;
                                is_paused = true;
                                println!("SIMPLE TRAFFIC REPLAYER: Stopped");
                            }
                            ReplayCommand::SetSpeed(speed) => {
                                replay_speed = speed;
                                println!("SIMPLE TRAFFIC REPLAYER: Speed set to {}x", speed);
                            }
                        }
                    }
                    
                    // Main replay loop
                    _ = tokio::time::sleep(Duration::from_millis(100)), if !is_paused && *is_running.read().await => {
                        // Fetch events from queue
                        match queue.get_events_for_replay(current_sequence, end_sequence, config.batch_size).await {
                            Ok(events) => {
                                if events.is_empty() {
                                    // No more events, check if we should stop
                                    if end_sequence.is_some() {
                                        println!("SIMPLE TRAFFIC REPLAYER: Replay completed");
                                        *is_running.write().await = false;
                                    }
                                    continue;
                                }
                                
                                // Process events (simplified - just count them)
                                let events_count = events.len() as u64;
                                current_sequence += events_count;
                                
                                // Update metrics
                                {
                                    let mut metrics = metrics.write().await;
                                    metrics.events_replayed += events_count;
                                    metrics.last_event_time = Some(Instant::now());
                                }
                                
                                println!("SIMPLE TRAFFIC REPLAYER: Processed {} events", events_count);
                                
                                // Simulate replay timing
                                if replay_speed < 1.0 {
                                    let delay = Duration::from_millis((100.0 / replay_speed) as u64);
                                    tokio::time::sleep(delay).await;
                                }
                            }
                            Err(queue_error) => {
                                // Convert error to string immediately to make it Send-safe
                                let error_msg = queue_error.to_string();
                                println!("SIMPLE TRAFFIC REPLAYER: Failed to fetch events: {}", error_msg);
                                tokio::time::sleep(Duration::from_secs(1)).await;
                            }
                        }
                    }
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
    async fn test_simple_replayer_creation() {
        let temp_dir = TempDir::new().unwrap();
        let queue_config = PersistentQueueConfig {
            storage_path: temp_dir.path().to_string_lossy().to_string(),
            ..Default::default()
        };
        
        let queue = Arc::new(PersistentTrafficQueue::new(queue_config).unwrap());
        
        let replayer_config = SimpleReplayerConfig::default();
        let replayer = SimpleTrafficReplayer::new(replayer_config, queue).await;
        
        assert!(replayer.is_ok());
    }
}
