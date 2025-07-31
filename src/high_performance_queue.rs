use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use crossbeam::queue::ArrayQueue;
use dashmap::DashMap;
use bytes::Bytes;

/// High-performance message queue optimized for 50K+ TPS
/// Uses lock-free data structures for maximum throughput
pub struct HighPerformanceMessageQueue {
    /// Lock-free ring buffer for pending messages (fastest for high throughput)
    pending_queue: Arc<ArrayQueue<QueuedMessage>>,
    
    /// Lock-free hash map for in-flight message tracking
    in_flight_messages: Arc<DashMap<u64, InFlightMessage>>,
    
    /// Lock-free sequence number generation
    sequence_generator: Arc<AtomicU64>,
    
    /// Metrics (all atomic for lock-free updates)
    metrics: Arc<QueueMetrics>,
    
    /// Configuration
    pub config: QueueConfig,
}

#[derive(Debug, Clone)]
pub struct QueueConfig {
    /// Ring buffer size (must be power of 2 for optimal performance)
    pub ring_buffer_size: usize,
    /// Maximum in-flight messages before backpressure
    pub max_in_flight: usize,
    /// Batch size for processing messages
    pub batch_size: usize,
}

#[derive(Debug, Clone)]
pub struct QueueMetricsSnapshot {
    pub messages_enqueued: u64,
    pub messages_dequeued: u64,
    pub messages_in_flight: u64,
    pub queue_full_events: u64,
    pub average_latency_ns: u64,
    pub peak_queue_size: usize,
    pub throughput_per_second: u64,
    pub current_queue_size: usize,
    pub current_in_flight: usize,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            // 1M message ring buffer (optimized for 50K TPS with ~20s buffer)
            ring_buffer_size: 1_048_576, // 2^20 for optimal cache alignment
            max_in_flight: 100_000,
            batch_size: 1000, // Process 1K messages per batch for efficiency
        }
    }
}

#[derive(Debug, Clone)]
pub struct QueuedMessage {
    pub sequence: u64,
    pub data: Bytes,
    pub timestamp_ns: u64, // Nanosecond precision for ordering
    pub connection_id: u64, // For per-connection ordering
    pub retry_count: u8,
}

#[derive(Debug)]
pub struct InFlightMessage {
    pub message: QueuedMessage,
    pub sent_at_ns: u64,
    pub ack_count: AtomicUsize, // How many mirrors have ACKed
    pub required_acks: usize,   // Total ACKs needed
}

#[derive(Debug)]
pub struct QueueMetrics {
    pub messages_enqueued: AtomicU64,
    pub messages_dequeued: AtomicU64,
    pub messages_in_flight: AtomicU64,
    pub queue_full_events: AtomicU64,
    pub average_latency_ns: AtomicU64,
    pub peak_queue_size: AtomicUsize,
    pub throughput_per_second: AtomicU64,
}

#[derive(Debug)]
pub enum QueueError {
    QueueFull,
    InvalidSequence,
    ConnectionClosed,
}

#[derive(Debug)]
pub enum AckResult {
    Completed,
    Partial(usize, usize), // (current_acks, required_acks)
    NotFound,
}

impl HighPerformanceMessageQueue {
    pub fn new(config: QueueConfig) -> Self {
        println!("🚀 HIGH_PERF_QUEUE: ========== QUEUE INITIALIZATION START ==========");
        println!("🚀 HIGH_PERF_QUEUE: Creating queue with config:");
        println!("🚀 HIGH_PERF_QUEUE:   - ring_buffer_size: {}", config.ring_buffer_size);
        println!("🚀 HIGH_PERF_QUEUE:   - max_in_flight: {}", config.max_in_flight);
        println!("🚀 HIGH_PERF_QUEUE:   - batch_size: {}", config.batch_size);
        
        // Create lock-free ring buffer (fastest for high throughput)
        let pending_queue = Arc::new(
            ArrayQueue::new(config.ring_buffer_size)
        );
        println!("🚀 HIGH_PERF_QUEUE: ✅ ArrayQueue created with capacity: {}", pending_queue.capacity());
        
        // Lock-free concurrent hash map for in-flight tracking
        let in_flight_messages = Arc::new(DashMap::with_capacity(config.max_in_flight));
        println!("🚀 HIGH_PERF_QUEUE: ✅ DashMap created with capacity: {}", config.max_in_flight);
        
        let queue = Self {
            pending_queue,
            in_flight_messages,
            sequence_generator: Arc::new(AtomicU64::new(1)),
            metrics: Arc::new(QueueMetrics {
                messages_enqueued: AtomicU64::new(0),
                messages_dequeued: AtomicU64::new(0),
                messages_in_flight: AtomicU64::new(0),
                queue_full_events: AtomicU64::new(0),
                average_latency_ns: AtomicU64::new(0),
                peak_queue_size: AtomicUsize::new(0),
                throughput_per_second: AtomicU64::new(0),
            }),
            config,
        };
        
        println!("🚀 HIGH_PERF_QUEUE: ========== QUEUE INITIALIZATION COMPLETE ==========");
        println!("🚀 HIGH_PERF_QUEUE: ✅ HighPerformanceMessageQueue ready");
        
        queue
    }

    /// Ultra-fast enqueue optimized for 50K+ TPS
    /// Uses lock-free operations throughout
    #[inline(always)]
    pub fn enqueue_fast(&self, data: Bytes, connection_id: u64) -> Result<u64, QueueError> {
        // Generate sequence number (lock-free atomic increment)
        let sequence = self.sequence_generator.fetch_add(1, Ordering::Relaxed);
        
        // Get high-precision timestamp for ordering
        let timestamp_ns = self.get_timestamp_ns();
        
        let message = QueuedMessage {
            sequence,
            data,
            timestamp_ns,
            connection_id,
            retry_count: 0,
        };

        // Try to push to lock-free ring buffer
        match self.pending_queue.push(message) {
            Ok(_) => {
                // Update metrics (lock-free)
                self.metrics.messages_enqueued.fetch_add(1, Ordering::Relaxed);
                
                // Update peak queue size tracking
                let current_size = self.pending_queue.len();
                self.metrics.peak_queue_size.fetch_max(current_size, Ordering::Relaxed);
                
                Ok(sequence)
            }
            Err(_) => {
                // Ring buffer full - apply backpressure
                self.metrics.queue_full_events.fetch_add(1, Ordering::Relaxed);
                Err(QueueError::QueueFull)
            }
        }
    }

    /// Batch dequeue for maximum throughput
    /// Processes multiple messages at once to amortize overhead
    pub fn dequeue_batch(&self, max_batch_size: usize) -> Vec<QueuedMessage> {
        let mut batch = Vec::with_capacity(max_batch_size);
        
        // Dequeue up to max_batch_size messages in one operation
        for _ in 0..max_batch_size {
            match self.pending_queue.pop() {
                Some(message) => {
                    batch.push(message);
                    self.metrics.messages_dequeued.fetch_add(1, Ordering::Relaxed);
                }
                None => break, // Queue empty
            }
        }
        
        batch
    }

    /// Mark message as in-flight (sent to Aurora, waiting for ACK)
    pub fn mark_in_flight(&self, message: QueuedMessage, required_acks: usize) {
        let in_flight = InFlightMessage {
            message: message.clone(),
            sent_at_ns: self.get_timestamp_ns(),
            ack_count: AtomicUsize::new(0),
            required_acks,
        };
        
        self.in_flight_messages.insert(message.sequence, in_flight);
        self.metrics.messages_in_flight.fetch_add(1, Ordering::Relaxed);
    }

    /// Process ACK from Aurora mirror
    pub fn process_ack(&self, sequence: u64, _mirror_id: &str) -> AckResult {
        if let Some(entry) = self.in_flight_messages.get(&sequence) {
            let ack_count = entry.ack_count.fetch_add(1, Ordering::Relaxed) + 1;
            
            if ack_count >= entry.required_acks {
                // All required ACKs received - message completed
                let in_flight = self.in_flight_messages.remove(&sequence);
                self.metrics.messages_in_flight.fetch_sub(1, Ordering::Relaxed);
                
                if let Some((_, in_flight_msg)) = in_flight {
                    // Calculate and update latency metrics
                    let latency_ns = self.get_timestamp_ns() - in_flight_msg.sent_at_ns;
                    self.update_average_latency(latency_ns);
                }
                
                AckResult::Completed
            } else {
                AckResult::Partial(ack_count, entry.required_acks)
            }
        } else {
            AckResult::NotFound
        }
    }

    /// Get high-precision timestamp for message ordering
    #[inline(always)]
    fn get_timestamp_ns(&self) -> u64 {
        // Use system time for cross-platform compatibility
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64
    }

    fn update_average_latency(&self, latency_ns: u64) {
        // Lock-free moving average calculation
        let current_avg = self.metrics.average_latency_ns.load(Ordering::Relaxed);
        let new_avg = if current_avg == 0 {
            latency_ns
        } else {
            // Exponential moving average: new_avg = 0.9 * old_avg + 0.1 * new_value
            (current_avg * 9 + latency_ns) / 10
        };
        self.metrics.average_latency_ns.store(new_avg, Ordering::Relaxed);
    }

    /// Check if backpressure should be applied
    pub fn should_apply_backpressure(&self) -> bool {
        let queue_size = self.pending_queue.len();
        let in_flight_count = self.in_flight_messages.len();
        
        // Apply backpressure if queue is 80% full or in-flight limit reached
        queue_size > (self.config.ring_buffer_size * 8 / 10) || 
        in_flight_count >= self.config.max_in_flight
    }

    /// Get current queue size for inspection
    pub fn get_queue_size(&self) -> usize {
        self.pending_queue.len()
    }

    /// Get in-flight message count for inspection
    pub fn get_in_flight_count(&self) -> usize {
        self.in_flight_messages.len()
    }

    /// Get total processed message count for inspection
    pub fn get_processed_count(&self) -> u64 {
        self.metrics.messages_dequeued.load(Ordering::Relaxed)
    }

    /// Get total dropped message count for inspection
    pub fn get_dropped_count(&self) -> u64 {
        self.metrics.queue_full_events.load(Ordering::Relaxed)
    }

    /// Get detailed queue metrics for inspection
    pub fn get_detailed_metrics(&self) -> QueueMetricsSnapshot {
        QueueMetricsSnapshot {
            messages_enqueued: self.metrics.messages_enqueued.load(Ordering::Relaxed),
            messages_dequeued: self.metrics.messages_dequeued.load(Ordering::Relaxed),
            messages_in_flight: self.metrics.messages_in_flight.load(Ordering::Relaxed),
            queue_full_events: self.metrics.queue_full_events.load(Ordering::Relaxed),
            average_latency_ns: self.metrics.average_latency_ns.load(Ordering::Relaxed),
            peak_queue_size: self.metrics.peak_queue_size.load(Ordering::Relaxed),
            throughput_per_second: self.metrics.throughput_per_second.load(Ordering::Relaxed),
            current_queue_size: self.get_queue_size(),
            current_in_flight: self.get_in_flight_count(),
        }
    }

    /// Print comprehensive queue state for debugging
    pub fn print_queue_state(&self) {
        let metrics = self.get_detailed_metrics();
        
        println!("🔍 HIGH_PERF_QUEUE: ========== QUEUE STATE ==========");
        println!("🔍 HIGH_PERF_QUEUE: Messages Enqueued: {}", metrics.messages_enqueued);
        println!("🔍 HIGH_PERF_QUEUE: Messages Dequeued: {}", metrics.messages_dequeued);
        println!("🔍 HIGH_PERF_QUEUE: Messages In-Flight: {}", metrics.messages_in_flight);
        println!("🔍 HIGH_PERF_QUEUE: Queue Full Events: {}", metrics.queue_full_events);
        println!("🔍 HIGH_PERF_QUEUE: Current Queue Size: {}", metrics.current_queue_size);
        println!("🔍 HIGH_PERF_QUEUE: Current In-Flight: {}", metrics.current_in_flight);
        println!("🔍 HIGH_PERF_QUEUE: Peak Queue Size: {}", metrics.peak_queue_size);
        println!("🔍 HIGH_PERF_QUEUE: Average Latency: {} ns", metrics.average_latency_ns);
        println!("🔍 HIGH_PERF_QUEUE: Throughput/sec: {}", metrics.throughput_per_second);
        
        // Calculate efficiency metrics
        if metrics.messages_enqueued > 0 {
            let success_rate = (metrics.messages_dequeued as f64 / metrics.messages_enqueued as f64) * 100.0;
            let drop_rate = (metrics.queue_full_events as f64 / metrics.messages_enqueued as f64) * 100.0;
            println!("🔍 HIGH_PERF_QUEUE: Success Rate: {:.2}%", success_rate);
            println!("🔍 HIGH_PERF_QUEUE: Drop Rate: {:.2}%", drop_rate);
        }
        
        println!("🔍 HIGH_PERF_QUEUE: ========== END STATE ==========");
    }
}

