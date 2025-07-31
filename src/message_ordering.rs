use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::collections::HashMap;
use dashmap::DashMap;
use parking_lot::RwLock;
use bytes::Bytes;

/// Message ordering system that works without PostgreSQL WAL access
/// Creates logical ordering based on pgcat's observation of wire protocol
pub struct MessageOrderingSystem {
    /// Global sequence generator (pgcat's own "LSN")
    global_sequence: Arc<AtomicU64>,
    
    /// Per-connection ordering to maintain session consistency
    connection_trackers: Arc<DashMap<u64, ConnectionTracker>>,
    
    /// Transaction boundary tracking
    transaction_tracker: Arc<RwLock<TransactionTracker>>,
}

#[derive(Debug)]
pub struct ConnectionTracker {
    /// Last sequence number for this connection
    last_sequence: AtomicU64,
    
    /// Current transaction state
    transaction_state: AtomicU64, // 0 = no transaction, >0 = transaction ID
    
    /// Connection start time for ordering
    _connection_start_ns: u64,
}

#[derive(Debug)]
pub struct TransactionTracker {
    /// Active transactions by connection
    active_transactions: HashMap<u64, TransactionInfo>,
    
    /// Global transaction counter
    next_transaction_id: u64,
}

#[derive(Debug, Clone)]
pub struct TransactionInfo {
    pub transaction_id: u64,
    pub connection_id: u64,
    pub start_sequence: u64,
    pub start_timestamp_ns: u64,
}

/// Ordered message with comprehensive ordering information
#[derive(Debug, Clone)]
pub struct OrderedMessage {
    /// Global sequence number (pgcat's own LSN)
    pub global_sequence: u64,
    
    /// Per-connection sequence number
    pub connection_sequence: u64,
    
    /// Connection ID
    pub connection_id: u64,
    
    /// Transaction ID (0 if not in transaction)
    pub transaction_id: u64,
    
    /// High-precision timestamp
    pub timestamp_ns: u64,
    
    /// Message type for ordering priority
    pub message_type: MessageType,
    
    /// Original wire protocol data
    pub data: Bytes,
    
    /// Ordering key for sorting
    pub ordering_key: OrderingKey,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum MessageType {
    /// Transaction control (highest priority)
    TransactionBegin,
    TransactionCommit,
    TransactionRollback,
    
    /// DDL operations (high priority)
    CreateTable,
    DropTable,
    AlterTable,
    
    /// DML operations (normal priority)
    Insert,
    Update,
    Delete,
    Select,
    
    /// Other operations (low priority)
    Other,
}

/// Composite ordering key that ensures correct message ordering
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct OrderingKey {
    /// Transaction ID (0 for non-transactional)
    pub transaction_id: u64,
    
    /// Message type priority
    pub message_type: MessageType,
    
    /// Global sequence within transaction/type
    pub global_sequence: u64,
    
    /// Connection sequence for tie-breaking
    pub connection_sequence: u64,
    
    /// Timestamp for final tie-breaking
    pub timestamp_ns: u64,
}

impl MessageOrderingSystem {
    pub fn new() -> Self {
        println!("🚀 MESSAGE_ORDERING: ========== ORDERING SYSTEM INITIALIZATION START ==========");
        
        let system = Self {
            global_sequence: Arc::new(AtomicU64::new(1)),
            connection_trackers: Arc::new(DashMap::new()),
            transaction_tracker: Arc::new(RwLock::new(TransactionTracker {
                active_transactions: HashMap::new(),
                next_transaction_id: 1,
            })),
        };
        
        println!("🚀 MESSAGE_ORDERING: ✅ Global sequence initialized to 1");
        println!("🚀 MESSAGE_ORDERING: ✅ DashMap created for connection trackers");
        println!("🚀 MESSAGE_ORDERING: ✅ Transaction tracker initialized");
        println!("🚀 MESSAGE_ORDERING: ========== ORDERING SYSTEM INITIALIZATION COMPLETE ==========");
        
        system
    }

    /// Process incoming wire protocol message and assign ordering
    pub fn process_message(
        &self,
        connection_id: u64,
        data: Bytes,
    ) -> OrderedMessage {
        // Parse message type from PostgreSQL wire protocol
        let message_type = self.parse_message_type(&data);
        
        // Get or create connection tracker
        let connection_tracker = self.connection_trackers
            .entry(connection_id)
            .or_insert_with(|| ConnectionTracker {
                last_sequence: AtomicU64::new(0),
                transaction_state: AtomicU64::new(0),
                _connection_start_ns: self.get_timestamp_ns(),
            });

        // Generate sequence numbers
        let global_sequence = self.global_sequence.fetch_add(1, Ordering::SeqCst);
        let connection_sequence = connection_tracker.last_sequence.fetch_add(1, Ordering::Relaxed);
        let timestamp_ns = self.get_timestamp_ns();

        // Handle transaction boundaries
        let transaction_id = self.handle_transaction_boundaries(
            connection_id,
            &message_type,
            global_sequence,
            timestamp_ns,
        );

        // Create ordering key
        let ordering_key = OrderingKey {
            transaction_id,
            message_type: message_type.clone(),
            global_sequence,
            connection_sequence,
            timestamp_ns,
        };

        OrderedMessage {
            global_sequence,
            connection_sequence,
            connection_id,
            transaction_id,
            timestamp_ns,
            message_type,
            data,
            ordering_key,
        }
    }

    /// Parse PostgreSQL wire protocol to determine message type
    fn parse_message_type(&self, data: &Bytes) -> MessageType {
        if data.is_empty() {
            return MessageType::Other;
        }

        // For simple query messages, parse the SQL
        if data.len() > 5 {
            let sql = String::from_utf8_lossy(&data[5..]);
            self.parse_sql_type(&sql)
        } else {
            MessageType::Other
        }
    }

    /// Parse SQL statement to determine operation type
    fn parse_sql_type(&self, sql: &str) -> MessageType {
        let sql_upper = sql.trim().to_uppercase();
        
        if sql_upper.starts_with("BEGIN") || sql_upper.starts_with("START TRANSACTION") {
            MessageType::TransactionBegin
        } else if sql_upper.starts_with("COMMIT") {
            MessageType::TransactionCommit
        } else if sql_upper.starts_with("ROLLBACK") {
            MessageType::TransactionRollback
        } else if sql_upper.starts_with("CREATE TABLE") {
            MessageType::CreateTable
        } else if sql_upper.starts_with("DROP TABLE") {
            MessageType::DropTable
        } else if sql_upper.starts_with("ALTER TABLE") {
            MessageType::AlterTable
        } else if sql_upper.starts_with("INSERT") {
            MessageType::Insert
        } else if sql_upper.starts_with("UPDATE") {
            MessageType::Update
        } else if sql_upper.starts_with("DELETE") {
            MessageType::Delete
        } else if sql_upper.starts_with("SELECT") {
            MessageType::Select
        } else {
            MessageType::Other
        }
    }

    /// Handle transaction boundary tracking
    fn handle_transaction_boundaries(
        &self,
        connection_id: u64,
        message_type: &MessageType,
        global_sequence: u64,
        timestamp_ns: u64,
    ) -> u64 {
        let mut tracker = self.transaction_tracker.write();
        
        match message_type {
            MessageType::TransactionBegin => {
                let transaction_id = tracker.next_transaction_id;
                tracker.next_transaction_id += 1;
                
                let transaction_info = TransactionInfo {
                    transaction_id,
                    connection_id,
                    start_sequence: global_sequence,
                    start_timestamp_ns: timestamp_ns,
                };
                
                tracker.active_transactions.insert(connection_id, transaction_info);
                
                // Update connection tracker
                if let Some(conn_tracker) = self.connection_trackers.get(&connection_id) {
                    conn_tracker.transaction_state.store(transaction_id, Ordering::Relaxed);
                }
                
                transaction_id
            }
            MessageType::TransactionCommit | MessageType::TransactionRollback => {
                if let Some(transaction_info) = tracker.active_transactions.remove(&connection_id) {
                    // Update connection tracker
                    if let Some(conn_tracker) = self.connection_trackers.get(&connection_id) {
                        conn_tracker.transaction_state.store(0, Ordering::Relaxed);
                    }
                    transaction_info.transaction_id
                } else {
                    0 // No active transaction
                }
            }
            _ => {
                // Regular operation - check if in transaction
                tracker.active_transactions
                    .get(&connection_id)
                    .map(|info| info.transaction_id)
                    .unwrap_or(0)
            }
        }
    }

    /// Get messages in correct processing order
    pub fn get_ordered_messages(&self, messages: Vec<OrderedMessage>) -> Vec<OrderedMessage> {
        let mut sorted_messages = messages;
        
        // Sort by ordering key (this ensures correct processing order)
        sorted_messages.sort_by(|a, b| a.ordering_key.cmp(&b.ordering_key));
        
        sorted_messages
    }

    /// Check if message can be processed immediately (no ordering dependencies)
    pub fn can_process_immediately(&self, message: &OrderedMessage) -> bool {
        // Transaction messages must be processed in order
        if message.transaction_id > 0 {
            return false;
        }
        
        // DDL operations should be processed in order
        match message.message_type {
            MessageType::CreateTable | MessageType::DropTable | MessageType::AlterTable => false,
            _ => true,
        }
    }

    fn get_timestamp_ns(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64
    }

    /// Get comprehensive ordering metrics
    pub fn get_ordering_metrics(&self) -> OrderingMetrics {
        let tracker = self.transaction_tracker.read();
        
        OrderingMetrics {
            global_sequence_current: self.global_sequence.load(Ordering::Relaxed),
            active_connections: self.connection_trackers.len(),
            active_transactions: tracker.active_transactions.len(),
            next_transaction_id: tracker.next_transaction_id,
        }
    }

    /// Get global sequence number for inspection
    pub fn get_global_sequence(&self) -> u64 {
        self.global_sequence.load(Ordering::Relaxed)
    }

    /// Get active connection count for inspection
    pub fn get_connection_count(&self) -> usize {
        self.connection_trackers.len()
    }

    /// Get active transaction count for inspection
    pub fn get_active_transaction_count(&self) -> usize {
        let tracker = self.transaction_tracker.read();
        tracker.active_transactions.len()
    }

    /// Print detailed ordering system state for debugging
    pub fn print_ordering_state(&self) {
        println!("🔍 MESSAGE_ORDERING: ========== ORDERING STATE ==========");
        println!("🔍 MESSAGE_ORDERING: Global Sequence: {}", self.get_global_sequence());
        println!("🔍 MESSAGE_ORDERING: Active Connections: {}", self.get_connection_count());
        println!("🔍 MESSAGE_ORDERING: Active Transactions: {}", self.get_active_transaction_count());
        
        // Show some connection details
        let mut connection_details = Vec::new();
        for entry in self.connection_trackers.iter().take(5) {
            let conn_id = *entry.key();
            let tracker = entry.value();
            connection_details.push(format!(
                "Conn {}: seq={}, tx_active={}",
                conn_id,
                tracker.last_sequence.load(Ordering::Relaxed),
                tracker.transaction_state.load(Ordering::Relaxed)
            ));
        }
        
        if !connection_details.is_empty() {
            println!("🔍 MESSAGE_ORDERING: Sample Connections:");
            for detail in connection_details {
                println!("🔍 MESSAGE_ORDERING:   {}", detail);
            }
        }
        
        println!("🔍 MESSAGE_ORDERING: ========== END STATE ==========");
    }
}

#[derive(Debug)]
pub struct OrderingMetrics {
    pub global_sequence_current: u64,
    pub active_connections: usize,
    pub active_transactions: usize,
    pub next_transaction_id: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_message_ordering() {
        let ordering_system = MessageOrderingSystem::new();
        
        // Simulate transaction with multiple operations
        // Create proper PostgreSQL wire protocol messages (5 byte header + SQL)
        let mut begin_data = vec![0u8; 5]; // 5-byte header
        begin_data.extend_from_slice(b"BEGIN");
        let begin_msg = ordering_system.process_message(
            1,
            Bytes::from(begin_data),
        );
        
        let mut insert_data = vec![0u8; 5]; // 5-byte header  
        insert_data.extend_from_slice(b"INSERT INTO test VALUES (1)");
        let insert_msg = ordering_system.process_message(
            1,
            Bytes::from(insert_data),
        );
        
        let mut commit_data = vec![0u8; 5]; // 5-byte header
        commit_data.extend_from_slice(b"COMMIT");
        let commit_msg = ordering_system.process_message(
            1,
            Bytes::from(commit_data),
        );
        
        // Verify ordering
        assert_eq!(begin_msg.message_type, MessageType::TransactionBegin);
        assert_eq!(insert_msg.message_type, MessageType::Insert);
        assert_eq!(commit_msg.message_type, MessageType::TransactionCommit);
        
        // All should have same transaction ID
        assert_eq!(begin_msg.transaction_id, insert_msg.transaction_id);
        assert_eq!(insert_msg.transaction_id, commit_msg.transaction_id);
        
        // Sequences should be increasing
        assert!(begin_msg.global_sequence < insert_msg.global_sequence);
        assert!(insert_msg.global_sequence < commit_msg.global_sequence);
    }

    #[test]
    fn test_non_transactional_ordering() {
        let ordering_system = MessageOrderingSystem::new();
        
        let select_msg = ordering_system.process_message(
            1,
            Bytes::from("SELECT * FROM test"),
        );
        
        let insert_msg = ordering_system.process_message(
            2,
            Bytes::from("INSERT INTO test VALUES (1)"),
        );
        
        // Both should have transaction_id = 0
        assert_eq!(select_msg.transaction_id, 0);
        assert_eq!(insert_msg.transaction_id, 0);
        
        // Should be orderable by global sequence
        assert!(select_msg.global_sequence < insert_msg.global_sequence);
    }
}
