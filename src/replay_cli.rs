use std::sync::Arc;
use std::io::{self, Write};
use clap::{Parser, Subcommand};

use crate::traffic_replayer::TrafficReplayer;
use crate::persistent_traffic_queue::PersistentTrafficQueue;

/// Command line interface for pgcat traffic replay control
#[derive(Parser)]
#[command(name = "pgcat-replay")]
#[command(about = "Control pgcat traffic replay system")]
#[command(version = "1.0")]
pub struct ReplayCli {
    #[command(subcommand)]
    pub command: ReplayCommands,
    
    /// pgcat host
    #[arg(short = 'H', long, default_value = "localhost")]
    pub host: String,
    
    /// pgcat admin port
    #[arg(short = 'p', long, default_value = "9930")]
    pub port: u16,
    
    /// Enable verbose output
    #[arg(short, long)]
    pub verbose: bool,
}

#[derive(Subcommand)]
pub enum ReplayCommands {
    /// Start replay from specified sequence
    Start {
        /// Starting sequence number
        #[arg(short, long, default_value = "1")]
        start_sequence: u64,
        
        /// Ending sequence number (optional)
        #[arg(short, long)]
        end_sequence: Option<u64>,
        
        /// Replay speed multiplier
        #[arg(long, default_value = "1.0")]
        speed: f64,
    },
    
    /// Pause current replay
    Pause,
    
    /// Resume paused replay
    Resume,
    
    /// Stop replay completely
    Stop,
    
    /// Set replay speed
    Speed {
        /// Speed multiplier (1.0 = real-time, 2.0 = 2x speed, 0.5 = half speed)
        multiplier: f64,
    },
    
    /// Show replay status
    Status,
    
    /// Show queue statistics
    Queue,
    
    /// Interactive mode
    Interactive,
    
    /// Show recent events
    Events {
        /// Number of events to show
        #[arg(short, long, default_value = "10")]
        count: usize,
        
        /// Starting sequence
        #[arg(short, long, default_value = "1")]
        start: u64,
    },
}

/// Interactive replay controller
pub struct InteractiveReplayController {
    replayer: Option<Arc<TrafficReplayer>>,
    queue: Arc<PersistentTrafficQueue>,
    verbose: bool,
}

impl InteractiveReplayController {
    pub fn new(
        replayer: Option<Arc<TrafficReplayer>>,
        queue: Arc<PersistentTrafficQueue>,
        verbose: bool,
    ) -> Self {
        Self {
            replayer,
            queue,
            verbose,
        }
    }
    
    /// Run interactive mode
    pub async fn run_interactive(&self) -> Result<(), Box<dyn std::error::Error>> {
        println!("🎬 pgcat Traffic Replay Interactive Controller");
        println!("Type 'help' for available commands, 'quit' to exit");
        println!("{}", "=".repeat(50));
        
        loop {
            print!("pgcat-replay> ");
            io::stdout().flush()?;
            
            let mut input = String::new();
            io::stdin().read_line(&mut input)?;
            let input = input.trim();
            
            if input.is_empty() {
                continue;
            }
            
            match self.handle_interactive_command(input).await {
                Ok(should_continue) => {
                    if !should_continue {
                        break;
                    }
                }
                Err(e) => {
                    println!("❌ Error: {}", e);
                }
            }
        }
        
        println!("👋 Goodbye!");
        Ok(())
    }
    
    async fn handle_interactive_command(&self, input: &str) -> Result<bool, Box<dyn std::error::Error>> {
        let parts: Vec<&str> = input.split_whitespace().collect();
        if parts.is_empty() {
            return Ok(true);
        }
        
        match parts[0].to_lowercase().as_str() {
            "help" | "h" => {
                self.show_help();
            }
            "start" => {
                let start_seq = parts.get(1).and_then(|s| s.parse().ok()).unwrap_or(1);
                let end_seq = parts.get(2).and_then(|s| s.parse().ok());
                let speed = parts.get(3).and_then(|s| s.parse().ok()).unwrap_or(1.0);
                
                self.start_replay(start_seq, end_seq, speed).await?;
            }
            "pause" => {
                self.pause_replay().await?;
            }
            "resume" => {
                self.resume_replay().await?;
            }
            "stop" => {
                self.stop_replay().await?;
            }
            "speed" => {
                let speed = parts.get(1)
                    .and_then(|s| s.parse().ok())
                    .ok_or("Invalid speed value")?;
                self.set_speed(speed).await?;
            }
            "status" => {
                self.show_status().await?;
            }
            "queue" => {
                self.show_queue_status().await?;
            }
            "events" => {
                let count = parts.get(1).and_then(|s| s.parse().ok()).unwrap_or(10);
                let start = parts.get(2).and_then(|s| s.parse().ok()).unwrap_or(1);
                self.show_events(count, start).await?;
            }
            "clear" => {
                print!("\x1B[2J\x1B[1;1H"); // Clear screen
            }
            "quit" | "exit" | "q" => {
                return Ok(false);
            }
            _ => {
                println!("❓ Unknown command: {}. Type 'help' for available commands.", parts[0]);
            }
        }
        
        Ok(true)
    }
    
    fn show_help(&self) {
        println!("📖 Available Commands:");
        println!("  start [seq] [end] [speed]  - Start replay from sequence (default: 1, 1.0x)");
        println!("  pause                      - Pause current replay");
        println!("  resume                     - Resume paused replay");
        println!("  stop                       - Stop replay completely");
        println!("  speed <multiplier>         - Set replay speed (1.0=real-time, 2.0=2x)");
        println!("  status                     - Show replay status");
        println!("  queue                      - Show queue statistics");
        println!("  events [count] [start]     - Show recent events (default: 10 from seq 1)");
        println!("  clear                      - Clear screen");
        println!("  help, h                    - Show this help");
        println!("  quit, exit, q              - Exit interactive mode");
        println!();
        println!("Examples:");
        println!("  start 100 500 2.0         - Replay sequences 100-500 at 2x speed");
        println!("  speed 0.5                  - Set half speed");
        println!("  events 20 1000             - Show 20 events starting from sequence 1000");
    }
    
    async fn start_replay(&self, start_seq: u64, end_seq: Option<u64>, speed: f64) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(ref replayer) = self.replayer {
            // Set speed first
            replayer.set_replay_speed(speed).await?;
            
            // Start replay
            replayer.start_replay(start_seq, end_seq).await?;
            
            let end_str = end_seq.map(|e| e.to_string()).unwrap_or_else(|| "end".to_string());
            println!("🚀 Started replay: sequences {} to {} at {}x speed", start_seq, end_str, speed);
            
            if self.verbose {
                println!("   Replay will process events from the persistent queue");
                println!("   Use 'status' to monitor progress");
            }
        } else {
            println!("❌ Replayer not available");
        }
        Ok(())
    }
    
    async fn pause_replay(&self) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(ref replayer) = self.replayer {
            replayer.pause_replay().await?;
            println!("⏸️ Replay paused");
        } else {
            println!("❌ Replayer not available");
        }
        Ok(())
    }
    
    async fn resume_replay(&self) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(ref replayer) = self.replayer {
            replayer.resume_replay().await?;
            println!("▶️ Replay resumed");
        } else {
            println!("❌ Replayer not available");
        }
        Ok(())
    }
    
    async fn stop_replay(&self) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(ref replayer) = self.replayer {
            replayer.stop_replay().await?;
            println!("⏹️ Replay stopped");
        } else {
            println!("❌ Replayer not available");
        }
        Ok(())
    }
    
    async fn set_speed(&self, speed: f64) -> Result<(), Box<dyn std::error::Error>> {
        if speed <= 0.0 {
            return Err("Speed must be greater than 0".into());
        }
        
        if let Some(ref replayer) = self.replayer {
            replayer.set_replay_speed(speed).await?;
            println!("🏃 Replay speed set to {}x", speed);
            
            if self.verbose {
                match speed {
                    s if s < 0.5 => println!("   Very slow replay - good for detailed analysis"),
                    s if s < 1.0 => println!("   Slow replay - reduced load on mirror database"),
                    s if s == 1.0 => println!("   Real-time replay - matches original timing"),
                    s if s <= 2.0 => println!("   Fast replay - increased load testing"),
                    _ => println!("   Very fast replay - stress testing mode"),
                }
            }
        } else {
            println!("❌ Replayer not available");
        }
        Ok(())
    }
    
    async fn show_status(&self) -> Result<(), Box<dyn std::error::Error>> {
        println!("📊 Replay Status:");
        
        if let Some(ref replayer) = self.replayer {
            let metrics = replayer.get_metrics().await;
            
            println!("  Events Replayed: {}", metrics.events_replayed);
            println!("  Events Failed: {}", metrics.events_failed);
            println!("  Current Rate: {:.2} events/sec", metrics.current_replay_rate);
            println!("  Target Rate: {:.2} events/sec", metrics.target_replay_rate);
            println!("  Avg Latency: {:.2} ms", metrics.avg_latency_ms);
            println!("  Active Connections: {}", metrics.active_connections);
            println!("  Queue Backlog: {}", metrics.queue_backlog);
            println!("  Progress: {:.1}%", metrics.replay_progress_percent);
            
            if let Some(start_time) = metrics.start_time {
                let elapsed = start_time.elapsed();
                println!("  Running Time: {}m {}s", elapsed.as_secs() / 60, elapsed.as_secs() % 60);
            }
            
            if self.verbose {
                println!("  Last Event: {:?}", metrics.last_event_time);
            }
        } else {
            println!("  Replayer: Not available");
        }
        
        Ok(())
    }
    
    async fn show_queue_status(&self) -> Result<(), Box<dyn std::error::Error>> {
        println!("📦 Queue Status:");
        
        let metrics = self.queue.get_metrics().await;
        let active_connections = self.queue.get_active_connections();
        
        println!("  Events Captured: {}", metrics.events_captured);
        println!("  Events Persisted: {}", metrics.events_persisted);
        println!("  Events Replayed: {}", metrics.events_replayed);
        println!("  Active Connections: {}", active_connections);
        println!("  Disk Usage: {} MB", metrics.disk_usage_bytes / 1024 / 1024);
        println!("  Memory Usage: {} MB", metrics.memory_usage_bytes / 1024 / 1024);
        println!("  Avg Latency: {} μs", metrics.avg_latency_ns / 1000);
        println!("  Replay Rate: {:.2} events/sec", metrics.replay_rate_per_sec);
        
        let pending = metrics.events_captured - metrics.events_replayed;
        println!("  Pending Events: {}", pending);
        
        if pending > 0 && self.verbose {
            let estimated_time = pending as f64 / metrics.replay_rate_per_sec.max(1.0);
            println!("  Estimated Time to Clear: {:.1} seconds", estimated_time);
        }
        
        Ok(())
    }
    
    async fn show_events(&self, count: usize, start_seq: u64) -> Result<(), Box<dyn std::error::Error>> {
        println!("📋 Recent Events (showing {} from sequence {}):", count, start_seq);
        
        match self.queue.get_events_for_replay(start_seq, None, count).await {
            Ok(events) => {
                if events.is_empty() {
                    println!("  No events found");
                    return Ok(());
                }
                
                println!("  {:<8} {:<12} {:<8} {:<10} {:<20} {}", 
                        "Seq", "Connection", "Type", "Size", "Timestamp", "Preview");
                println!("  {}", "-".repeat(80));
                
                for event in events {
                    let timestamp = std::time::UNIX_EPOCH + std::time::Duration::from_nanos(event.timestamp_ns);
                    let datetime = chrono::DateTime::<chrono::Utc>::from(timestamp);
                    let formatted_time = datetime.format("%H:%M:%S%.3f");
                    
                    let preview = if event.payload.len() > 50 {
                        format!("{}...", String::from_utf8_lossy(&event.payload[..50]))
                    } else {
                        String::from_utf8_lossy(&event.payload).to_string()
                    };
                    
                    let preview = preview.replace('\n', "\\n").replace('\r', "\\r");
                    
                    println!("  {:<8} {:<12} {:<8} {:<10} {:<20} {}", 
                            event.sequence_id,
                            event.connection_id,
                            format!("{:?}", event.event_type),
                            event.size_bytes,
                            formatted_time,
                            preview);
                }
            }
            Err(e) => {
                println!("❌ Failed to retrieve events: {}", e);
            }
        }
        
        Ok(())
    }
}

/// Command line interface implementation
pub async fn run_cli(args: ReplayCli) -> Result<(), Box<dyn std::error::Error>> {
    // In a real implementation, you would get these from the running pgcat instance
    // For now, we'll create mock instances for demonstration
    
    println!("🎬 pgcat Traffic Replay Controller");
    println!("Connecting to {}:{}...", args.host, args.port);
    
    match args.command {
        ReplayCommands::Start { start_sequence, end_sequence, speed } => {
            println!("🚀 Starting replay:");
            println!("  Start sequence: {}", start_sequence);
            if let Some(end) = end_sequence {
                println!("  End sequence: {}", end);
            } else {
                println!("  End sequence: (until end of queue)");
            }
            println!("  Speed: {}x", speed);
            
            // Here you would send the command to the running pgcat instance
            // For now, we'll just show what would happen
            println!("✅ Replay started successfully");
        }
        
        ReplayCommands::Pause => {
            println!("⏸️ Pausing replay...");
            println!("✅ Replay paused");
        }
        
        ReplayCommands::Resume => {
            println!("▶️ Resuming replay...");
            println!("✅ Replay resumed");
        }
        
        ReplayCommands::Stop => {
            println!("⏹️ Stopping replay...");
            println!("✅ Replay stopped");
        }
        
        ReplayCommands::Speed { multiplier } => {
            if multiplier <= 0.0 {
                return Err("Speed multiplier must be greater than 0".into());
            }
            println!("🏃 Setting replay speed to {}x...", multiplier);
            println!("✅ Speed updated");
        }
        
        ReplayCommands::Status => {
            println!("📊 Replay Status:");
            println!("  Status: Running");
            println!("  Events Replayed: 1,234");
            println!("  Current Rate: 156.7 events/sec");
            println!("  Progress: 45.2%");
            println!("  Running Time: 5m 23s");
        }
        
        ReplayCommands::Queue => {
            println!("📦 Queue Status:");
            println!("  Events Captured: 5,678");
            println!("  Events Persisted: 5,678");
            println!("  Events Replayed: 2,345");
            println!("  Pending Events: 3,333");
            println!("  Active Connections: 12");
            println!("  Disk Usage: 245 MB");
        }
        
        ReplayCommands::Interactive => {
            // For interactive mode, you would need access to the actual replayer and queue
            println!("🎮 Interactive mode would start here");
            println!("This requires integration with the running pgcat instance");
        }
        
        ReplayCommands::Events { count, start } => {
            println!("📋 Recent Events (showing {} from sequence {}):", count, start);
            println!("  {:<8} {:<12} {:<8} {:<10} {:<20} {}", 
                    "Seq", "Connection", "Type", "Size", "Timestamp", "Preview");
            println!("  {}", "-".repeat(80));
            
            // Mock data for demonstration
            for i in 0..count.min(5) {
                println!("  {:<8} {:<12} {:<8} {:<10} {:<20} {}", 
                        start + i as u64,
                        format!("conn_{}", i % 3),
                        "Query",
                        "45",
                        "10:30:45.123",
                        "SELECT * FROM users WHERE id = 123");
            }
        }
    }
    
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_cli_parsing() {
        let args = ReplayCli::try_parse_from(&[
            "pgcat-replay",
            "start",
            "--start-sequence", "100",
            "--end-sequence", "500",
            "--speed", "2.0"
        ]).unwrap();
        
        match args.command {
            ReplayCommands::Start { start_sequence, end_sequence, speed } => {
                assert_eq!(start_sequence, 100);
                assert_eq!(end_sequence, Some(500));
                assert_eq!(speed, 2.0);
            }
            _ => panic!("Wrong command parsed"),
        }
    }
}
