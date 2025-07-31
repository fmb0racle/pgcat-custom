pub mod admin;
pub mod auth_passthrough;
pub mod client;
pub mod cmd_args;
pub mod config;
pub mod constants;
pub mod dns_cache;
pub mod enhanced_mirrors;
pub mod errors;
pub mod high_performance_queue;
pub mod logger;
pub mod messages;
pub mod message_ordering;
pub mod mirrors;
pub mod plugins;
pub mod pool;
pub mod prometheus;
pub mod query_router;
pub mod scram;
pub mod server;
pub mod sharding;
pub mod stats;
pub mod tls;

// Enhanced persistent mirroring modules
pub mod persistent_traffic_queue;
pub mod persistent_traffic_queue_enhanced;
pub mod replay_errors;
pub mod traffic_replayer;
pub mod traffic_replayer_enhanced;
pub mod traffic_replayer_simple;
pub mod traffic_recorder_manager;
pub mod enhanced_mirrors_with_persistence;
pub mod enhanced_mirrors_performance;  // REAL Performance Optimizations
pub mod replay_cli;

/// Format chrono::Duration to be more human-friendly.
///
/// # Arguments
///
/// * `duration` - A duration of time
pub fn format_duration(duration: &chrono::Duration) -> String {
    let milliseconds = format!("{:0>3}", duration.num_milliseconds() % 1000);

    let seconds = format!("{:0>2}", duration.num_seconds() % 60);

    let minutes = format!("{:0>2}", duration.num_minutes() % 60);

    let hours = format!("{:0>2}", duration.num_hours() % 24);

    let days = duration.num_days().to_string();

    format!(
        "{}d {}:{}:{}.{}",
        days, hours, minutes, seconds, milliseconds
    )
}
