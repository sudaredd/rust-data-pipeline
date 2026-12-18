//! Configuration read from environment variables, with sensible local defaults.
//!
//! Java analogy: a simple POJO filled from `System.getenv()`. No Spring needed.

use std::env;

/// `#[derive(Debug, Clone)]` auto-generates `toString()`-like and `clone()` implementations.
#[derive(Debug, Clone)]
pub struct Config {
    pub kafka_brokers: String,
    pub kafka_topic: String,
    pub kafka_group: String,
    pub cassandra_node: String,
}

impl Config {
    /// An associated function (like a Java `static` factory method).
    pub fn from_env() -> Self {
        Self {
            kafka_brokers: env_or("KAFKA_BROKERS", "localhost:9092"),
            kafka_topic: env_or("KAFKA_TOPIC", "orders"),
            kafka_group: env_or("KAFKA_GROUP", "order-service"),
            cassandra_node: env_or("CASSANDRA_NODE", "127.0.0.1:9042"),
        }
    }
}

/// Private helper (no `pub`), so only visible inside this module.
fn env_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}
