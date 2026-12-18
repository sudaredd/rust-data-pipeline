//! Publishes sample orders to Kafka.
//!
//! Run: `cargo run --bin producer -- 20`   (the number of orders; default 10)

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use rust_data_pipeline::config::Config;
use rust_data_pipeline::kafka;
use rust_data_pipeline::model::Order;

const CUSTOMERS: [&str; 4] = ["alice", "bob", "carol", "dave"];

// `#[tokio::main]` starts the async runtime, a bit like booting an executor before `main` runs.
#[tokio::main]
async fn main() -> Result<()> {
    let cfg = Config::from_env();

    // `std::env::args()` is an iterator; `.nth(1)` is the first real argument.
    let count: i64 = std::env::args()
        .nth(1)
        .map(|s| s.parse())
        .transpose()? // Option<Result<..>> -> Result<Option<..>>, then `?`
        .unwrap_or(10);

    let producer = kafka::create_producer(&cfg)?;
    let now_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;

    for i in 0..count {
        let order = Order {
            id: now_ms + i, // unique enough for a demo
            customer: CUSTOMERS[(i as usize) % CUSTOMERS.len()].to_string(),
            amount: 10.0 + (i as f64) * 2.5,
            created_at: now_ms,
        };
        kafka::publish_order(&producer, &cfg.kafka_topic, &order).await?;
        println!("published order {} for {} (${:.2})", order.id, order.customer, order.amount);
    }

    println!("done: {count} orders sent to topic '{}'", cfg.kafka_topic);
    Ok(())
}
