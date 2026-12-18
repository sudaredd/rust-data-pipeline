//! Consumes orders from Kafka and stores them in Cassandra.
//!
//! Run: `cargo run --bin consumer`   (stop with Ctrl+C)

use anyhow::Result;
use rdkafka::Message;
use rdkafka::consumer::{CommitMode, Consumer};
use rust_data_pipeline::cassandra::OrderRepository;
use rust_data_pipeline::config::Config;
use rust_data_pipeline::kafka;
use rust_data_pipeline::model::Order;

#[tokio::main]
async fn main() -> Result<()> {
    let cfg = Config::from_env();

    let repo = OrderRepository::connect(&cfg.cassandra_node).await?;
    println!("connected to Cassandra at {}", cfg.cassandra_node);

    let consumer = kafka::create_consumer(&cfg)?;
    println!("listening on topic '{}' (Ctrl+C to stop)...", cfg.kafka_topic);

    loop {
        // `tokio::select!` waits for whichever happens first: a message or Ctrl+C.
        // Java analogy: a poll loop with a shutdown hook calling `consumer.wakeup()`.
        let msg = tokio::select! {
            msg = consumer.recv() => msg?,
            _ = tokio::signal::ctrl_c() => {
                println!("shutting down");
                break;
            }
        };

        // `let ... else` = unwrap the Option or run the else block (which must leave the loop/fn).
        let Some(payload) = msg.payload() else {
            println!("skipping message with empty payload at offset {}", msg.offset());
            continue;
        };

        // A bad message shouldn't kill the consumer: log it and move on (no dead-letter topic here).
        let order: Order = match serde_json::from_slice(payload) {
            Ok(order) => order,
            Err(e) => {
                eprintln!("bad JSON at offset {}: {e}", msg.offset());
                consumer.commit_message(&msg, CommitMode::Async)?;
                continue;
            }
        };

        repo.save(&order).await?;

        // Commit only after storing: at-least-once delivery.
        consumer.commit_message(&msg, CommitMode::Async)?;
        println!(
            "stored order {} (partition {}, offset {})",
            order.id,
            msg.partition(),
            msg.offset()
        );
    }

    Ok(())
}
