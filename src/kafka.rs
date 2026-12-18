//! Kafka producer and consumer helpers built on `rdkafka`.
//!
//! The config keys are exactly the same as in Java's `kafka-clients`
//! (`bootstrap.servers`, `group.id`, `enable.auto.commit`, ...), because both sit on
//! the same protocol. rdkafka wraps the C library librdkafka.

use std::time::Duration;

use anyhow::{Context, Result};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};

use crate::config::Config;
use crate::model::Order;

/// Java: `new KafkaProducer<String, String>(props)`.
pub fn create_producer(cfg: &Config) -> Result<FutureProducer> {
    ClientConfig::new()
        .set("bootstrap.servers", &cfg.kafka_brokers)
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("message.timeout.ms", "5000")
        .create()
        // `.context()` wraps the error with a message, like `throw new RuntimeException("...", e)`.
        .context("failed to create Kafka producer")
}

/// Serialize an order to JSON and publish it. Returns once the broker has acknowledged it,
/// like `producer.send(record).get()` in Java.
pub async fn publish_order(producer: &FutureProducer, topic: &str, order: &Order) -> Result<()> {
    let payload = serde_json::to_string(order)?; // `?` = "if this failed, return the error now"
    let key = order.key();

    let record = FutureRecord::to(topic).key(&key).payload(&payload);

    producer
        .send(record, Duration::from_secs(5))
        .await
        // On failure rdkafka hands back (error, original message). We keep only the error.
        .map_err(|(err, _msg)| err)
        .with_context(|| format!("failed to publish order {}", order.id))?;
    Ok(())
}

/// Java: `new KafkaConsumer<>(props); consumer.subscribe(List.of(topic));`
///
/// Auto-commit is OFF: the consumer commits only after the order has been stored
/// (at-least-once delivery), like calling `commitSync()` yourself in Java.
pub fn create_consumer(cfg: &Config) -> Result<StreamConsumer> {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &cfg.kafka_brokers)
        .set("group.id", &cfg.kafka_group)
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .context("failed to create Kafka consumer")?;

    consumer
        .subscribe(&[cfg.kafka_topic.as_str()])
        .context("failed to subscribe")?;
    Ok(consumer)
}
