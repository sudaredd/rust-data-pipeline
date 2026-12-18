# Rust data pipeline: Kafka → Cassandra

A learning project for Java developers. Order events are published to **Kafka**, consumed, and
stored in **Cassandra**. The code has comments that compare each Rust idea to its Java equivalent.

```
producer ──► Kafka topic "orders" ──► consumer ──► Cassandra table shop.orders ──► query
```

## Prerequisites

| Tool | Why | Install |
|---|---|---|
| Rust (stable) | compiler + `cargo` | https://rustup.rs |
| Docker Desktop | runs Kafka and Cassandra | https://www.docker.com/products/docker-desktop |
| CMake + a C compiler | `rdkafka` builds the librdkafka C library | Mac: `xcode-select --install && brew install cmake` · Windows: Visual Studio Build Tools + CMake · Linux: `build-essential cmake` |

You'll need about 3 GB of free RAM for the containers.

## Run it

```bash
# 1. Start Kafka and Cassandra
docker compose up -d
docker compose ps          # wait until cassandra shows "(healthy)", about 1 minute

# 2. In terminal A: start the consumer (creates the Cassandra keyspace/table on first run)
cargo run --bin consumer

# 3. In terminal B: publish some orders
cargo run --bin producer -- 20

# 4. Read what was stored
cargo run --bin query

# Tests and lint
cargo test
cargo clippy

# Stop everything (add -v to delete the data)
docker compose down
```

The first `cargo build` takes a few minutes because it compiles librdkafka.

Configuration comes from environment variables. The defaults work with `docker-compose.yml`:

| Variable | Default |
|---|---|
| `KAFKA_BROKERS` | `localhost:9092` |
| `KAFKA_TOPIC` | `orders` |
| `KAFKA_GROUP` | `order-service` |
| `CASSANDRA_NODE` | `127.0.0.1:9042` |

## Project layout

| File | What it shows | Java equivalent |
|---|---|---|
| `Cargo.toml` | dependencies | `pom.xml` |
| `src/lib.rs` | module tree | packages in a `common` module |
| `src/config.rs` | struct, `impl`, `Option` | POJO + `System.getenv()` |
| `src/model.rs` | `derive` macros, `serde`, unit tests | record + Jackson + JUnit |
| `src/kafka.rs` | `Result`, `?`, `.context()` | `KafkaProducer` / `KafkaConsumer` |
| `src/cassandra.rs` | async/await, borrowing (`&self`) | DataStax `CqlSession` repository |
| `src/bin/producer.rs` | async `main`, loops, iterators | `public static void main` |
| `src/bin/consumer.rs` | `loop`, `tokio::select!`, `match`, `let ... else` | poll loop + shutdown hook |
| `src/bin/query.rs` | reading rows into structs | `ResultSet` mapping |

## Exercises (roughly easiest first)

1. **Add a field.** Add `status: String` to `Order`. Update the table in `cassandra.rs` and the
   producer. Watch which places the compiler makes you fix.
2. **Find by customer.** Add `OrderRepository::find_by_customer(&self, customer: &str)`. Hint: Cassandra
   needs a secondary index or a second table keyed by customer. Try the second table
   (`orders_by_customer`), which is the idiomatic Cassandra approach.
3. **Custom error type.** Replace `anyhow` in `cassandra.rs` with your own `enum RepoError` using
   the `thiserror` crate. Compare this to a custom checked-exception hierarchy.
4. **Dead-letter topic.** When JSON parsing fails in the consumer, publish the raw bytes to an
   `orders-dlq` topic instead of only logging.
5. **Concurrency.** Make the consumer save orders concurrently with `tokio::spawn`, while still
   committing offsets safely. Think about why the borrow checker objects, then look up `Arc`.
6. **Retry on startup.** Cassandra takes about a minute to start. Make `OrderRepository::connect` retry
   with backoff instead of failing.
7. **REST API.** Add an `axum` binary exposing `GET /orders` and `POST /orders` (POST publishes to Kafka).
   This is the Spring Boot `@RestController` equivalent.
