//! Reads stored orders back from Cassandra.
//!
//! Run: `cargo run --bin query`

use anyhow::Result;
use rust_data_pipeline::cassandra::OrderRepository;
use rust_data_pipeline::config::Config;

#[tokio::main]
async fn main() -> Result<()> {
    let cfg = Config::from_env();

    let repo = OrderRepository::connect(&cfg.cassandra_node).await?;
    let orders = repo.find_all(20).await?;
    println!("{} order(s) in Cassandra (showing up to 20):", orders.len());
    for o in &orders {
        println!("  {:>15}  {:<6} ${:>8.2}", o.id, o.customer, o.amount);
    }
    Ok(())
}
