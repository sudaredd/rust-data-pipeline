//! Cassandra access with the `scylla` driver (works with Apache Cassandra and ScyllaDB).
//!
//! Java analogy: a repository class wrapping a DataStax `CqlSession` and a `PreparedStatement`.

use anyhow::{Context, Result};
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::statement::prepared::PreparedStatement;

use crate::model::Order;

const KEYSPACE: &str = "shop";

/// A struct owns its fields. No `null`: once built, `session` and `insert` are always valid.
pub struct OrderRepository {
    session: Session,
    insert: PreparedStatement,
}

impl OrderRepository {
    /// Connect, create the schema if needed, and prepare the insert statement.
    pub async fn connect(node: &str) -> Result<Self> {
        let session = SessionBuilder::new()
            .known_node(node)
            .build()
            .await
            .with_context(|| format!("cannot connect to Cassandra at {node}"))?;

        // `&[]` = no bind values. `_unpaged` = fine for statements that return no/few rows.
        session
            .query_unpaged(
                format!(
                    "CREATE KEYSPACE IF NOT EXISTS {KEYSPACE} WITH replication = \
                     {{'class': 'SimpleStrategy', 'replication_factor': 1}}"
                ),
                &[],
            )
            .await?;

        session
            .query_unpaged(
                format!(
                    "CREATE TABLE IF NOT EXISTS {KEYSPACE}.orders ( \
                        id bigint PRIMARY KEY, \
                        customer text, \
                        amount double, \
                        created_at bigint)"
                ),
                &[],
            )
            .await?;

        let insert = session
            .prepare(format!(
                "INSERT INTO {KEYSPACE}.orders (id, customer, amount, created_at) VALUES (?, ?, ?, ?)"
            ))
            .await?;

        Ok(Self { session, insert })
    }

    /// `&self` = this method only borrows the repository (it doesn't consume it).
    pub async fn save(&self, order: &Order) -> Result<()> {
        // `Order` derives `SerializeRow`, so its fields bind to the `?` markers by column name.
        self.session
            .execute_unpaged(&self.insert, order)
            .await
            .with_context(|| format!("failed to save order {}", order.id))?;
        Ok(())
    }

    pub async fn find_all(&self, limit: i32) -> Result<Vec<Order>> {
        let result = self
            .session
            .query_unpaged(
                format!("SELECT id, customer, amount, created_at FROM {KEYSPACE}.orders LIMIT ?"),
                (limit,), // a one-element tuple needs the trailing comma
            )
            .await?
            .into_rows_result()?;

        // `rows::<Order>()` deserializes each row into an Order (thanks to `DeserializeRow`).
        // `collect::<Result<Vec<_>, _>>()` stops at the first bad row, like a stream that throws.
        let orders = result.rows::<Order>()?.collect::<Result<Vec<_>, _>>()?;
        Ok(orders)
    }
}
