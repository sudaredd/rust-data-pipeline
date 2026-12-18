//! The domain model.
//!
//! Java analogy: a `record Order(long id, String customer, double amount, long createdAt)`
//! annotated with Jackson (`Serialize`/`Deserialize`) and a Cassandra object mapper
//! (`DeserializeRow`/`SerializeRow`).

use serde::{Deserialize, Serialize};

#[derive(
    Debug,
    Clone,
    PartialEq,
    Serialize,
    Deserialize,
    scylla::DeserializeRow,
    scylla::SerializeRow,
)]
pub struct Order {
    pub id: i64,
    pub customer: String,
    pub amount: f64,
    /// Epoch milliseconds.
    pub created_at: i64,
}

impl Order {
    /// Kafka message key. Same id -> same Kafka partition -> ordering per order.
    pub fn key(&self) -> String {
        self.id.to_string()
    }
}

// Unit tests live next to the code. Run them with `cargo test` (like `mvn test`).
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_round_trip() {
        let order = Order {
            id: 7,
            customer: "alice".into(),
            amount: 19.99,
            created_at: 1_700_000_000_000,
        };
        let json = serde_json::to_string(&order).unwrap();
        let back: Order = serde_json::from_str(&json).unwrap();
        assert_eq!(order, back);
    }
}
