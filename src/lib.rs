//! Library crate: shared code used by the binaries in `src/bin/`.
//!
//! Java analogy: this is like a `common` Maven module. Each `pub mod` is like a package,
//! and `pub` controls visibility (items are private by default, unlike Java's package-private).

pub mod cassandra;
pub mod config;
pub mod kafka;
pub mod model;
