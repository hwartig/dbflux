#![allow(clippy::result_large_err)]
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing
    )
)]

mod client;
mod connection;
pub mod dialect;
pub mod driver;
mod error_formatter;
mod executor;
mod introspection;
pub mod types;

pub use dialect::AthenaDialect;
pub use driver::{ATHENA_FORM, ATHENA_METADATA, AthenaDriver};
