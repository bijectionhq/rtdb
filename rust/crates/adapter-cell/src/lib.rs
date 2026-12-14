#![recursion_limit = "256"]
#![forbid(unsafe_code)]

//! The cell's adapter routes: heads, feeds and sealed reads, the pool lifecycle, and row dues.

pub mod heads;
pub mod lifecycle;
pub mod row_due;

#[cfg(any(test, feature = "test-fixtures"))]
pub mod test_support;
