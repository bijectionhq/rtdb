//! The cell's adapter routes: heads, feeds and sealed reads, the pool lifecycle, and row dues.

pub mod heads;
pub mod lifecycle;
pub mod row_due;

#[cfg(test)]
pub mod test_support;

pub mod service;
