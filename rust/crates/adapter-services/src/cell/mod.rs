//! The cell's adapter routes: heads, feeds and sealed reads, the pool lifecycle.

pub mod heads;
pub mod lifecycle;

#[cfg(test)]
pub mod test_support;

pub mod service;
