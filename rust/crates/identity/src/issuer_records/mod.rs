//! Durable records shared by cell administration and certificate issuance.

pub mod accounts;
mod errors;
mod pool_domain;

pub use pool_domain::{MediaNames, PoolDomainRecord, StorageBinding};
