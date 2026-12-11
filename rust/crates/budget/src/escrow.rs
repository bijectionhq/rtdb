//! Escrowed bounds (SHARD-v2 R59): one logical bound held as per-owner leased blocks of a parent, in committed rows.
//!
//! The owner's rule: a limit is an absolute threshold, never a static share. Every bound, a declared total's and a runtime bound
//! such as the database quota `U` alike, is one mechanism: [`bound`], the parent row and each owner's block row, moved only by the
//! commit judge, in a client's commit or in the shard runtime's system `Xact`.

pub mod bound;
pub mod tenure;
