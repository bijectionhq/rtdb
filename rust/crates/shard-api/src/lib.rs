#![forbid(unsafe_code)]

//! The tonic gRPC service `rtdb.shard.v1.ShardPort` and its client (SHARD-v2 R4, §3): the calls a shard writer on one
//! machine, or a follower or feed on a pool node, makes on home on another.
//!
//! The service is [`ShardService`] over [`rtdb_writer::shard::HomeEndpoint`], which answers a repeated call as the first
//! was answered. The client is [`GrpcHome`], a [`rtdb_writer::shard::HomeSide`] over a [`Dial`]ed channel; behind
//! [`rtdb_writer::shard::Resending`] it is the home of an [`rtdb_writer::shard::OwnLogPort`] on a shard's node
//! ([`remote_home`]), and behind [`rtdb_writer::shard::RemoteShardPort`] the port of a follower. A database of one
//! shard runs none of it: nothing here is constructed, and nothing listens.
//!
//! A node serves a connection only to a peer of its own database's pool: the host maps the peer's certificate to a
//! [`CallerRole`] and hands the connection to [`serve_connection`] with it. A follower may read and ask for a Mark; only
//! a shard writer may grant, report and read its mail, and only for its own shard.

pub mod client;
pub mod codec;
pub mod errors;
pub mod paths;
pub mod service;
mod wire;
#[cfg(test)]
mod tests;

pub use client::{Dial, Duplex, GrpcHome, Link, remote_home};
pub use rtdb_format::log_record::shard::ShardId;
pub use service::{CallerRole, ShardService, serve_connection};
