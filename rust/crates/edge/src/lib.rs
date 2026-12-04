//! Module `edge` (IDEAL draft 4 §13): how a client and a peer reach the node that serves a database.
//!
//! `ingress` is the edge process's stateless layer-4 SNI splice, `front` the node's client front where client TLS
//! ends, and `relay` the node's end of the peer protocol. The node itself is behind `front::Holdings` and
//! `relay::NodeActs`, which the process implements.
#![recursion_limit = "256"]

pub mod front;
pub mod ingress;
pub mod relay;
