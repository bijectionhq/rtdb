#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod auth;
mod config;
mod drain_gate;
mod execute;
mod actions;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod flight_step;
pub mod ingest;
mod upload;
mod messages;
mod metadata;
mod protocol;
mod server;
pub mod service;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod service_step;
pub mod sessions;
mod state;
mod ticket;
pub mod errors;

pub use config::{
    AnalyticalEndpointRouter, AnalyticalMode, CUT_HEADER, FORWARDED_PEER_HEADER,
    FlightPeerVerifier, FlightPorts, FlightTransport, READ_FILTER_HEADER, StaticAnalyticalRouter,
    VALID_AT_HEADER, VALID_FROM_HEADER, VALID_TO_HEADER,
};
pub use ingest::IngestMode;
pub use server::{ServerDriver, ServerHandle};
pub use sessions::FlightSessionKeyring;
pub use ticket::{
    IidRange, MAX_READ_FILTER_ENTRIES, PartitionSlice, parse_cut_header,
    parse_read_filter_header, parse_valid_at_header, parse_valid_from_header,
    parse_valid_to_header,
};


