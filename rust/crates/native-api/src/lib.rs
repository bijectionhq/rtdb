#![recursion_limit = "256"]
//! Messages and error/transaction codecs for the native database and deployment administration APIs.

pub use rtdb_wire::{admin, error as error_v1, error_codec, gateway, session as session_v1, v1};

pub mod deployment;
pub mod grant_roots;

pub mod error;
pub mod grpc;
pub mod transact;

pub mod flight;

pub mod capability_names;
pub mod errors;
