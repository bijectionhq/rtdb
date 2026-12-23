#![forbid(unsafe_code)]
#![recursion_limit = "256"]
//! Messages and error/transaction codecs for the native database and deployment administration APIs.

pub mod grpc;
pub mod transact;

pub mod capability_names;
pub mod errors;
