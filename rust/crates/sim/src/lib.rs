//! Lean deterministic simulation test harness (`sim_tree`) decoupled from HTTP/gRPC/FlightSQL
//! server stacks (`rtdb-adapter-server`, `rtdb-flight-sql`, `rtdb-grpc`, `rtdb-native-api`,
//! `rtdb-pgwire`, `arrow-flight`).
//!
//! No production binary (`rtdb-cli`, `rtdb-ffi`) may link this crate.
#![forbid(unsafe_code)]
