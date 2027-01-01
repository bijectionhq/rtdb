//! Funded Arrow Flight carriage shared by Flight SQL and the native service.

pub mod arrow;
mod decode;
mod reply;

pub use reply::{FlightAnswer, flight_response};

pub fn arrow_error(error: impl std::fmt::Display) -> tonic::Status { tonic::Status::invalid_argument(error.to_string()) }

pub fn unsupported() -> tonic::Status { tonic::Status::unimplemented("Flight operation is not supported") }
