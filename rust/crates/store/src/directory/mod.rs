//! Terminal register records and the log-ended check, until the lifecycle cutover retires them into `Standing`.

pub mod registers;
pub mod log_ended;

pub use registers::Registers;
