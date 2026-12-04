//! Foundation errors, timestamps, allocation budgets and scalar helpers.

mod error;
mod allocation;
mod memory;
mod decimal_text;
mod float_text;
mod murmur3;
mod timestamp;
mod epoch_timestamp;

pub use error::{
    Anomaly, AnomalyCategory, AnomalyKind, ERASE_FAMILY_FORBIDDEN, GONE, HISTORY_WINDOW, INVALID_PREDICATE, KEY_EXPIRED, NOT_ERASABLE, NOT_HELD, OverloadCause,
    PIN_CONFLICT, PIN_OUT_OF_WINDOW, Result, SUSPENDED, UNKNOWN_TABLE, ADAPTER_FENCED, WRITER_QUARANTINED,
};
pub use allocation::AllocationScope;
pub use memory::{MemoryBudget, MemoryReservation};
pub use decimal_text::{DecimalSpelling, decimal_digit, decimal_spelling, decimal_text_scale, hexadecimal_digit};
pub use float_text::{java_f32_text, java_f64_text, write_java_float};
pub use murmur3::murmur3_32;
pub use timestamp::Timestamp;
