//! Pure Foundation decoders and exact value-admission primitives (Pass F §1.4, §1.5, §3.2, §3.3,
//! D4, M11, M12, M13, M14, M15, M16, and binding Amendment 9).
//!
//! Holds no I/O handle, no runtime, no ambient clock, and no process-global decode state.

pub mod admit;
pub mod avro;
pub mod decoder;
pub mod env;
pub mod json;
pub mod primitive;
pub mod protobuf;
pub mod refusal;
pub mod timestamp;
pub mod errors;

pub use decoder::{DecodedRow, Decoder, RawRecord, RecordOrigin, ResolvedSchema};
pub use env::DecodeContext;
pub use refusal::{DecodeError, Refusal};
pub use timestamp::TimestampFormat;
