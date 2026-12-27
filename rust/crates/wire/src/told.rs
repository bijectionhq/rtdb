//! What a message says, for the messages where a slip destroys something: what an order may end, which cut it names,
//! which generation is closed.
//!
//! The generated structs give a field that was left out as zero, as empty or as absent. Here each message has a form of our
//! own with the same fields, one writer and one reader, and [`field`] is the one place that refuses a field for what it
//! lacks. The code that holds the generated structs only carries the fields, by name. `verification/verus/told` proves that
//! what was written is what is read, and that a form without a field that matters is read as nothing.

pub mod cut;
pub mod disposal;
pub mod holds;
pub mod reach;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod table;
pub mod unit;

pub use rtdb_value::needed as field;
