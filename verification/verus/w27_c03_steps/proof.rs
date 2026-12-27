#![feature(proc_macro_hygiene)]

extern crate self as rtdb_columnar;
extern crate self as rtdb_effects;

#[path = "../../../rust/crates/blob/src/namespace_step.rs"]
mod namespace_step;

#[path = "../../../rust/crates/geometry/src/bounds_generated.rs"]
mod bounds_generated;
pub const TOLERANCE: f64 = 1e-10;
const _: () = assert!(TOLERANCE.to_bits() == bounds_generated::GEOMETRY_TOLERANCE_DEGREES.to_bits());
#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/boxes.rs"]
mod boxes;
#[path = "../../../rust/crates/geometry/src/predicates/places.rs"]
mod places;
mod predicates { pub use crate::places::Classification; }
#[path = "../../../rust/crates/geometry/src/predicates/collection_step.rs"]
mod collection_step;

#[path = "../../../rust/crates/effects/src/actor/exclusive.rs"]
pub mod exclusive;
pub mod actor { pub use crate::exclusive; }
#[path = "../../../rust/crates/telemetry/src/metric_export/stepping.rs"]
mod stepping;

#[path = "../../../rust/crates/columnar/src/builders/bit_run.rs"]
pub mod bit_run;
pub mod builders { pub use crate::bit_run; }
#[path = "../../../rust/crates/columnar/src/page.rs"]
pub mod page;
#[path = "../../../rust/crates/typed-model/src/submit/columnar/live_items.rs"]
mod live_items;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;
#[path = "../../../rust/crates/scalar/src/nearest_integer.rs"]
pub mod nearest_integer;
#[path = "../../../rust/crates/scalar/src/whole_float.rs"]
mod whole_float;

mod laws;

fn main() {}
