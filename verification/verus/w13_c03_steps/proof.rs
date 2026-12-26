#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/catalog/src/publish/publish_step.rs"]
mod publish_step;
#[path = "../../../rust/crates/catalog/src/unit_filter/unit_filter_step.rs"]
mod unit_filter_step;
#[path = "../../../rust/crates/catalog/src/pressure/pressure_step.rs"]
mod pressure_step;
#[path = "../../../rust/crates/blob/src/object/object_step.rs"]
mod object_step;
#[path = "../../../rust/crates/blob/src/io_region/io_region_step.rs"]
mod io_region_step;
#[path = "../../../rust/crates/fold-core/src/temporal/temporal_step.rs"]
mod temporal_step;

mod laws;

fn main() {}
