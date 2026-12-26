#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/typed/publication/publication_step.rs"]
mod publication_step;
#[path = "../../../rust/crates/fold-persisted/src/history/staging/objects_step.rs"]
mod objects_step;
#[path = "../../../rust/crates/format/src/basis_step.rs"]
mod basis_step;
#[path = "../../../rust/crates/typed/src/procedure_step.rs"]
mod procedure_step;
#[path = "../../../rust/crates/value/src/calendar/calendar_step.rs"]
pub(crate) mod calendar_step;
mod calendar {
    pub(crate) use crate::calendar_step;
}
#[path = "../../../rust/crates/value/src/instant_text/iso_step.rs"]
mod iso_step;
#[path = "../../../rust/crates/log/src/parked_root/rewind_step.rs"]
mod rewind_step;

mod laws;

fn main() {}
