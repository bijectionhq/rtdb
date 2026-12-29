#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-registers/src/standing/life_step.rs"]
mod life_step;
#[path = "../../../rust/crates/cell-registers/src/records/database_standing_step.rs"]
mod database_standing_step;
#[path = "../../../rust/crates/cell-registers/src/records/pending_move_step.rs"]
mod pending_move_step;
#[path = "../../../rust/crates/cell-registers/src/records/last_restore_step.rs"]
mod last_restore_step;
#[path = "../../../rust/crates/cell-registers/src/records/retained_history_step.rs"]
mod retained_history_step;

mod laws;

fn main() {}
