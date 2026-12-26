#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/installer/installer_step.rs"]
mod installer_step;
#[path = "../../../rust/crates/cell/src/peer/peer_step.rs"]
mod peer_step;
#[path = "../../../rust/crates/cell/src/control/fence_recovery/fence_recovery_step.rs"]
mod fence_recovery_step;
#[path = "../../../rust/crates/cell/src/disposal/disposal_step.rs"]
mod disposal_step;
#[path = "../../../rust/crates/cell-records/src/records/founder_authority/founder_authority_step.rs"]
mod founder_authority_step;
#[path = "../../../rust/crates/unit-store/src/retirement/retirement_step.rs"]
mod retirement_step;

mod laws;

fn main() {}
