#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold/src/ack.rs"]
mod ack;
#[path = "../../../rust/crates/fold/src/admission_bounds.rs"]
mod admission_bounds;
#[path = "../../../rust/crates/fold/src/cover.rs"]
mod cover;
#[path = "../../../rust/crates/fold/src/ready.rs"]
mod ready;

#[path = "../../../rust/crates/fold/src/cursor_decision.rs"]
mod cursor_decision;
#[path = "../../../rust/crates/fold/src/intake.rs"]
mod intake;
#[path = "../../../rust/crates/fold/src/select.rs"]
mod select;
mod laws;
mod projections;



extern crate self as rtdb_format;

mod catalog {
    pub use crate::publication_identity::same_publication_digest;
}

#[path = "../../../rust/crates/replication/src/catalog_cut.rs"]
mod catalog_cut_boundary;

#[path = "../../../rust/crates/format/src/publication_identity.rs"]
mod publication_identity;

#[path = "../../../rust/crates/replication/src/replay_floor.rs"]
mod replay_floor_boundary;

#[path = "../../../rust/crates/replication/src/replay_progress.rs"]
mod applied_record_progress;

#[path = "../../../rust/crates/replication/src/recovery_promotion.rs"]
mod recovery_promotion;

#[path = "../../../rust/crates/replication/src/readback_identity.rs"]
mod readback_identity_boundary;

#[path = "../../../rust/crates/db/src/journal/replay_order.rs"]
mod replay_order;

#[path = "../../../rust/crates/tx/src/transact/checkpoint_input.rs"]
mod checkpoint_input;

mod snapshot_publication;

mod offset_coverage;

mod applied_watermark;

mod writer_recovery;

mod transaction_completion;

mod journal_checkpoint;

mod journal_pages;

fn main() {}
