#![feature(proc_macro_hygiene)]

// A derived codec names its traits through the crate that owns them.
extern crate self as rtdb_history;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/framing.rs"]
pub mod framing;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/codec.rs"]
pub mod codec;

#[path = "../../../rust/crates/format/src/vector_index_spec/stored.rs"]
pub mod vector_declaration;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/staged_payload/stored.rs"]
pub mod payload_custody;
#[path = "../../../rust/crates/reclaim-ledger/src/seal_archive/stored.rs"]
pub mod seal_index;
#[path = "../../../rust/crates/lineage/src/lineage/fork_retention/stored.rs"]
pub mod edge_page;
#[path = "../../../rust/crates/lineage/src/lineage/stored.rs"]
pub mod birth_root;
#[path = "../../../rust/crates/lineage/src/lineage_secrets/stored.rs"]
pub mod family_birth;
#[path = "../../../rust/crates/typed/src/submit/wakeup_lane/layout/stored.rs"]
pub mod layout_witness;
#[path = "../../../rust/crates/typed/src/submit/wakeup_lane/layout/visibility.rs"]
mod layout_visibility;
#[path = "../../../rust/crates/typed/src/reservation/stored.rs"]
pub mod conflict_header;
#[path = "../../../rust/crates/typed/src/place_census/stored.rs"]
pub mod census_cursor;
#[path = "../../../rust/crates/typed/src/text/stored.rs"]
pub mod posting_suffix;
#[path = "../../../rust/crates/history/src/frame_header/decision_kind.rs"]
pub mod decision_kind;
pub mod frame_header { pub use crate::decision_kind::DecisionKind; }
#[path = "../../../rust/crates/typed-memory/src/durable/stored.rs"]
pub mod durable_headers;
#[path = "../../../rust/crates/typed-memory/src/memory/family/stored.rs"]
pub mod family_cursor;
#[path = "../../../rust/crates/adapter-server/src/data/service/family_subjects/cursor/stored.rs"]
pub mod member_cursor;
#[path = "../../../rust/crates/index/src/read_token/stored.rs"]
pub mod answer_handle;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/stored.rs"]
pub mod cold_root;
#[path = "../../../rust/crates/history/src/merkle/stored.rs"]
pub mod tree_records;
#[path = "../../../rust/crates/history/src/row_deadline/stored.rs"]
pub mod restored_arming;
#[path = "../../../rust/crates/log/src/terminal_memo/stored.rs"]
pub mod terminal_memo;
#[path = "../../../rust/crates/value/src/key_id/generation.rs"]
pub mod generation_unit;
#[path = "../../../rust/crates/typed/src/generation_floor/stored.rs"]
pub mod lease_header;
#[path = "../../../rust/crates/typed/src/bound/timeline/stored.rs"]
pub mod timeline_entries;
#[path = "../../../rust/crates/typed/src/erase/binding/stored.rs"]
pub mod binding_unit;
#[path = "../../../rust/crates/typed/src/submit/stored.rs"]
pub mod stage_expiry;
#[path = "../../../rust/crates/keys/src/family_head/stored.rs"]
pub mod family_header;
#[path = "../../../rust/crates/keys/src/keyrings/keyring/successor_fields.rs"]
pub mod successor_fields;
#[path = "../../../rust/crates/session/src/portable/stored.rs"]
pub mod portable_header;
#[path = "../../../rust/crates/format/src/cow_page/stored.rs"]
pub mod page_reference;
#[path = "../../../rust/crates/unit-store/src/ephemeral/stored.rs"]
pub mod witness_fence;
#[path = "../../../rust/crates/reclaim-ledger/src/receipt_seals/stored.rs"]
pub mod restore_pointer;
#[path = "../../../rust/crates/unit-store/src/crypt/tokens/stored.rs"]
pub mod token_payloads;

pub mod samples;
mod laws;

fn main() {}
