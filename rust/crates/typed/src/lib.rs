//! Passive typed tables and cut-pinned query execution.

#![forbid(unsafe_code)]

pub mod algebra;
pub mod bound;
pub mod duty;
pub mod errors;
pub mod index_projection;
mod expiry;
pub mod filter;
pub mod model;
pub mod maintained;
pub mod optimizer;
pub mod owner_counter;
pub mod place_census;
pub mod planning;
mod primary_order;
pub mod procedure;
pub mod query;
pub mod seek;
pub mod text;
pub mod temporal_join;
pub mod series_buckets;
pub mod series_frames;
pub mod series_resample;
pub mod read;
pub mod recorded_answer;
pub mod erase;
pub mod fence;
pub mod generation_floor;
pub mod judge;
pub mod submit;
pub mod summary_witness;
pub mod interest;
pub mod instant;
pub mod reservation;
pub mod workspace;

pub mod purge;
pub mod changes;
pub mod count_contributors;

impl instant::Sample {
    /// Each attachment independently closes the whole sample, including at historical cuts.
    pub fn is_erased(&self, mut closed: impl FnMut(&rtdb_value::unit_digest::UnitDigest) -> bool) -> bool {
        self.units.iter().any(|unit| closed(&rtdb_value::unit_digest::UnitDigest::of(unit)))
    }
}

/// Records with optional fields that require a self-describing checkpoint representation.
pub mod checkpoint {
    use crate::{
        changes::{ChangeCursor, lanes::LaneProgress},
        model::Defined,
        submit::{Recorded, reaction::{AdmittedInterest, ReactionAddress}},
    };

    #[derive(serde::Serialize, serde::Deserialize)]
    pub struct Catalog {
        pub definitions: Vec<Defined>,
        pub enrollments: Vec<AdmittedInterest>,
        pub progress: Vec<(ReactionAddress, LaneProgress<ChangeCursor>)>,
    }

    impl Catalog {
        pub fn encode(&self) -> serde_json::Result<Vec<u8>> { serde_json::to_vec(self) }
        pub fn decode(bytes: &[u8]) -> serde_json::Result<Self> { serde_json::from_slice(bytes) }
    }

    impl Recorded {
        pub fn checkpoint_bytes(&self) -> serde_json::Result<Vec<u8>> { serde_json::to_vec(self) }
        pub fn from_checkpoint_bytes(bytes: &[u8]) -> serde_json::Result<Self> { serde_json::from_slice(bytes) }
    }
}
