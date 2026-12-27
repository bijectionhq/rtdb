//! A guarded observation and its bounded history for a custodian of derived copies.
//! The caller retains release authority and keeps the [`SourceTip`] private.

pub use rtdb_history::archive::{Refusal, Relation, SourceTip};

/// Capture, closure and wire encoding under the source's release guard.
pub mod observation {
    pub use rtdb_typed_model::replication::Continuation;
    pub use rtdb_typed_model::replication::observation::{
        Advancement, CLOSURE_PAGE_UNITS, Captured, ClosureBasis, ClosurePage, Edit,
        MAX_WIRE_BYTES, Observation, PublicationSource, Record, Request, Turn, continues, decode, decode_record,
        encode, from_wire, relation, unit_id,
    };
}

/// Bounded releases and the cursor from which a reader resumes.
pub mod history {
    pub use rtdb_typed_model::replication::{Cursor, Refusal};
    pub use rtdb_typed_model::replication::history::{History, Loss, Resume, Step};
}

/// Correct a population and maintain its grouped reductions.
pub mod maintained {
    pub use rtdb_typed_model::operators::maintained::{Groups, Published, Reduction};
    pub use rtdb_typed_model::maintained::{Cell, Refusal};
    pub use rtdb_typed_model::replication::population::{Contribution, Error as CorrectionError, Image, Population};
}
