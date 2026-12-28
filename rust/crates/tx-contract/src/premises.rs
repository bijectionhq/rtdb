//! What a fresh decision of a request requires of the head it is decided over.

use {rtdb_storage_encoding::coord::Version, rtdb_value::timestamp::Timestamp, rtdb_domain::table_versions::VersionExpectation};

/// Whether a witness that a caller still holds stands at the head.
pub enum LiveWitness {
    Stable { expiry: Option<Timestamp> },
    /// `at` is the commit that invalidated the witness, or the judged cut where only the clock did.
    Invalidated { at: Version },
}

/// What a fresh decision of a typed submit requires of the head it is decided over. A retained receipt answers an
/// exact retry before any premise is checked, so a retry recovers its receipt after a premise lapsed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FreshPremises<'a> {
    /// The live speculative generation the decision must be made in.
    pub generation: Option<rtdb_storage_encoding::coord::SpeculativeGeneration>,
    /// The versions that the head the decision is made over must carry (spec/writer.allium `TableVersions`).
    pub versions: Option<&'a VersionExpectation>,
}

impl FreshPremises<'_> {
    /// No premise: every fresh decision is admitted.
    pub const NONE: Self = Self { generation: None, versions: None };
}
