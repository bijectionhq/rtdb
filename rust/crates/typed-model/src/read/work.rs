/// The access path selected by the typed reader at the admitted cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessPath {
    NoAccess,
    PartitionSeek,
    PrimaryKeySeek,
    OrderedIndexSeek,
    UnitsSeek,
    WholeTable,
    Text,
    VectorExact,
    VectorApproximate,
    Spatial,
    Fuse,
    Total,
}

/// Evaluator that produced this query's answer, independent of proposed plans and wire encoding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Executor {
    TypedPages,
    IndexOnlyCount,
    IndexOnlyRows,
    LateMaterialize,
    PrimaryColumnar,
    PrimaryArrowFilter,
    StrictScan,
}

/// Why a ranking that allowed approximation was answered exactly. The reader that declined the approximate path names it,
/// so a new reason must be added here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ExactFallback {
    /// The reader's labels filter versions inside a place, where a router could count versions it may not see.
    ReaderScope,
    /// No router is active at any admitted place.
    NoActiveRouter,
}

/// What a client requires of a server that it asks for a read under [`AnswerWitness::Unasked`].
pub const UNWITNESSED_READ_FEATURE: &str = "typed.unwitnessed-read";
