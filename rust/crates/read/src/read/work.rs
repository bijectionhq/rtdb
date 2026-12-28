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

pub use rtdb_typed_plan::ExactFallback;

/// What a client requires of a server that it asks for a read under [`AnswerWitness::Unasked`].
pub const UNWITNESSED_READ_FEATURE: &str = "typed.unwitnessed-read";
