//! The registered source and composed image of a loss successor.

use std::collections::BTreeSet;

use rtdb_fold_persisted::head::HeadState;
use rtdb_value::coord::Version;
use uuid::Uuid;

/// A declared loss of the home of a database of shards, as the shard runtime composes its successor `D′` (SHARD-v2 R60 §2 H1–H5, §6
/// RV2, seam S5): the lost database's log, whose sibling owner databases the procedure seats, its newest durable checkpoint, the
/// root of roots that checkpoint names, installed in the reader core the hook is asked on, at log position `at` with top-page digest
/// `root` and version frontier `frontier` (`f_H`), and `child`, the successor's database.
#[derive(Clone)]
pub struct LostHome {
    pub log: rtdb_log::DatabaseLog,
    pub durable: logkeeper_contract::Checkpoint,
    pub at: u64,
    pub root: [u8; 32],
    pub frontier: Version,
    pub child: Uuid,
}

/// `D′`'s birth as the shard runtime composed it (SHARD-v2 R60 §2 H2–H5, R60 P1 §4, u = C), which [`crate::Forks::fork_lost`] writes
/// as `D′`'s own root, cut `DeclaredLoss`:
///
/// - `composed`: the root of roots `D′` is born on (the lost checkpoint's), the cut `C` and its time, the head composed from home's
///   durable image and every owner's root at `C` with no shard root, its line starting at `first` and the lost database's cursor
///   holds at or below `C` carried, and every owner database it references before its catalog is durable (§6);
/// - `first`: `F′` (RV2), above the lost head's version ceiling and every version a surviving stream holds;
/// - `retired`: every database a `Prepare` of the lost database created (H5), recorded for disposal once `D′` materialized its
///   ancestry and every carried hold passed `C` or lapsed;
/// - `predecessors`: the databases whose roots `D′`'s files are inherited from, home's and each listing's, each of whose K11
///   completions `D′`'s re-purge reads before it serves (RE5(b)).
pub struct ComposedSuccessor {
    pub composed: crate::ComposedChild,
    pub first: Version,
    pub retired: BTreeSet<Uuid>,
    pub predecessors: BTreeSet<Uuid>,
    pub sources: SuccessorSources,
}

/// What `D′`'s deadline state at birth is composed from (SHARD-v2 R60 P1 §4, seam D, `u = C`): the cut `C` on the lost line with its
/// time, and every owner's root at or above `C` with the database it lies in, the survivors' as their transient seats flushed them
/// and the lost owners' as home's checkpoint lists them. The cell reads each listing's deadline state from them: home's checkpoint
/// alone lists no survivor root at `C`.
#[derive(Clone, Debug)]
pub struct SuccessorSources {
    pub cut: rtdb_value::coord::TimedCut,
    /// The lost Home's certificate of `C`, carried opaque to the successor's birth.
    pub certificate: Option<rtdb_history::evidence::PlacedEvidence>,
    pub owners: Vec<SuccessorOwner>,
}

/// An owner catalog already opened through the successor's registered source and replayed to the cut.
#[derive(Clone, Debug)]
pub struct SuccessorOwner {
    pub database: Uuid,
    pub root: rtdb_fold_persisted::catalog::ShardRoot,
    pub head: HeadState,
}
