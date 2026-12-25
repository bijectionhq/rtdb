//! Whether a new database continues a lost one. It does only if the checked End of the lost database declares the loss, names
//! exactly this successor, and survives exactly up to the cut that the successor was born on.
//!
//! The caller reads both heads and compares the whole parent checkpoints. `verification/verus/loss_evidence` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A place in a history: its last position and the chain digest there.
pub struct Point {
    pub position: u64,
    pub chain: [u8; 32],
}

/// Up to where the lost history survives, as the End of its log says.
pub enum Cut {
    /// Nothing was durable.
    Empty,
    /// A checkpoint of `database`, which has to be the lost one.
    Checkpoint { database: u128, through: u64 },
    /// The cut that the lost database was itself born on.
    Fork { cap: u64 },
    /// The End stands above every image, so its control record says the place. `born` is the place of the successor's birth.
    Recorded { survivor: Option<Point>, born: Option<Point> },
}

/// What the successor was born on.
pub enum Birth {
    Empty,
    /// `same_parent` says that its parent checkpoint is, as a whole, the one that the loss names.
    Fork { same_parent: bool, cap: u64 },
    /// No successor of a loss is born on this.
    Other,
}

/// The successor that a loss names.
pub struct Named {
    pub database: u128,
    /// Its pool lies in the domain of the database that asks.
    pub same_domain: bool,
}

/// What the checked head of a database declares.
pub enum Declared {
    /// It has not ended, or it ended without a loss.
    Nothing,
    /// `database` ended in a declared loss. The caller names here the database whose log it read, and not one that the End
    /// tells. In production that is always the one that [`link`] is asked about, so comparing the two shows nothing about the
    /// head. That it is the head of that database is the caller's to check, and no part of this contract.
    Loss { database: u128, successor: Option<Named>, cut: Cut },
}

/// Evidence that a database may take its first seat as far as a loss is concerned. Only [`link`] and [`Linked::no_loss`] make
/// one, and the seat takes it by value, so a path that never asks does not compile.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Linked(());

impl Linked {
    /// For a database whose birth names no lost one. Only `Seat::seal_hot` says so (shell `terminal-successor`).
    pub fn no_loss() -> Self { Self(()) }
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn same_place(survivor: Option<Point>, born: Option<Point>) -> bool {
    survivor matches Some(survivor) && born matches Some(born)
        && survivor.position == born.position && survivor.chain@ == born.chain@
}

/// The successor starts exactly where the lost history ends.
pub open spec fn starts_at(lost: u128, cut: Cut, birth: Birth) -> bool {
    match (cut, birth) {
        (Cut::Recorded { survivor, born }, _) => same_place(survivor, born),
        (Cut::Empty, Birth::Empty) => true,
        (Cut::Checkpoint { database, through }, Birth::Fork { same_parent, cap }) => database == lost && same_parent && cap == through,
        (Cut::Fork { cap: ended }, Birth::Fork { same_parent, cap }) => same_parent && cap == ended,
        _ => false,
    }
}

/// The loss of `lost` is declared and names `child`.
pub open spec fn names(declared: Declared, lost: u128, child: u128) -> bool {
    &&& declared matches Declared::Loss { database, successor, .. }
    &&& database == lost
    &&& successor matches Some(named)
    &&& named.same_domain && named.database == child
}

pub open spec fn cut_of(declared: Declared) -> Cut {
    match declared {
        Declared::Loss { cut, .. } => cut,
        Declared::Nothing => Cut::Empty,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (one@ == other@)))]
fn same_chain(one: &[u8; 32], other: &[u8; 32]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= 32, forall|j: int| 0 <= j < i ==> (#[trigger] one@[j]) == other@[j],
        decreases 32 - i,
    ))]
    while i < 32 {
        if one[i] != other[i] { return false; }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(one@ =~= other@); }
    true
}

/// Whether a successor of `lost` with this `birth` continues exactly the history up to `cut`. The declaration of a loss asks
/// this before it seals the End, and the first seat of the successor asks it again of the sealed one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == starts_at(lost, *cut, *birth)))]
pub fn continues(lost: u128, cut: &Cut, birth: &Birth) -> bool {
    match (cut, birth) {
        (Cut::Recorded { survivor: Some(survivor), born: Some(born) }, _) =>
            survivor.position == born.position && same_chain(&survivor.chain, &born.chain),
        (Cut::Empty, Birth::Empty) => true,
        (Cut::Checkpoint { database, through }, Birth::Fork { same_parent, cap }) => *database == lost && *same_parent && *cap == *through,
        (Cut::Fork { cap: ended }, Birth::Fork { same_parent, cap }) => *same_parent && *cap == *ended,
        _ => false,
    }
}

/// Admits `child`, whose birth says that it continues `lost`, to its first seat. `declared` is what the head of `lost` says.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> lost != child && names(declared, lost, child) && starts_at(lost, cut_of(declared), birth),
))]
pub fn link(child: u128, lost: u128, declared: Declared, birth: Birth) -> Option<Linked> {
    if lost == child { return None; }
    match declared {
        Declared::Nothing => None,
        Declared::Loss { database, successor, cut } => {
            if database != lost { return None; }
            let Some(named) = successor else { return None };
            if !named.same_domain || named.database != child { return None; }
            if !continues(lost, &cut, &birth) { return None; }
            Some(Linked(()))
        }
    }
}

/// The two places that the control record of an End is compared by: up to where the lost history survives, and where the
/// successor was born.
pub type Places = (Option<Point>, Option<Point>);

/// The cut that an End declares. Above every image its basis says too little, so only its control record counts. `None` if
/// that record was not read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !above_images ==> out == Some(cut),
        above_images && recorded is None ==> out is None,
        above_images ==> (recorded matches Some(places) ==>
            out == Some(Cut::Recorded { survivor: places.0, born: places.1 })),
))]
pub fn cut_told(above_images: bool, cut: Cut, recorded: Option<Places>) -> Option<Cut> {
    if !above_images { return Some(cut); }
    match recorded {
        Some((survivor, born)) => Some(Cut::Recorded { survivor, born }),
        None => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOST: u128 = 1;
    const CHILD: u128 = 2;

    fn point(position: u64, chain: u8) -> Option<Point> { Some(Point { position, chain: [chain; 32] }) }

    fn loss(database: u128, successor: u128, cut: Cut) -> Declared {
        Declared::Loss { database, successor: Some(Named { database: successor, same_domain: true }), cut }
    }

    fn at(through: u64) -> Cut { Cut::Checkpoint { database: LOST, through } }

    fn born(cap: u64) -> Birth { Birth::Fork { same_parent: true, cap } }

    #[test]
    fn only_the_declared_successor_of_this_loss_on_its_exact_cut_is_admitted() {
        assert!(link(CHILD, LOST, loss(LOST, CHILD, at(9)), born(9)).is_some());
        for (case, declared, birth) in [
            ("no loss", Declared::Nothing, born(9)),
            ("no successor", Declared::Loss { database: LOST, successor: None, cut: at(9) }, born(9)),
            ("the loss of another database", loss(7, CHILD, at(9)), born(9)),
            ("another successor", loss(LOST, 7, at(9)), born(9)),
            ("another domain", Declared::Loss {
                database: LOST, successor: Some(Named { database: CHILD, same_domain: false }), cut: at(9),
            }, born(9)),
            ("a later cut", loss(LOST, CHILD, at(9)), born(10)),
            ("an earlier cut", loss(LOST, CHILD, at(9)), born(8)),
            ("another parent", loss(LOST, CHILD, at(9)), Birth::Fork { same_parent: false, cap: 9 }),
            ("a checkpoint of another database", loss(LOST, CHILD, Cut::Checkpoint { database: 7, through: 9 }), born(9)),
            ("an empty birth", loss(LOST, CHILD, at(9)), Birth::Empty),
            ("another birth", loss(LOST, CHILD, at(9)), Birth::Other),
        ] {
            assert!(link(CHILD, LOST, declared, birth).is_none(), "{case}");
        }
        assert!(link(LOST, LOST, loss(LOST, LOST, at(9)), born(9)).is_none(), "nothing succeeds itself");
    }

    #[test]
    fn a_recorded_place_is_compared_by_position_and_chain() {
        let recorded = |survivor, born_at| continues(LOST, &Cut::Recorded { survivor, born: born_at }, &born(9));
        assert!(recorded(point(9, 1), point(9, 1)));
        assert!(!recorded(point(9, 1), point(8, 1)));
        assert!(!recorded(point(9, 1), point(9, 2)));
        assert!(!recorded(None, None) && !recorded(None, point(9, 1)) && !recorded(point(9, 1), None));
    }
}
