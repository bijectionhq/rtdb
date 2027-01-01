//! What a masking mark says of its database's erase ledger, over positions alone.
//!
//! An entry is written before its erase is acknowledged, and it counts once the mark reached it. So the mark may pass an
//! erase only when the ledger holds its entry, a reader takes the entries through the mark and no other, an erase is
//! reported only once the mark reached it, and a root is published only over erases that it reached. An entry is written
//! only once the mark reached every erase before it, so a mark at no position over more than one entry was lost.
//! A reader keeps the ledger that it holds only while that reaches the mark.
//! `verification/verus/erase_mark` mounts this file. Its laws are `RTDB.System.Compose.EraseMark` and `RTDB.Erase.HeldLedger`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::DatabaseId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Evidence that the masking mark of a database reached every erase that its state folded, where that state is applied
/// through the position. [`told_through`] forms one from the mark, and a new root takes it: the state opened from the root
/// owes no notice for those erases, so nothing after it could finish one. [`told_before`] reads it back from the log.
///
/// It stays true, because the mark only rises and later erases lie above the position, so it is `Copy`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ToldThrough {
    database: DatabaseId,
    through: u64,
}

/// Evidence of where the masking mark of a database had come when it was lost. Only [`proved_mark`] forms one.
///
/// Where it `owes` an erase, the lost mark may have reached that one too, and its descendants may hide its rows. A register
/// that stops below it would show them again. So the register stays lost until that erase has its entry ([`Self::finished`]).
///
/// It stays true: each erase through it has its entry, and the mark only rises. So a register that takes it late says
/// nothing false, whoever writes the database by then.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProvedMark {
    database: DatabaseId,
    erase: Option<u64>,
    owes: Option<u64>,
}

/// Which of the listed entries count.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Counted {
    /// The first so many.
    First(usize),
    /// The ledger retired entries past the mark that was read.
    Retired,
    /// An entry through the mark is not listed.
    Missing,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn natural(at: Option<u64>) -> Option<nat> {
    match at { Some(at) => Some(at as nat), None => None }
}

/// The mark is at or above the position.
// lean-link: erase_mark = RTDB.System.Compose.EraseMark.reachesTo
// lean-link: held_ledger
pub open spec fn reaches(mark: Option<nat>, at: nat) -> bool {
    match mark { Some(mark) => at <= mark, None => false }
}

/// The mark may move over an erase whose predecessor in the log is `after`.
// lean-link: erase_mark = RTDB.System.Compose.EraseMark.mayPass
// lean-link: held_ledger
pub open spec fn passes(mark: Option<nat>, after: Option<nat>) -> bool {
    match after { Some(after) => reaches(mark, after), None => true }
}

/// The erase at `at` may be reported. `owed` is the newest erase that the log owes an entry.
// lean-link: erase_mark = RTDB.System.Compose.EraseMark.mayTell
pub open spec fn tells(mark: Option<nat>, owed: Option<nat>, at: nat) -> bool {
    reaches(mark, at) || match owed { Some(owed) => owed < at, None => true }
}

/// A ledger that a reader holds through `newest` has each entry that the mark counts, and nothing was retired above it.
// lean-link: held_ledger = RTDB.System.Compose.HeldLedger.alreadyHolds
pub open spec fn already_holds(newest: Option<nat>, mark: Option<nat>, retired: Option<nat>) -> bool {
    passes(newest, mark) && passes(newest, retired)
}

/// Of two readings of one ledger the first is the later one: it reaches further, or as far under a higher retirement frontier.
// lean-link: held_ledger = RTDB.System.Compose.HeldLedger.later
pub open spec fn later(newest: Option<nat>, retired: Option<nat>, held: Option<nat>, held_retired: Option<nat>) -> bool {
    !passes(held, newest) || (passes(newest, held) && !passes(held_retired, retired))
}

pub open spec fn names(at: Option<nat>, through: nat) -> bool {
    match at { Some(at) => at == through, None => false }
}

impl ToldThrough {
    pub closed spec fn cut(self) -> u64 { self.through }

    pub closed spec fn owner(self) -> DatabaseId { self.database }
}

impl ProvedMark {
    pub closed spec fn mark(self) -> Option<u64> { self.erase }

    pub closed spec fn owing(self) -> Option<u64> { self.owes }

    pub closed spec fn owner(self) -> DatabaseId { self.database }
}

/// A mark that nobody lost, over a ledger of so many entries. `told` says that an erase of the ledger is known to have
/// counted: it retired one, or a reader took one.
// lean-link: erase_mark = RTDB.System.Compose.EraseMark.honestMark
pub open spec fn honest(mark: Option<nat>, entries: nat, told: bool) -> bool {
    mark is Some || (entries <= 1 && !told)
}

/// An entry may be written over a mark that reached the erase before it. `others` are the entries that the ledger holds
/// besides, which a mark at no position never reached.
// lean-link: erase_mark = RTDB.System.Compose.EraseMark.mayEnter
pub open spec fn enters(mark: Option<nat>, after: Option<nat>, others: nat, retired: bool) -> bool {
    passes(mark, after) && (mark is Some || (others == 0 && !retired))
}

/// The ledger holds or retired the entry at the position.
pub open spec fn accounted(positions: Seq<u64>, retired: Option<u64>, at: u64) -> bool {
    (retired matches Some(retired) && at <= retired) || exists|i: int| 0 <= i < positions.len() && #[trigger] positions[i] == at
}

/// The mark covers the first `n` entries through the position, and the others among them are the owed one.
pub open spec fn covers(positions: Seq<u64>, n: int, through: u64, owed: Option<nat>, mark: Option<u64>) -> bool {
    forall|i: int| 0 <= i < n ==> if (#[trigger] positions[i]) <= through {
        mark matches Some(mark) && positions[i] <= mark
    } else {
        names(owed, positions[i] as nat)
    }
}

/// The mark is one of the first `n` entries through the position, or the last one retired.
pub open spec fn taken(positions: Seq<u64>, n: int, through: u64, retired: Option<u64>, mark: Option<u64>) -> bool {
    mark matches Some(mark) ==> names(natural(retired), mark as nat)
        || (mark <= through && exists|i: int| 0 <= i < n && #[trigger] positions[i] == mark)
}

/// A ledger that had `entries` through the mark and retired `gone` of them still lists the others.
// lean-link: erase_mark = RTDB.Erase.LedgerCount.accounts
pub open spec fn numbers(entries: nat, gone: nat, listed: nat) -> bool {
    gone + listed == entries
}

/// The listed entries carry the numbers from `first` on, one after the other.
pub open spec fn ranked(first: nat, numbers: Seq<u64>) -> bool {
    forall|i: int| 0 <= i < numbers.len() ==> #[trigger] numbers[i] == first + i
}

/// Every entry that the ledger ever had, in the order of the log. A listed one carries its rank there, and the last one
/// retired is the one after which so many are gone.
pub open spec fn lists_the_log(log: Seq<u64>, positions: Seq<u64>, numbers: Seq<u64>, retired: Option<u64>, gone: nat) -> bool {
    &&& forall|i: int, j: int| 0 <= i < j < log.len() ==> (#[trigger] log[i]) < (#[trigger] log[j])
    &&& positions.len() == numbers.len()
    &&& forall|i: int| 0 <= i < positions.len() ==> 1 <= (#[trigger] numbers[i]) <= log.len() && log[numbers[i] - 1] == positions[i]
    &&& match retired { Some(retired) => 0 < gone <= log.len() && log[gone - 1] == retired, None => gone == 0 }
}

/// ERASE-MARK-1: a ledger whose entries are numbered without a gap from the retired ones on, and which accounts for the
/// `k`-th erase, accounts for every erase before it. So the writer has to ask only for the newest erase that it knows.
pub proof fn a_numbered_ledger_lost_nothing_older(
    log: Seq<u64>, positions: Seq<u64>, numbers: Seq<u64>, retired: Option<u64>, gone: nat, k: int,
)
    requires
        lists_the_log(log, positions, numbers, retired, gone), ranked(gone + 1, numbers),
        0 <= k < log.len(), accounted(positions, retired, log[k]),
    ensures forall|j: int| 0 <= j <= k ==> accounted(positions, retired, #[trigger] log[j]),
{
    assert forall|j: int| 0 <= j <= k implies accounted(positions, retired, #[trigger] log[j]) by {
        if j < gone {
            if j < gone - 1 { assert(log[j] < log[gone - 1]); }
        } else if j < k {
            if gone > 0 && log[k] <= log[gone - 1] { assert(log[gone - 1] < log[k]); }
            let i = choose|i: int| 0 <= i < positions.len() && #[trigger] positions[i] == log[k];
            let rank = numbers[i] - 1;
            assert(log[rank] == log[k] && rank == gone + i);
            if rank < k { assert(log[rank] < log[k]); }
            if k < rank { assert(log[k] < log[rank]); }
            assert(numbers[j - gone] == gone + 1 + (j - gone));
            assert(positions[j - gone] == log[j]);
        }
    }
}

/// The first `n` positions are the ones through the mark, up to the first that is above it.
pub open spec fn cuts(positions: Seq<u64>, through: u64, n: int) -> bool {
    &&& 0 <= n <= positions.len()
    &&& forall|i: int| 0 <= i < n ==> (#[trigger] positions[i]) <= through
    &&& n < positions.len() ==> positions[n] > through
}

pub open spec fn last(positions: Seq<u64>, n: int) -> Option<nat> {
    if 0 < n <= positions.len() { Some(positions[n - 1] as nat) } else { None }
}

pub open spec fn ascending(positions: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < positions.len() ==> (#[trigger] positions[i]) <= (#[trigger] positions[j])
}

/// The same digests in the same order.
pub open spec fn same_digests(issued: Seq<[u8; 32]>, standing: Seq<[u8; 32]>) -> bool {
    issued.len() == standing.len() && forall|i: int| 0 <= i < issued.len() ==> (#[trigger] issued[i])@ == standing[i]@
}

/// Of an ascending listing the cut takes every entry through the mark and no other.
pub proof fn cut_is_exact(positions: Seq<u64>, through: u64, n: int)
    requires ascending(positions), cuts(positions, through, n),
    ensures forall|i: int| 0 <= i < positions.len() ==> ((#[trigger] positions[i]) <= through <==> i < n),
{
    assert forall|i: int| 0 <= i < positions.len() implies ((#[trigger] positions[i]) <= through <==> i < n) by {
        if n <= i { assert(positions[n] <= positions[i]); }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reaches(natural(mark), at as nat)))]
fn at_or_above(mark: Option<u64>, at: u64) -> bool {
    match mark { Some(mark) => at <= mark, None => false }
}

/// Whether a register that holds `mark` may move over the next erase of the log. `after` is the erase before that one, as
/// far back as the state that asks was replayed: a root is published only over erases the mark had reached. Where the
/// register then stands is `mark_step::raised`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == passes(natural(mark), natural(after))))]
pub fn may_pass(mark: Option<u64>, after: Option<u64>) -> bool {
    match after { Some(after) => at_or_above(mark, after), None => true }
}

/// Whether a reader that holds a ledger through `newest` may keep it as it is, under the mark that it read just now and the
/// retirement frontier (Lean `RTDB.Erase.HeldLedger`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == already_holds(natural(newest), natural(mark), natural(retired)),
    out ==> forall|at: u64| #[trigger] reaches(natural(mark), at as nat) ==> reaches(natural(newest), at as nat),
))]
pub fn is_held(newest: Option<u64>, mark: Option<u64>, retired: Option<u64>) -> bool {
    may_pass(newest, mark) && may_pass(newest, retired)
}

/// Whether a ledger read through `newest` takes the place of one held through `held`. Whichever stays has every entry that
/// either of them has, so of two refreshes that overlap neither takes an entry from the other (Lean
/// `RTDB.System.Compose.HeldLedger.the_later_reading_holds_both`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == later(natural(newest), natural(retired), natural(held), natural(held_retired)),
    out ==> forall|at: u64| #[trigger] reaches(natural(held), at as nat) ==> reaches(natural(newest), at as nat),
    !out ==> forall|at: u64| #[trigger] reaches(natural(newest), at as nat) ==> reaches(natural(held), at as nat),
))]
pub fn is_later(newest: Option<u64>, retired: Option<u64>, held: Option<u64>, held_retired: Option<u64>) -> bool {
    !may_pass(held, newest) || (may_pass(newest, held) && !may_pass(held_retired, retired))
}

/// Whether the erase at `at` may be reported as committed: the mark reached it, or it owes no entry. An erase at or below
/// the newest one that owes an entry is taken to owe one too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tells(natural(mark), natural(owed), at as nat)))]
pub fn may_tell(mark: Option<u64>, owed: Option<u64>, at: u64) -> bool {
    let owes = match owed { Some(owed) => at <= owed, None => false };
    at_or_above(mark, at) || !owes
}

/// Whether a root of `database` may be published at `through`. `owed` is the newest erase that the state folded, which is
/// applied through there. An erase at or below the image that the state was opened from is in no notice: the root of that
/// image asked the same, unless it is the birth root of a regional import, which asks nothing (`ReplacedRegionIsOutstanding`
/// in `spec/erasure.allium`). The newest erase is asked even where it lies above `through`: a mark that reached it had reached
/// each one before it ([`may_pass`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == passes(natural(mark), natural(owed)),
    out matches Some(told) ==> told.owner() == database && told.cut() == through,
))]
pub fn told_through(database: DatabaseId, mark: Option<u64>, owed: Option<u64>, through: u64) -> Option<ToldThrough> {
    if may_pass(mark, owed) { Some(ToldThrough { database, through }) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ToldThrough {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.cut()))]
    pub fn through(self) -> u64 { self.through }

    #[cfg_attr(verus_keep_ghost, verus_spec(told_database => ensures told_database == self.owner()))]
    pub fn database(self) -> DatabaseId { self.database }
}

/// What the log tells of a mark that is gone: it had reached every erase at or below `root`, the version of a published
/// root, which took a [`ToldThrough`], and every erase through `after`, the one before the newest erase that the state
/// folded, because an erase is admitted only over a state whose erases were told ([`may_pass`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.owner() == database,
    out.cut() == root || natural(after) == Some(out.cut() as nat),
    root <= out.cut(),
    after matches Some(after) ==> after <= out.cut(),
))]
pub fn told_before(database: DatabaseId, root: u64, after: Option<u64>) -> ToldThrough {
    let through = match after { Some(after) => if after > root { after } else { root }, None => root };
    ToldThrough { database, through }
}

#[cfg(verus_keep_ghost)]
verus! {

/// An erase that the line of a database committed itself, after it began at `born`, and that was told.
// lean-link: erase_mark = RTDB.System.Compose.EraseMark.ownTold
pub open spec fn own_told(born: Option<u64>, told: u64, at: u64) -> bool {
    match born { Some(start) => start < at && at <= told, None => false }
}

}

/// The newest erase of `named`, the last erase of each table that the head knows, that its database committed itself and
/// told. An erase at or below `born` stands in the ledger of an ancestor. Where nothing shows the begin of the line, none
/// is known to be its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(at) => own_told(born, told.cut(), at)
        && (exists|i: int| 0 <= i < named@.len() && #[trigger] named@[i] == at)
        && forall|i: int| 0 <= i < named@.len() && own_told(born, told.cut(), #[trigger] named@[i]) ==> named@[i] <= at,
    None => forall|i: int| 0 <= i < named@.len() ==> !own_told(born, told.cut(), #[trigger] named@[i]),
}))]
pub fn newest_told(born: Option<u64>, told: ToldThrough, named: &[u64]) -> Option<u64> {
    let mut newest: Option<u64> = None;
    let mut n: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            n <= named@.len(),
            match newest {
                Some(at) => own_told(born, told.cut(), at)
                    && (exists|i: int| 0 <= i < n && #[trigger] named@[i] == at)
                    && forall|i: int| 0 <= i < n && own_told(born, told.cut(), #[trigger] named@[i]) ==> named@[i] <= at,
                None => forall|i: int| 0 <= i < n ==> !own_told(born, told.cut(), #[trigger] named@[i]),
            },
        decreases named@.len() - n,
    ))]
    while n < named.len() {
        let at = named[n];
        let own = match born { Some(born) => born < at && at <= told.through(), None => false };
        if own && !at_or_above(newest, at) { newest = Some(at); }
        n += 1;
    }
    newest
}

/// The erase to look for where a ledger reads as one that never erased: `known`, the newest one that the head shows as told
/// ([`newest_told`]). A reader that took an entry, listed or retired, found a ledger that is not silent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match read { None => known, Some(_) => None }),
))]
// lean-link: erase_mark = RTDB.System.Compose.EraseMark.silentErase
pub fn silent_erase(read: Option<u64>, known: Option<u64>) -> Option<u64> {
    match read { Some(_) => None, None => known }
}

/// Whether a register with this content can stand over a ledger that holds `entries` and of which, where `told`, one is
/// known to have counted. `None` is a database without a register: its first entry follows the register.
///
/// A mark at no position stands over one entry at most: the writer stopped before its first mark. The second entry is
/// written only once the mark reached the first ([`may_enter`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match register {
    Some(mark) => honest(natural(mark), entries as nat, told),
    None => entries == 0 && !told,
}))]
pub fn is_whole(register: Option<Option<u64>>, entries: usize, told: bool) -> bool {
    match register {
        Some(Some(_)) => true,
        Some(None) => entries <= 1 && !told,
        None => entries == 0 && !told,
    }
}

/// What the mark of an ended database comes to. `found` is its register, and `whole` says whether that can stand over the
/// ledger ([`is_whole`]). A ledger that never had an entry has no register, and its mark is `unwritten`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !whole ==> out == lost,
    whole && found is Some ==> out == found->Some_0,
    whole && found is None ==> out == unwritten,
))]
pub(crate) fn ended_standing<T>(found: Option<T>, whole: bool, unwritten: T, lost: T) -> T {
    if !whole { return lost; }
    match found {
        Some(standing) => standing,
        None => unwritten,
    }
}

/// Whether the entry of the next erase may be written. `after` is the erase before it, and `others` counts the entries that
/// the ledger holds besides, asked only of a mark at no position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == enters(natural(mark), natural(after), others as nat, retired),
    out ==> honest(natural(mark), others as nat + 1, retired),
))]
pub fn may_enter(mark: Option<u64>, after: Option<u64>, others: usize, retired: bool) -> bool {
    let held = match mark { Some(_) => true, None => others == 0 && !retired };
    may_pass(mark, after) && held
}

/// The erase that the mark has to have reached before the erase at `at` is entered ([`may_enter`]). `named` is the one that
/// its notice follows, and `read` the newest entry that a reader of the ledger took. Whichever is newer counts, so a mark
/// that fell behind an entry which was read lets no later erase in.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some ==> out == named || (out == read && out->0 < at),
    forall|mark: Option<nat>| #[trigger] passes(mark, natural(out)) ==> passes(mark, natural(named)),
    forall|mark: Option<nat>| read is Some && read->0 < at && #[trigger] passes(mark, natural(out)) ==> reaches(mark, read->0 as nat),
))]
pub fn entered_after(at: u64, read: Option<u64>, named: Option<u64>) -> Option<u64> {
    match read {
        Some(read) => if read < at && !at_or_above(named, read) { Some(read) } else { named },
        None => named,
    }
}

/// Whether the listed entries carry the `numbers` from `first` on without a gap, so none is lost between two that are listed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ranked(first as nat, numbers@)))]
pub fn in_order(first: u64, numbers: &[u64]) -> bool {
    let mut n: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant n <= numbers@.len(), forall|i: int| 0 <= i < n ==> (#[trigger] numbers@[i]) == first + i,
        decreases numbers@.len() - n,
    ))]
    while n < numbers.len() {
        match first.checked_add(n as u64) {
            Some(expected) => if numbers[n] != expected { return false; },
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(numbers@[n as int] != first + n); }
                return false;
            }
        }
        n += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == accounted(positions@, retired, at)))]
pub(super) fn is_accounted(positions: &[u64], retired: Option<u64>, at: u64) -> bool {
    if at_or_above(retired, at) { return true; }
    let mut n: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant n <= positions@.len(), forall|i: int| 0 <= i < n ==> (#[trigger] positions@[i]) != at,
        decreases positions@.len() - n,
    ))]
    while n < positions.len() {
        if positions[n] == at { return true; }
        n += 1;
    }
    false
}

/// Where the lost mark had come: the newest entry through `told`, or the last one retired. `None` where the ledger does not
/// show that, and then a person decides. The ledger has to hold or have retired every erase of `remembered`, and an entry
/// above `told` has to be the one of `owed`, the newest erase that the state folded: about any other nobody can say whether
/// its descendants were told.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(proved) ==> {
        &&& proved.owner() == told.owner()
        &&& covers(positions@, positions@.len() as int, told.cut(), natural(owed), proved.mark())
        &&& taken(positions@, positions@.len() as int, told.cut(), retired, proved.mark())
        &&& retired matches Some(retired) ==> (proved.mark() matches Some(mark) && retired <= mark)
        &&& forall|i: int| 0 <= i < remembered@.len() ==> (proved.mark() matches Some(mark) && (#[trigger] remembered@[i]) <= mark)
        &&& proved.owing() == match owed {
            Some(at) => if reaches(natural(proved.mark()), at as nat) { None } else { owed },
            None => None,
        }
    },
))]
pub fn proved_mark(
    told: ToldThrough, positions: &[u64], retired: Option<u64>, owed: Option<u64>, remembered: &[u64],
) -> Option<ProvedMark> {
    let mut erase = retired;
    let mut n: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            n <= positions@.len(),
            covers(positions@, n as int, told.cut(), natural(owed), erase),
            taken(positions@, n as int, told.cut(), retired, erase),
            retired matches Some(retired) ==> (erase matches Some(mark) && retired <= mark),
        decreases positions@.len() - n,
    ))]
    while n < positions.len() {
        let at = positions[n];
        if at > told.through() {
            if !is_at(owed, at) { return None; }
        } else if !at_or_above(erase, at) {
            erase = Some(at);
        }
        n += 1;
    }
    let mut n: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            n <= remembered@.len(),
            covers(positions@, positions@.len() as int, told.cut(), natural(owed), erase),
            taken(positions@, positions@.len() as int, told.cut(), retired, erase),
            retired matches Some(retired) ==> (erase matches Some(mark) && retired <= mark),
            n > 0 ==> erase is Some,
            forall|i: int| 0 <= i < n ==> (erase matches Some(mark) && (#[trigger] remembered@[i]) <= mark),
        decreases remembered@.len() - n,
    ))]
    while n < remembered.len() {
        if remembered[n] > told.through() || !is_accounted(positions, retired, remembered[n]) { return None; }
        n += 1;
    }
    let owes = match owed { Some(at) => if at_or_above(erase, at) { None } else { owed }, None => None };
    Some(ProvedMark { database: told.database(), erase, owes })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ProvedMark {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.mark()))]
    pub fn erase(self) -> Option<u64> { self.erase }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owing()))]
    pub fn owes(self) -> Option<u64> { self.owes }

    /// The mark once the owed erase at `to` has its entry. `None` for any other erase.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (self.owing() == Some(to)),
        out matches Some(done) ==> done.owner() == self.owner() && done.mark() == Some(to) && done.owing() is None,
    ))]
    pub fn finished(self, to: u64) -> Option<ProvedMark> {
        if !is_at(self.owes, to) { return None; }
        Some(ProvedMark { database: self.database, erase: Some(to), owes: None })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(marked_database => ensures marked_database == self.owner()))]
    pub fn database(self) -> DatabaseId { self.database }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures cuts(positions@, through, out as int)))]
fn through_mark(positions: &[u64], through: u64) -> usize {
    let mut n: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant n <= positions@.len(), forall|i: int| 0 <= i < n ==> (#[trigger] positions@[i]) <= through,
        decreases positions@.len() - n,
    ))]
    while n < positions.len() {
        if positions[n] > through { return n; }
        n += 1;
    }
    n
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (issued@ == standing@)))]
fn same_bytes<const N: usize>(issued: &[u8; N], standing: &[u8; N]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant issued@.len() == N, standing@.len() == N, i <= N, forall|j: int| 0 <= j < i ==> (#[trigger] issued@[j]) == standing@[j],
        decreases N - i,
    ))]
    while i < N {
        if issued[i] != standing[i] { return false; }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(issued@ =~= standing@); }
    true
}

/// Whether the standing entry closes exactly the units that the log's record of the erase closed. Both are ascending and
/// name each once. An entry without one of them would be read as the whole erase, and hide less than was acknowledged.
/// The digests of the rows it names, one for each table in order, are compared the same way.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == same_digests(issued@, standing@)))]
pub fn closes_the_record(issued: &[[u8; 32]], standing: &[[u8; 32]]) -> bool {
    if issued.len() != standing.len() { return false; }
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            issued@.len() == standing@.len(), i <= issued@.len(),
            forall|j: int| 0 <= j < i ==> (#[trigger] issued@[j])@ == standing@[j]@,
        decreases issued@.len() - i,
    ))]
    while i < issued.len() {
        if !same_bytes(&issued[i], &standing[i]) { return false; }
        i += 1;
    }
    true
}

/// A resolution binds both the issuer and its log position at every index of the canonical list.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (expected@.len() == sealed@.len() && forall|j: int| 0 <= j < expected@.len() ==>
        ((#[trigger] expected@[j]).0@ == sealed@[j].0@ && expected@[j].1 == sealed@[j].1)),
))]
pub(crate) fn same_resolutions(expected: &[([u8; 16], u64)], sealed: &[([u8; 16], u64)]) -> bool {
    if expected.len() != sealed.len() { return false; }
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            expected@.len() == sealed@.len(), i <= expected@.len(),
            forall|j: int| 0 <= j < i ==>
                ((#[trigger] expected@[j]).0@ == sealed@[j].0@ && expected@[j].1 == sealed@[j].1),
        decreases expected@.len() - i,
    ))]
    while i < expected.len() {
        if !same_bytes(&expected[i].0, &sealed[i].0) { return false; }
        if expected[i].1 != sealed[i].1 { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == names(natural(at), through as nat)))]
fn is_at(at: Option<u64>, through: u64) -> bool {
    match at { Some(at) => at == through, None => false }
}

/// Which of the listed `positions`, ascending, count for a reader that holds the mark `through`. The mark counts the
/// `entries` that the ledger ever had through it, and the retirement the ones that are `gone`, so a listing without any
/// one of the others is refused and not taken for a short ledger (`RTDB.Erase.LedgerCount`). The entry at the mark is
/// among them, unless it is the last one retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    exists|n: int| #[trigger] cuts(positions@, through, n) && match out {
        Counted::First(first) => first == n && numbers(entries as nat, gone as nat, n as nat)
            && (names(last(positions@, n), through as nat) || names(natural(retired), through as nat)),
        Counted::Retired => retired matches Some(retired) && through < retired,
        Counted::Missing => !numbers(entries as nat, gone as nat, n as nat)
            || (!names(last(positions@, n), through as nat) && !names(natural(retired), through as nat)),
    },
    ascending(positions@) ==> (out matches Counted::First(first) ==>
        forall|i: int| 0 <= i < positions@.len() ==> ((#[trigger] positions@[i]) <= through <==> i < first)),
))]
pub fn counted(positions: &[u64], through: u64, entries: u64, retired: Option<u64>, gone: u64) -> Counted {
    let n = through_mark(positions, through);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(cuts(positions@, through, n as int));
        if ascending(positions@) { cut_is_exact(positions@, through, n as int); }
    }
    let newest = if n == 0 { None } else { Some(positions[n - 1]) };
    let all = gone <= entries && entries - gone == n as u64;
    if all && (is_at(newest, through) || is_at(retired, through)) { return Counted::First(n); }
    let past = match retired { Some(retired) => through < retired, None => false };
    if past { Counted::Retired } else { Counted::Missing }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mark_passes_no_erase_that_it_did_not_reach() {
        assert!(may_pass(None, None));
        assert!(may_pass(Some(5), Some(5)));
        assert!(!may_pass(Some(3), Some(5)));
        assert!(!may_pass(None, Some(5)));
    }

    #[test]
    fn a_resolution_requires_the_exact_family_and_position_in_order() {
        let first = ([0; 16], 0);
        let last = ([255; 16], u64::MAX);
        let expected = [first, last];
        assert!(same_resolutions(&[], &[]));
        assert!(same_resolutions(&expected, &expected));
        assert!(!same_resolutions(&expected, &[first]));
        assert!(!same_resolutions(&expected, &[last, first]));
        assert!(!same_resolutions(&expected, &[first, (first.0, last.1)]));
        assert!(!same_resolutions(&expected, &[first, (last.0, first.1)]));
    }

    #[test]
    fn an_entry_closes_every_unit_of_its_record_and_no_other() {
        let [a, b, c] = [[1; 32], [2; 32], [3; 32]];
        assert!(closes_the_record(&[], &[]));
        assert!(closes_the_record(&[a, b], &[a, b]));
        assert!(!closes_the_record(&[a, b], &[a]));
        assert!(!closes_the_record(&[a], &[a, b]));
        assert!(!closes_the_record(&[a, b], &[a, c]));
    }

    #[test]
    fn an_erase_is_told_once_the_mark_reached_it_or_when_it_owes_nothing() {
        assert!(!may_tell(Some(3), Some(5), 5));
        assert!(!may_tell(None, Some(5), 4), "an older erase waits for the newest one that owes an entry");
        assert!(may_tell(Some(5), Some(5), 5));
        assert!(may_tell(None, None, 5));
        assert!(may_tell(Some(3), Some(3), 5));
    }

    /// The status rule would let the root pass: it lies above the erase that is owed.
    #[test]
    fn a_root_waits_for_the_mark_of_every_erase_that_its_state_folded() {
        let database = DatabaseId([1; 16]);
        assert!(may_tell(Some(3), Some(5), 9));
        assert_eq!(told_through(database, Some(3), Some(5), 9), None);
        assert_eq!(told_through(database, None, Some(5), 9), None);
        let told = told_through(database, Some(5), Some(5), 9).unwrap();
        assert_eq!((told.database(), told.through()), (database, 9));
        assert!(told_through(database, None, None, 9).is_some());
    }

    #[test]
    fn a_mark_at_no_position_stands_over_one_entry_at_most() {
        assert!(is_whole(None, 0, false) && is_whole(Some(None), 0, false));
        assert!(!is_whole(None, 1, false), "the first entry follows the register");
        assert!(is_whole(Some(None), 1, false), "the writer stopped before its first mark");
        assert!(!is_whole(Some(None), 2, false) && !is_whole(Some(None), 0, true));
        assert!(is_whole(Some(Some(5)), 9, true));
    }

    #[test]
    fn an_entry_is_written_once_the_mark_reached_the_erase_before_it() {
        assert!(may_enter(None, None, 0, false));
        assert!(may_enter(Some(5), Some(5), 9, true));
        assert!(!may_enter(Some(3), Some(5), 1, false));
        assert!(!may_enter(None, Some(5), 0, false), "the entry at 5 is lost too");
        assert!(!may_enter(None, None, 1, false) && !may_enter(None, None, 0, true));
    }

    #[test]
    fn a_lost_mark_is_proved_by_the_log_and_the_ledger_together() {
        let database = DatabaseId([1; 16]);
        let proved = |root, after, positions: &[u64], retired, owed, remembered: &[u64]| {
            proved_mark(told_before(database, root, after), positions, retired, owed, remembered).map(ProvedMark::erase)
        };
        assert_eq!(proved(4, Some(7), &[3, 7, 9], None, Some(9), &[3, 7]), Some(Some(7)), "the erase at 9 may be untold");
        assert_eq!(proved(9, Some(7), &[3, 7, 9], None, Some(9), &[]), Some(Some(9)), "a root covers it");
        assert_eq!(proved(8, None, &[], Some(5), None, &[4]), Some(Some(5)));
        assert_eq!(proved(0, None, &[9], None, Some(9), &[]), Some(None), "no erase was told");
        assert_eq!(proved(4, Some(7), &[3, 9], None, Some(9), &[7]), None, "the entry of a told erase is lost too");
        assert_eq!(proved(4, None, &[3, 6], None, None, &[]), None, "nobody knows whether the erase at 6 was told");

        let short = proved_mark(told_before(database, 4, Some(7)), &[3, 7, 9], None, Some(9), &[]).unwrap();
        assert_eq!(short.owes(), Some(9), "the lost mark may have reached it");
        assert_eq!(short.finished(7), None);
        assert_eq!(short.finished(9).map(|done| (done.erase(), done.owes())), Some((Some(9), None)));
    }

    #[test]
    fn a_silent_ledger_is_compared_with_the_newest_own_erase_that_was_told() {
        let told = |through| told_before(DatabaseId([1; 16]), through, None);
        assert_eq!(newest_told(Some(4), told(9), &[7, 3, 9, 12, 5]), Some(9), "the erase at 12 was not told yet");
        assert_eq!(newest_told(Some(4), told(9), &[3, 4, 12]), None, "the line begins after 4");
        assert_eq!(newest_told(None, told(9), &[7]), None, "nothing shows whose erase it is");
        assert_eq!(newest_told(Some(0), told(9), &[]), None);
        assert_eq!(silent_erase(None, Some(7)), Some(7));
        assert_eq!(silent_erase(Some(2), Some(7)), None, "a retired entry was read");
        assert_eq!(silent_erase(None, None), None);
        let newest = newest_told(Some(4), told(9), &[9, 4, 12, 7]);
        assert_eq!(silent_erase(None, newest), Some(9));
        assert_eq!(silent_erase(Some(0), newest), None);
        assert_eq!(silent_erase(None, newest_told(Some(4), told(9), &[4, 10])), None);
    }

    #[test]
    fn entries_with_a_gap_in_their_numbers_are_not_in_order() {
        assert!(in_order(4, &[]) && in_order(4, &[4, 5, 6]));
        assert!(!in_order(4, &[4, 6]) && !in_order(4, &[5]) && !in_order(4, &[4, 4]));
        assert!(!in_order(u64::MAX, &[u64::MAX, 0]));
    }

    #[test]
    fn an_erase_follows_the_newer_of_its_notice_and_the_entry_that_was_read() {
        assert_eq!(entered_after(9, Some(7), Some(5)), Some(7));
        assert_eq!(entered_after(9, Some(5), Some(7)), Some(7));
        assert_eq!(entered_after(9, Some(7), None), Some(7), "the state was opened from a root above that erase");
        assert_eq!(entered_after(9, Some(9), Some(5)), Some(5), "an erase does not follow itself");
        assert_eq!(entered_after(9, None, None), None);
    }

    #[test]
    fn the_entries_through_the_mark_count_and_each_of_them_is_listed() {
        assert_eq!(counted(&[3, 5, 7], 5, 2, None, 0), Counted::First(2));
        assert_eq!(counted(&[3, 7], 5, 2, None, 0), Counted::Missing);
        assert_eq!(counted(&[7], 5, 2, Some(5), 2), Counted::First(0));
        assert_eq!(counted(&[7], 5, 2, Some(6), 3), Counted::Retired);
        assert_eq!(counted(&[7], 5, 2, Some(4), 1), Counted::Missing);
    }

    /// The entry at the mark is listed in each case. The rule that asked for no more took the ledger without its older entry.
    #[test]
    fn an_older_entry_that_is_missing_is_not_taken_for_a_retired_one() {
        assert_eq!(counted(&[5, 7], 7, 3, None, 0), Counted::Missing);
        assert_eq!(counted(&[5, 7], 7, 3, Some(3), 1), Counted::First(2));
        assert_eq!(counted(&[7], 7, 3, Some(3), 1), Counted::Missing);
        assert_eq!(counted(&[7], 7, 3, Some(5), 2), Counted::First(1));
        assert_eq!(counted(&[7], 7, 3, Some(5), 1), Counted::Missing, "the retirement passed an entry that it never saw");
        assert_eq!(counted(&[5, 7], 7, 1, None, 0), Counted::Missing, "more entries than were ever marked");
    }
}
