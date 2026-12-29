//! A table that finds a small value, a cell, by the hash of the key that the cell stands for.
//!
//! The owner keeps the keys and chooses what a cell holds. [`SlotTable::find`] asks the owner whether a cell it meets is
//! the wanted one. It answers with that cell, or it says that no stored cell under the hash is, and gives the
//! [`Vacancy`] where one can go. A `Vacancy` comes only from a search. A cell that holds the hash, or the key, is refused
//! without another read; a cell that holds a place alone is the smallest. The table is compiled for each kind of cell.
//!
//! A cell stands at the first free slot from its home on, where the home is read from the hash. No cell is ever taken
//! out, so a search can stop at the first free slot. `verification/verus/slot_table` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The slots of a new table.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FIRST_SIZE: usize = 64;

/// Cells by hash. A `C` with a value that no cell has costs no room for a free slot.
pub struct SlotTable<C> {
    cells: Vec<Option<C>>,
    held: usize,
}

/// The free slot where a search for a hash ended.
pub struct Vacancy {
    at: usize,
    hash: u32,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The hash that a cell stands under.
pub type HashModel<C> = spec_fn(C) -> u32;

/// The most slots whose homes a hash can tell apart.
pub open spec fn most() -> int { 0x1_0000_0000 }

/// Where the search for a hash starts.
pub open spec fn home(hash: u32, size: int) -> int { (hash & ((size - 1) as u32)) as int }

/// Cell `at` is met on the way from `from` to `to`, `to` not included, where the last cell is followed by the first.
pub open spec fn on_the_way(from: int, at: int, to: int) -> bool {
    if from <= to { from <= at < to } else { from <= at || at < to }
}

/// The cells from `from` to `at`.
pub open spec fn steps(from: int, at: int, size: int) -> int { if from <= at { at - from } else { at + size - from } }

spec fn taken<C>(cells: Seq<Option<C>>, at: int) -> bool { cells[at] is Some }

/// Every slot from `from` to `to` is taken.
spec fn full_between<C>(cells: Seq<Option<C>>, from: int, to: int) -> bool {
    forall|at: int| 0 <= at < cells.len() && on_the_way(from, at, to) ==> #[trigger] taken(cells, at)
}

/// No free slot stands before a cell on its way from home. `of` is the hash that a cell stands under.
spec fn reached<C>(of: spec_fn(C) -> u32, cells: Seq<Option<C>>) -> bool {
    forall|at: int| 0 <= at < cells.len() && #[trigger] taken(cells, at)
        ==> full_between(cells, home(of(cells[at]->0), cells.len() as int), at)
}

/// How many of the first `to` slots are taken.
#[verifier::opaque]
spec fn count<C>(cells: Seq<Option<C>>, to: nat) -> nat
    decreases to,
{
    if to == 0 { 0 } else { count(cells, (to - 1) as nat) + if taken(cells, to - 1) { 1nat } else { 0 } }
}

spec fn stored<C>(cells: Seq<Option<C>>, to: int, cell: C) -> bool {
    exists|at: int| 0 <= at < to && #[trigger] taken(cells, at) && cells[at]->0 == cell
}

impl<C> SlotTable<C> {
    /// A search in this table ends, and it meets every cell stored under its hash, where `of` gives a cell's hash.
    pub closed spec fn sound(&self, of: spec_fn(C) -> u32) -> bool {
        &&& 0 < self.cells@.len() <= most()
        &&& reached(of, self.cells@)
        &&& self.held == count(self.cells@, self.cells@.len())
        &&& self.held < self.cells@.len()
    }

    /// `cell` is stored.
    pub closed spec fn holds(&self, cell: C) -> bool { stored(self.cells@, self.cells@.len() as int, cell) }

    pub closed spec fn size(&self) -> nat { self.cells@.len() }

    /// How many cells are stored.
    pub closed spec fn pairs(&self) -> nat { self.held as nat }

    /// `vacancy` is where this table takes a new cell under the hash of `vacancy`.
    pub closed spec fn takes(&self, vacancy: Vacancy) -> bool {
        &&& vacancy.at < self.cells@.len()
        &&& !taken(self.cells@, vacancy.at as int)
        &&& self.leads_to(vacancy)
    }

    /// A search under the hash of `vacancy` comes to the slot of `vacancy`. It stays so when another cell is stored.
    pub closed spec fn leads_to(&self, vacancy: Vacancy) -> bool {
        full_between(self.cells@, home(vacancy.hash, self.cells@.len() as int), vacancy.at as int)
    }
}

impl Vacancy {
    pub closed spec fn under(&self) -> u32 { self.hash }
}

proof fn counted<C>(cells: Seq<Option<C>>, to: nat)
    requires to <= cells.len(),
    ensures
        count(cells, to) <= to,
        (forall|at: int| 0 <= at < to ==> #[trigger] taken(cells, at)) ==> count(cells, to) == to,
    decreases to,
{
    reveal(count);
    if to > 0 {
        counted(cells, (to - 1) as nat);
        if forall|at: int| 0 <= at < to ==> #[trigger] taken(cells, at) { assert(taken(cells, to - 1)); }
    }
}

proof fn counted_one_more<C>(cells: Seq<Option<C>>, at: int, cell: C, to: nat)
    requires 0 <= at < cells.len(), !taken(cells, at), to <= cells.len(),
    ensures count(cells.update(at, Some(cell)), to) == count(cells, to) + if at < to { 1nat } else { 0 },
    decreases to,
{
    reveal(count);
    if to > 0 {
        counted_one_more(cells, at, cell, (to - 1) as nat);
        if to - 1 != at { assert(cells.update(at, Some(cell))[to - 1] == cells[to - 1]); }
    }
}

proof fn counted_none<C>(cells: Seq<Option<C>>, to: nat)
    requires to <= cells.len(), forall|at: int| 0 <= at < to ==> !#[trigger] taken(cells, at),
    ensures count(cells, to) == 0,
    decreases to,
{
    reveal(count);
    if to > 0 { counted_none(cells, (to - 1) as nat); assert(!taken(cells, to - 1)); }
}

/// A walk that has met only pairs has not met every cell.
proof fn a_walk_ends<C>(cells: Seq<Option<C>>, from: int, at: int)
    requires
        0 <= from < cells.len(), 0 <= at < cells.len(),
        full_between(cells, from, at), taken(cells, at),
        count(cells, cells.len()) < cells.len(),
    ensures steps(from, at, cells.len() as int) + 1 < cells.len(),
{
    if steps(from, at, cells.len() as int) + 1 >= cells.len() {
        assert forall|other: int| 0 <= other < cells.len() implies #[trigger] taken(cells, other) by {
            if other != at { assert(on_the_way(from, other, at)); }
        }
        counted(cells, cells.len());
    }
}

/// A pair that is reached from the home where a walk started stands on that walk, before its vacant end.
proof fn a_vacant_cell_ends_the_search<C>(cells: Seq<Option<C>>, from: int, end: int, at: int)
    requires
        0 <= from < cells.len(), 0 <= end < cells.len(), 0 <= at < cells.len(),
        !taken(cells, end), taken(cells, at), full_between(cells, from, at),
    ensures on_the_way(from, at, end),
{
    if !on_the_way(from, at, end) {
        assert(on_the_way(from, end, at));
        assert(taken(cells, end));
    }
}

}

/// The cell where the search for `hash` starts.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(at =>
    requires 0 < size <= most(),
    ensures at == home(hash, size as int), at < size,
))]
fn home_of(hash: u32, size: usize) -> usize {
    let mask = (size - 1) as u32;
    #[cfg(verus_keep_ghost)]
    proof! { assert(hash & mask <= mask) by (bit_vector); }
    (hash & mask) as usize
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    requires at < size,
    ensures next == if at + 1 == size { 0 } else { at + 1 },
))]
fn after(at: usize, size: usize) -> usize { if at + 1 == size { 0 } else { at + 1 } }

#[cfg_attr(verus_keep_ghost, verus_spec(cells =>
    ensures cells@.len() == size, forall|at: int| 0 <= at < size ==> !#[trigger] taken(cells@, at),
))]
fn vacant_cells<C>(size: usize) -> Vec<Option<C>> {
    let mut cells: Vec<Option<C>> = Vec::with_capacity(size);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant cells@.len() <= size, forall|at: int| 0 <= at < cells@.len() ==> !#[trigger] taken(cells@, at),
        decreases size - cells@.len(),
    ))]
    while cells.len() < size {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = cells@; }
        cells.push(None);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| 0 <= at < cells@.len() implies !#[trigger] taken(cells@, at) by {
                if at < before.len() { assert(!taken(before, at)); }
            }
        }
    }
    cells
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Vacancy {
    /// The hash that was searched for.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(hash => ensures hash == self.under()))]
    pub fn hash(&self) -> u32 { self.hash }
}

/// How many slots hold `cells` cells and stay less than six tenths full, or `None` when a hash can not tell that many
/// homes apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(size) ==> {
            &&& 0 < size <= most() && cells + 1 < size
            &&& FIRST_SIZE <= size && cells * 10 < size * 6
            &&& size == FIRST_SIZE || size * 3 <= cells * 10
        },
        out is None ==> cells * 10 > 0x8000_0000 * 6 || cells * 20 > usize::MAX * 6,
))]
pub fn size_for(cells: u32) -> Option<usize> {
    let mut size = FIRST_SIZE;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            FIRST_SIZE <= size <= most(),
            size == FIRST_SIZE || size * 3 <= cells * 10,
        decreases most() - size,
    ))]
    while size as u64 * 6 <= cells as u64 * 10 {
        if size as u64 > 0x8000_0000 { return None; }
        let Some(more) = size.checked_mul(2) else { return None; };
        size = more;
    }
    Some(size)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<C: Copy> SlotTable<C> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|of: spec_fn(C) -> u32| #[trigger] out.sound(of), out.pairs() == 0, out.size() == FIRST_SIZE,
            forall|cell: C| !#[trigger] out.holds(cell),
    ))]
    pub fn new() -> Self { Self::sized(FIRST_SIZE) }

    /// An empty table of `size` slots.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires 0 < size <= most(),
        ensures
            forall|of: spec_fn(C) -> u32| #[trigger] out.sound(of), out.pairs() == 0, out.size() == size,
            forall|cell: C| !#[trigger] out.holds(cell),
    ))]
    pub fn sized(size: usize) -> Self {
        let cells = vacant_cells(size);
        #[cfg(verus_keep_ghost)]
        proof! { counted_none(cells@, cells@.len()); }
        Self { cells, held: 0 }
    }

    /// The stored cell that `same` accepts, or the vacancy for one when `same` accepts none that is stored under `hash`.
    /// A walk also meets cells of other hashes, so `same` must tell a wanted cell from every other one.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires exists|of: HashModel<C>| self.sound(of), forall|cell: C| #[trigger] call_requires(same, (cell,)),
        ensures
            out matches Ok(cell) ==> self.holds(cell) && call_ensures(same, (cell,), true),
            out matches Err(vacancy) ==> {
                &&& self.takes(vacancy) && self.leads_to(vacancy) && vacancy.under() == hash
                &&& forall|of: HashModel<C>| #[trigger] self.sound(of) ==>
                    forall|cell: C| #[trigger] self.holds(cell) && of(cell) == hash ==> call_ensures(same, (cell,), false)
            },
    ))]
    pub fn find<S: Fn(C) -> bool>(&self, hash: u32, same: S) -> Result<C, Vacancy> {
        let size = self.cells.len();
        let mut at = home_of(hash, size);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost from = at as int; }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                exists|of: HashModel<C>| self.sound(of), size == self.cells@.len(), from == home(hash, size as int), 0 <= from < size, at < size,
                forall|cell: C| #[trigger] call_requires(same, (cell,)),
                full_between(self.cells@, from, at as int),
                forall|met: int| 0 <= met < size && on_the_way(from, met, at as int) && #[trigger] taken(self.cells@, met)
                    ==> call_ensures(same, (self.cells@[met]->0,), false),
            ensures !taken(self.cells@, at as int),
            decreases size - steps(from, at as int, size as int),
        ))]
        loop {
            let Some(cell) = self.cells[at] else { break };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(taken(self.cells@, at as int));
                a_walk_ends(self.cells@, from, at as int);
            }
            if same(cell) { return Ok(cell); }
            at = after(at, size);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(!taken(self.cells@, at as int));
            assert forall|of: HashModel<C>| #[trigger] self.sound(of) implies
                forall|cell: C| #[trigger] self.holds(cell) && of(cell) == hash
                    ==> call_ensures(same, (cell,), false) by {
                assert forall|cell: C| #[trigger] self.holds(cell) && of(cell) == hash
                    implies call_ensures(same, (cell,), false) by {
                    let met = choose|met: int| 0 <= met < size && #[trigger] taken(self.cells@, met)
                        && self.cells@[met]->0 == cell;
                    a_vacant_cell_ends_the_search(self.cells@, from, at as int, met);
                }
            }
        }
        Err(Vacancy { at, hash })
    }

    /// The first free slot for `hash`, whatever is stored under it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires exists|of: HashModel<C>| self.sound(of),
        ensures self.takes(out), self.leads_to(out), out.under() == hash,
    ))]
    fn vacancy(&self, hash: u32) -> Vacancy {
        let size = self.cells.len();
        let mut at = home_of(hash, size);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost from = at as int; }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                exists|of: HashModel<C>| self.sound(of), size == self.cells@.len(), from == home(hash, size as int), 0 <= from < size, at < size,
                full_between(self.cells@, from, at as int),
            decreases size - steps(from, at as int, size as int),
        ))]
        while self.cells[at].is_some() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(taken(self.cells@, at as int));
                a_walk_ends(self.cells@, from, at as int);
            }
            at = after(at, size);
        }
        Vacancy { at, hash }
    }

    /// Stores `cell` where the search for its key ended, and says whether it did. It refuses a slot that another cell has
    /// taken since the search, and the last free slot, without which a search would not end. The owner grows a
    /// [`Self::crowded`] table before the next cell.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(stored =>
        with Ghost(of): Ghost<HashModel<C>>
        requires old(self).sound(of), old(self).leads_to(vacancy), of(cell) == vacancy.under(),
        ensures
            stored == (old(self).takes(vacancy) && old(self).pairs() + 1 < old(self).size()),
            !stored ==> *final(self) == *old(self),
            stored ==> {
                &&& final(self).sound(of) && final(self).size() == old(self).size()
                &&& final(self).pairs() == old(self).pairs() + 1
                &&& forall|other: C| #[trigger] final(self).holds(other) <==> old(self).holds(other) || other == cell
                &&& forall|o: HashModel<C>| #[trigger] old(self).sound(o) && o(cell) == vacancy.under()
                    ==> final(self).sound(o)
            },
            forall|other: Vacancy| old(self).leads_to(other) ==> #[trigger] final(self).leads_to(other),
    ))]
    pub fn store(&mut self, vacancy: Vacancy, cell: C) -> bool {
        let Vacancy { at, hash: _ } = vacancy;
        let slots = self.cells.len();
        if at >= slots || self.cells[at].is_some() || self.held + 1 >= slots { return false; }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self.cells@; let ghost size = before.len() as int; }
        self.cells[at] = Some(cell);
        self.held = self.held + 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            let now = self.cells@;
            assert(now =~= before.update(at as int, Some(cell)));
            counted_one_more(before, at as int, cell, before.len());
            assert forall|met: int| 0 <= met < size implies
                #[trigger] taken(now, met) == (taken(before, met) || met == at) by {}
            assert forall|o: HashModel<C>| #[trigger] old(self).sound(o) && o(cell) == vacancy.under()
                implies self.sound(o) by {
                assert forall|met: int| 0 <= met < size && #[trigger] taken(now, met) implies
                    full_between(now, home(o(now[met]->0), size), met) by {
                    if met != at { assert(taken(before, met)); }
                    assert forall|other: int| 0 <= other < size && on_the_way(home(o(now[met]->0), size), other, met) implies
                        #[trigger] taken(now, other) by { assert(taken(before, other)); }
                }
            }
            assert forall|other: Vacancy| old(self).leads_to(other) implies #[trigger] self.leads_to(other) by {
                assert forall|met: int| 0 <= met < size && on_the_way(home(other.hash, size), met, other.at as int) implies
                    #[trigger] taken(now, met) by { assert(taken(before, met)); }
            }
            assert forall|other: C| stored(now, size, other) <==> stored(before, size, other) || other == cell by {
                if stored(now, size, other) {
                    let met = choose|met: int| 0 <= met < size && #[trigger] taken(now, met) && now[met]->0 == other;
                    if met != at { assert(taken(before, met)); }
                }
                if stored(before, size, other) {
                    let met = choose|met: int| 0 <= met < size && #[trigger] taken(before, met) && before[met]->0 == other;
                    assert(taken(now, met));
                }
                assert(taken(now, at as int));
            }
        }
        true
    }

    /// How many slots there are, each an `Option<C>`.
    #[cfg_attr(verus_keep_ghost, verus_spec(size => ensures size == self.size()))]
    pub fn slots(&self) -> usize { self.cells.len() }

    /// Whether seven of ten slots are taken, so that the owner has to grow the table.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires exists|of: spec_fn(C) -> u32| self.sound(of),
        ensures
            out <==> self.pairs() * 10 >= self.size() * 7,
            !out && self.size() >= 10 ==> self.pairs() + 1 < self.size(),
    ))]
    pub fn crowded(&self) -> bool { self.held as u64 * 10 >= self.cells.len() as u64 * 7 }

    /// The same cells in twice the slots, or `None` when a hash can not tell that many homes apart. `hash_of` gives the
    /// hash that a stored cell was searched for with.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            exists|of: HashModel<C>| self.sound(of)
                && forall|cell: C, hash: u32| #[trigger] call_ensures(hash_of, (cell,), hash) && self.holds(cell) ==> hash == of(cell),
            forall|cell: C| #[trigger] call_requires(hash_of, (cell,)),
        ensures out matches Some(wide) ==> {
            &&& wide.size() == 2 * self.size() && wide.pairs() == self.pairs()
            &&& forall|cell: C| #[trigger] wide.holds(cell) <==> self.holds(cell)
            &&& forall|of: HashModel<C>| #[trigger] self.sound(of)
                && (forall|cell: C, hash: u32| #[trigger] call_ensures(hash_of, (cell,), hash) && self.holds(cell) ==> hash == of(cell))
                ==> wide.sound(of)
        },
    ))]
    pub fn doubled<H: Fn(C) -> u32>(&self, hash_of: H) -> Option<Self> {
        let size = self.cells.len();
        let Some(room) = size.checked_mul(2) else { return None; };
        if room as u64 > 0x1_0000_0000 { return None; }
        let mut wide = Self::sized(room);
        let mut at = 0;
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost w_of = choose|of: HashModel<C>| self.sound(of)
                && forall|cell: C, hash: u32| #[trigger] call_ensures(hash_of, (cell,), hash) && self.holds(cell) ==> hash == of(cell);
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(count(self.cells@, 0) == 0) by { reveal(count); } }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.sound(w_of),
                forall|cell: C, hash: u32| #[trigger] call_ensures(hash_of, (cell,), hash) && self.holds(cell) ==> hash == w_of(cell),
                size == self.cells@.len(), at <= size,
                forall|cell: C| #[trigger] call_requires(hash_of, (cell,)),
                wide.sound(w_of), wide.size() == 2 * size, wide.pairs() == count(self.cells@, at as nat),
                forall|cell: C| #[trigger] wide.holds(cell) <==> stored(self.cells@, at as int, cell),
                forall|of: HashModel<C>| #[trigger] self.sound(of)
                    && (forall|cell: C, hash: u32| #[trigger] call_ensures(hash_of, (cell,), hash) && self.holds(cell) ==> hash == of(cell))
                    ==> wide.sound(of),
            decreases size - at,
        ))]
        while at < size {
            #[cfg(verus_keep_ghost)]
            proof! { counted(self.cells@, at as nat); }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = wide; }
            if let Some(cell) = self.cells[at] {
                #[cfg(verus_keep_ghost)]
                proof! { assert(taken(self.cells@, at as int)); assert(self.holds(cell)); }
                let hash = hash_of(cell);
                let vacancy = wide.vacancy(hash);
                #[cfg(verus_keep_ghost)]
                proof_with! { Ghost(w_of) }
                let kept = wide.store(vacancy, cell);
                if !kept { return None; }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                let cells = self.cells@;
                assert(count(cells, (at + 1) as nat) == count(cells, at as nat) + if taken(cells, at as int) { 1nat } else { 0 })
                    by { reveal(count); }
                assert forall|cell: C| #[trigger] wide.holds(cell) <==> stored(cells, at + 1, cell) by {
                    assert(before.holds(cell) <==> stored(cells, at as int, cell));
                    if stored(cells, at + 1, cell) {
                        let met = choose|met: int| 0 <= met < at + 1 && #[trigger] taken(cells, met) && cells[met]->0 == cell;
                        if met < at { assert(taken(cells, met)); }
                    }
                }
            }
            at = at + 1;
        }
        Some(wide)
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn mixed(word: u64) -> u64 {
    let a = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9u64);
    let b = (a ^ (a >> 27)).wrapping_mul(0x94d0_49bb_1331_11ebu64);
    b ^ (b >> 31)
}

#[verifier::opaque]
pub open spec fn prefix_hash(bytes: Seq<u8>, count: int) -> u64
    decreases count,
{
    if count <= 0 { 0xcbf2_9ce4_8422_2325u64 }
    else { (prefix_hash(bytes, count - 1) ^ (bytes[count - 1] as u64)).wrapping_mul(0x0000_0100_0000_01b3u64) }
}

pub open spec fn folded(hash: u64) -> u64 { hash ^ (hash >> 33) }
}

/// A hash of a word whose low bits depend on all of it.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mixed(word)))]
pub fn word_hash(word: u64) -> u64 {
    let word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    word ^ (word >> 31)
}

/// A hash of bytes.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == folded(prefix_hash(bytes@, bytes@.len() as int))))]
pub fn bytes_hash(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(hash == prefix_hash(bytes@, 0)) by { reveal(prefix_hash); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= bytes@.len(), hash == prefix_hash(bytes@, at as int),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        hash = (hash ^ bytes[at] as u64).wrapping_mul(0x0000_0100_0000_01b3);
        at = at + 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(prefix_hash);
            assert(prefix_hash(bytes@, at as int) ==
                (prefix_hash(bytes@, at - 1) ^ (bytes@[at - 1] as u64)).wrapping_mul(0x0000_0100_0000_01b3u64));
        }
    }
    hash ^ (hash >> 33)
}

/// The hash of a key of several parts, from the hash of the parts before and of the next one.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (((before << 5) | (before >> 59)).wrapping_mul(0x517c_c1b7_2722_0a95u64) ^ next)))]
pub fn joined_hash(before: u64, next: u64) -> u64 {
    ((before << 5) | (before >> 59)).wrapping_mul(0x517c_c1b7_2722_0a95) ^ next
}

/// The hash a [`SlotTable`] keeps, from both halves of a wide one.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (((wide ^ (wide >> 32)) & 0xffff_ffff) as u32)))]
pub fn slot_hash(wide: u64) -> u32 {
    let low = (wide ^ (wide >> 32)) & 0xffff_ffff;
    #[cfg(verus_keep_ghost)]
    proof! { assert((wide ^ (wide >> 32)) & 0xffff_ffff <= 0xffff_ffff) by (bit_vector); }
    low as u32
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// Cells are places alone, so the walk meets places of other hashes and growth reads the hash from the key.
    fn filled(keys: &[u64], hash: impl Fn(u64) -> u32) -> (SlotTable<usize>, Vec<u64>) {
        let mut table = SlotTable::new();
        let mut kept: Vec<u64> = Vec::new();
        for &key in keys {
            let Err(vacancy) = table.find(hash(key), |place: usize| kept[place] == key) else { continue };
            assert_eq!(vacancy.hash(), hash(key));
            assert!(table.store(vacancy, kept.len()));
            kept.push(key);
            if table.crowded() { table = table.doubled(|place: usize| hash(kept[place])).unwrap(); }
        }
        (table, kept)
    }

    #[test]
    fn a_key_is_stored_once_and_found_after_the_table_grew() {
        let keys: Vec<u64> = (0..3000).map(|key| key % 1000 * 7).collect();
        let hashes: [fn(u64) -> u32; 3] = [|key| slot_hash(word_hash(key)), |_| u32::MAX, |key| 63 + (key as u32 & 1)];
        for hash in hashes {
            let (table, kept) = filled(&keys, hash);
            assert_eq!(kept, (0..1000).map(|key| key * 7).collect::<Vec<u64>>());
            for (place, &key) in kept.iter().enumerate() {
                assert_eq!(table.find(hash(key), |place: usize| kept[place] == key).ok(), Some(place));
            }
            assert!(table.find(hash(1), |place: usize| kept[place] == 1).is_err());
        }
    }

    /// Two searches end at one slot, and the second cell does not replace the first.
    #[test]
    fn a_slot_that_was_taken_since_the_search_is_refused() {
        let mut table = SlotTable::new();
        assert_eq!((table.slots(), table.held), (64, 0));
        let (Err(first), Err(second)) = (table.find(7, |cell: u32| cell == 1), table.find(7, |cell: u32| cell == 2)) else {
            panic!("A new table has a cell")
        };
        assert!(table.store(first, 1));
        assert!(!table.store(second, 2));
        assert_eq!(table.find(7, |cell| cell == 1).ok(), Some(1));
        assert!(table.find(7, |cell| cell == 2).is_err());
    }

    #[test]
    fn a_sized_table_takes_its_cells_without_growth() {
        assert_eq!([0, 38, 39, 76, 77].map(|cells| size_for(cells).unwrap()), [64, 64, 128, 128, 256]);
        assert_eq!(size_for(1_288_490_188), Some(1 << 31));
        assert_eq!(size_for(1_288_490_189), usize::try_from(1u64 << 32).ok());
        assert_eq!(size_for(2_576_980_377), usize::try_from(1u64 << 32).ok());
        assert_eq!(size_for(2_576_980_378), None);
        let mut table = SlotTable::sized(size_for(76).unwrap());
        for cell in 0..76u32 {
            let Err(vacancy) = table.find(cell % 9, |other| other == cell) else { panic!("{cell} was not stored") };
            assert!(table.store(vacancy, cell));
            assert!(!table.crowded());
        }
        for cell in 0..76u32 { assert_eq!(table.find(cell % 9, |other| other == cell).ok(), Some(cell)); }
    }

    #[test]
    fn growth_starts_at_seven_tenths() {
        let mut table = SlotTable::sized(10);
        for cell in 0..8u32 {
            assert_eq!(table.crowded(), cell >= 7);
            let Err(vacancy) = table.find(cell, |other| other == cell) else { panic!("duplicate cell") };
            assert!(table.store(vacancy, cell));
        }
    }
}
