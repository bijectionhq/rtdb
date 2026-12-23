//! A table that finds a small number, a place, by the hash of the key that the place stands for.
//!
//! The owner keeps the keys. [`SlotTable`] keeps the pairs of hash and place, and [`SlotTable::find`] asks the owner
//! whether a place holds the wanted key, only for a place stored under the wanted hash. It answers with that place, or
//! it says that no such place is stored and gives the [`Vacancy`] where one can go. A `Vacancy` comes only from a search.
//!
//! A pair stands at the first free cell from its home on, where the home is read from the hash. No pair is ever taken
//! out, so a search can stop at the first vacant cell. A grown table moves the pairs without the keys.
//! `verification/verus/slot_table` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The place of a cell that holds no pair.
const VACANT: u32 = u32::MAX;

/// The cells of a new table.
const FIRST_SIZE: usize = 64;

/// One pair, or none where the place is [`VACANT`].
#[derive(Clone, Copy)]
pub struct Cell {
    hash: u32,
    place: u32,
}

/// Places by hash.
pub struct SlotTable {
    cells: Vec<Cell>,
    held: usize,
}

/// The free cell where a search for a hash ended.
pub struct Vacancy {
    at: usize,
    hash: u32,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The most cells whose homes a hash can tell apart.
pub open spec fn most() -> int { 0x1_0000_0000 }

/// Where the search for a hash starts.
pub open spec fn home(hash: u32, size: int) -> int { (hash & ((size - 1) as u32)) as int }

/// Cell `at` is met on the way from `from` to `to`, `to` not included, where the last cell is followed by the first.
pub open spec fn on_the_way(from: int, at: int, to: int) -> bool {
    if from <= to { from <= at < to } else { from <= at || at < to }
}

/// The cells from `from` to `at`.
pub open spec fn steps(from: int, at: int, size: int) -> int { if from <= at { at - from } else { at + size - from } }

spec fn taken(cells: Seq<Cell>, at: int) -> bool { cells[at].place != VACANT }

/// Every cell from `from` to `to` holds a pair.
spec fn full_between(cells: Seq<Cell>, from: int, to: int) -> bool {
    forall|at: int| 0 <= at < cells.len() && on_the_way(from, at, to) ==> #[trigger] taken(cells, at)
}

/// No vacant cell stands before a pair on its way from home.
spec fn reached(cells: Seq<Cell>) -> bool {
    forall|at: int| 0 <= at < cells.len() && #[trigger] taken(cells, at)
        ==> full_between(cells, home(cells[at].hash, cells.len() as int), at)
}

/// How many of the first `to` cells hold a pair.
spec fn count(cells: Seq<Cell>, to: nat) -> nat
    decreases to,
{
    if to == 0 { 0 } else { count(cells, (to - 1) as nat) + if taken(cells, to - 1) { 1nat } else { 0 } }
}

spec fn stored(cells: Seq<Cell>, to: int, hash: u32, place: u32) -> bool {
    exists|at: int| 0 <= at < to && #[trigger] taken(cells, at) && cells[at].hash == hash && cells[at].place == place
}

impl SlotTable {
    /// A search in this table ends, and it meets every pair stored under its hash.
    pub closed spec fn sound(&self) -> bool {
        &&& 0 < self.cells@.len() <= most()
        &&& reached(self.cells@)
        &&& self.held == count(self.cells@, self.cells@.len())
        &&& self.held < self.cells@.len()
    }

    /// `place` is stored under `hash`.
    pub closed spec fn holds(&self, hash: u32, place: u32) -> bool {
        stored(self.cells@, self.cells@.len() as int, hash, place)
    }

    pub closed spec fn size(&self) -> nat { self.cells@.len() }

    pub closed spec fn pairs(&self) -> nat { self.held as nat }

    /// `vacancy` is where this table takes a new pair under the hash of `vacancy`.
    pub closed spec fn takes(&self, vacancy: Vacancy) -> bool {
        &&& vacancy.at < self.cells@.len()
        &&& !taken(self.cells@, vacancy.at as int)
        &&& full_between(self.cells@, home(vacancy.hash, self.cells@.len() as int), vacancy.at as int)
    }
}

impl Vacancy {
    pub closed spec fn under(&self) -> u32 { self.hash }
}

proof fn counted(cells: Seq<Cell>, to: nat)
    requires to <= cells.len(),
    ensures
        count(cells, to) <= to,
        (forall|at: int| 0 <= at < to ==> #[trigger] taken(cells, at)) ==> count(cells, to) == to,
    decreases to,
{
    if to > 0 {
        counted(cells, (to - 1) as nat);
        if forall|at: int| 0 <= at < to ==> #[trigger] taken(cells, at) { assert(taken(cells, to - 1)); }
    }
}

proof fn counted_one_more(cells: Seq<Cell>, at: int, cell: Cell, to: nat)
    requires 0 <= at < cells.len(), !taken(cells, at), cell.place != VACANT, to <= cells.len(),
    ensures count(cells.update(at, cell), to) == count(cells, to) + if at < to { 1nat } else { 0 },
    decreases to,
{
    if to > 0 {
        counted_one_more(cells, at, cell, (to - 1) as nat);
        if to - 1 != at { assert(cells.update(at, cell)[to - 1] == cells[to - 1]); }
    }
}

proof fn counted_none(cells: Seq<Cell>, to: nat)
    requires to <= cells.len(), forall|at: int| 0 <= at < to ==> !#[trigger] taken(cells, at),
    ensures count(cells, to) == 0,
    decreases to,
{
    if to > 0 { counted_none(cells, (to - 1) as nat); assert(!taken(cells, to - 1)); }
}

/// A walk that has met only pairs has not met every cell.
proof fn a_walk_ends(cells: Seq<Cell>, from: int, at: int)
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
proof fn a_vacant_cell_ends_the_search(cells: Seq<Cell>, from: int, end: int, at: int)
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
fn vacant_cells(size: usize) -> Vec<Cell> {
    let mut cells: Vec<Cell> = Vec::with_capacity(size);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant cells@.len() <= size, forall|at: int| 0 <= at < cells@.len() ==> !#[trigger] taken(cells@, at),
        decreases size - cells@.len(),
    ))]
    while cells.len() < size { cells.push(Cell { hash: 0, place: VACANT }); }
    cells
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SlotTable {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.sound(), out.pairs() == 0, forall|hash: u32, place: u32| !#[trigger] out.holds(hash, place),
    ))]
    pub fn new() -> Self { Self::sized(FIRST_SIZE) }

    /// How many cells hold `pairs` pairs and stay less than six tenths full, or `None` when a hash can not tell that
    /// many homes apart.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Some(size) ==> 0 < size <= most() && pairs + 1 < size,
    ))]
    pub fn size_for(pairs: u32) -> Option<usize> {
        let mut size = FIRST_SIZE;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant FIRST_SIZE <= size <= most(),
            decreases most() - size,
        ))]
        while size as u64 * 6 <= pairs as u64 * 10 {
            if size as u64 > 0x8000_0000 { return None; }
            let Some(more) = size.checked_mul(2) else { return None; };
            size = more;
        }
        Some(size)
    }

    /// An empty table of `size` cells.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires 0 < size <= most(),
        ensures
            out.sound(), out.pairs() == 0, out.size() == size,
            forall|hash: u32, place: u32| !#[trigger] out.holds(hash, place),
    ))]
    pub fn sized(size: usize) -> Self {
        let cells = vacant_cells(size);
        #[cfg(verus_keep_ghost)]
        proof! { counted_none(cells@, cells@.len()); }
        Self { cells, held: 0 }
    }

    /// The place stored under `hash` that `same` accepts, or the vacancy for one when `same` accepts none of them.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(), forall|place: u32| #[trigger] call_requires(same, (place,)),
        ensures
            out matches Ok(place) ==> self.holds(hash, place) && call_ensures(same, (place,), true),
            out matches Err(vacancy) ==> {
                &&& self.takes(vacancy) && vacancy.under() == hash
                &&& forall|place: u32| #[trigger] self.holds(hash, place) ==> call_ensures(same, (place,), false)
            },
    ))]
    pub fn find(&self, hash: u32, same: impl Fn(u32) -> bool) -> Result<u32, Vacancy> {
        let size = self.cells.len();
        let mut at = home_of(hash, size);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost from = at as int; }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.sound(), size == self.cells@.len(), from == home(hash, size as int), 0 <= from < size, at < size,
                forall|place: u32| #[trigger] call_requires(same, (place,)),
                full_between(self.cells@, from, at as int),
                forall|met: int| 0 <= met < size && on_the_way(from, met, at as int) && #[trigger] taken(self.cells@, met)
                    && self.cells@[met].hash == hash ==> call_ensures(same, (self.cells@[met].place,), false),
            decreases size - steps(from, at as int, size as int),
        ))]
        while self.cells[at].place != VACANT {
            let cell = self.cells[at];
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(taken(self.cells@, at as int));
                a_walk_ends(self.cells@, from, at as int);
            }
            if cell.hash == hash && same(cell.place) { return Ok(cell.place); }
            at = after(at, size);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(!taken(self.cells@, at as int));
            assert forall|place: u32| #[trigger] self.holds(hash, place) implies call_ensures(same, (place,), false) by {
                let met = choose|met: int| 0 <= met < size && #[trigger] taken(self.cells@, met)
                    && self.cells@[met].hash == hash && self.cells@[met].place == place;
                a_vacant_cell_ends_the_search(self.cells@, from, at as int, met);
            }
        }
        Err(Vacancy { at, hash })
    }

    /// The first vacant cell for `hash`, whatever is stored under it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures self.takes(out), out.under() == hash,
    ))]
    fn vacancy(&self, hash: u32) -> Vacancy {
        let size = self.cells.len();
        let mut at = home_of(hash, size);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost from = at as int; }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.sound(), size == self.cells@.len(), from == home(hash, size as int), 0 <= from < size, at < size,
                full_between(self.cells@, from, at as int),
            decreases size - steps(from, at as int, size as int),
        ))]
        while self.cells[at].place != VACANT {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(taken(self.cells@, at as int));
                a_walk_ends(self.cells@, from, at as int);
            }
            at = after(at, size);
        }
        Vacancy { at, hash }
    }

    /// Stores `place` where the search for its key ended. The table stays large enough while the owner grows a
    /// [`Self::crowded`] one before the next pair.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).sound(), old(self).takes(vacancy), place != u32::MAX, old(self).pairs() + 1 < old(self).size(),
        ensures
            final(self).sound(), final(self).size() == old(self).size(), final(self).pairs() == old(self).pairs() + 1,
            forall|hash: u32, other: u32| #[trigger] final(self).holds(hash, other)
                <==> old(self).holds(hash, other) || hash == vacancy.under() && other == place,
    ))]
    pub fn store(&mut self, vacancy: Vacancy, place: u32) {
        let Vacancy { at, hash } = vacancy;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self.cells@; let ghost size = before.len() as int; }
        let cell = Cell { hash, place };
        self.cells[at] = cell;
        self.held = self.held + 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            let now = self.cells@;
            assert(now =~= before.update(at as int, cell));
            counted_one_more(before, at as int, cell, before.len());
            assert forall|met: int| 0 <= met < size implies
                #[trigger] taken(now, met) == (taken(before, met) || met == at) by {}
            assert forall|met: int| 0 <= met < size && #[trigger] taken(now, met) implies
                full_between(now, home(now[met].hash, size), met) by {
                if met != at { assert(taken(before, met)); }
                assert forall|other: int| 0 <= other < size && on_the_way(home(now[met].hash, size), other, met) implies
                    #[trigger] taken(now, other) by { assert(taken(before, other)); }
            }
            assert forall|key: u32, other: u32| stored(now, size, key, other)
                <==> stored(before, size, key, other) || key == hash && other == place by {
                if stored(now, size, key, other) {
                    let met = choose|met: int| 0 <= met < size && #[trigger] taken(now, met)
                        && now[met].hash == key && now[met].place == other;
                    if met != at { assert(taken(before, met)); }
                }
                if stored(before, size, key, other) {
                    let met = choose|met: int| 0 <= met < size && #[trigger] taken(before, met)
                        && before[met].hash == key && before[met].place == other;
                    assert(taken(now, met));
                }
                assert(taken(now, at as int));
            }
        }
    }

    /// How many cells there are, each a [`Cell`].
    #[cfg_attr(verus_keep_ghost, verus_spec(size => ensures size == self.size()))]
    pub fn cells(&self) -> usize { self.cells.len() }

    /// Whether seven of ten cells hold a pair, so that the owner has to grow the table.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures !out && self.size() >= 10 ==> self.pairs() + 1 < self.size(),
    ))]
    pub fn crowded(&self) -> bool { self.held as u64 * 10 >= self.cells.len() as u64 * 7 }

    /// The same pairs in twice the cells, or `None` when a hash can not tell that many homes apart.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures out matches Some(wide) ==> {
            &&& wide.sound() && wide.size() == 2 * self.size() && wide.pairs() == self.pairs()
            &&& forall|hash: u32, place: u32| #[trigger] wide.holds(hash, place) <==> self.holds(hash, place)
        },
    ))]
    pub fn doubled(&self) -> Option<Self> {
        let size = self.cells.len();
        let Some(room) = size.checked_mul(2) else { return None; };
        if room as u64 > 0x1_0000_0000 { return None; }
        let mut wide = Self::sized(room);
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.sound(), size == self.cells@.len(), at <= size,
                wide.sound(), wide.size() == 2 * size, wide.pairs() == count(self.cells@, at as nat),
                forall|hash: u32, place: u32| #[trigger] wide.holds(hash, place)
                    <==> stored(self.cells@, at as int, hash, place),
            decreases size - at,
        ))]
        while at < size {
            let cell = self.cells[at];
            #[cfg(verus_keep_ghost)]
            proof! { counted(self.cells@, at as nat); }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = wide; }
            if cell.place != VACANT {
                let vacancy = wide.vacancy(cell.hash);
                wide.store(vacancy, cell.place);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                let cells = self.cells@;
                assert(taken(cells, at as int) == (cell.place != VACANT));
                assert forall|hash: u32, place: u32| #[trigger] wide.holds(hash, place)
                    <==> stored(cells, at + 1, hash, place) by {
                    assert(before.holds(hash, place) <==> stored(cells, at as int, hash, place));
                    if stored(cells, at + 1, hash, place) {
                        let met = choose|met: int| 0 <= met < at + 1 && #[trigger] taken(cells, met)
                            && cells[met].hash == hash && cells[met].place == place;
                        if met < at { assert(taken(cells, met)); }
                    }
                }
            }
            at = at + 1;
        }
        Some(wide)
    }
}

/// A hash of a word whose low bits depend on all of it.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub fn word_hash(word: u64) -> u64 {
    let word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    word ^ (word >> 31)
}

/// A hash of bytes.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub fn bytes_hash(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= bytes@.len(),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        hash = (hash ^ bytes[at] as u64).wrapping_mul(0x0000_0100_0000_01b3);
        at = at + 1;
    }
    hash ^ (hash >> 33)
}

/// The hash of a key of several parts, from the hash of the parts before and of the next one.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub fn joined_hash(before: u64, next: u64) -> u64 {
    ((before << 5) | (before >> 59)).wrapping_mul(0x517c_c1b7_2722_0a95) ^ next
}

/// The hash a [`SlotTable`] keeps, from both halves of a wide one.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub fn slot_hash(wide: u64) -> u32 {
    let low = (wide ^ (wide >> 32)) & 0xffff_ffff;
    #[cfg(verus_keep_ghost)]
    proof! { assert((wide ^ (wide >> 32)) & 0xffff_ffff <= 0xffff_ffff) by (bit_vector); }
    low as u32
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn filled(keys: &[u64], hash: impl Fn(u64) -> u32) -> (SlotTable, Vec<u64>) {
        let mut table = SlotTable::new();
        let mut kept: Vec<u64> = Vec::new();
        for &key in keys {
            let Err(vacancy) = table.find(hash(key), |place| kept[place as usize] == key) else { continue };
            table.store(vacancy, kept.len() as u32);
            kept.push(key);
            if table.crowded() { table = table.doubled().unwrap(); }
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
                assert_eq!(table.find(hash(key), |place| kept[place as usize] == key).ok(), Some(place as u32));
            }
            assert!(table.find(hash(1), |place| kept[place as usize] == 1).is_err());
        }
    }

    #[test]
    fn a_sized_table_takes_its_pairs_without_growth() {
        assert_eq!([0, 38, 39, 76, 77].map(|pairs| SlotTable::size_for(pairs).unwrap()), [64, 64, 128, 128, 256]);
        let mut table = SlotTable::sized(SlotTable::size_for(76).unwrap());
        for place in 0..76 {
            let Err(vacancy) = table.find(place % 9, |other| other == place) else { panic!("{place} was not stored") };
            table.store(vacancy, place);
            assert!(!table.crowded());
        }
        for place in 0..76 { assert_eq!(table.find(place % 9, |other| other == place).ok(), Some(place)); }
    }

    #[test]
    fn a_search_asks_only_about_places_under_its_hash() {
        let (table, _) = filled(&(0..40).collect::<Vec<_>>(), |key| key as u32 % 5);
        let asked = std::cell::RefCell::new(Vec::new());
        assert!(table.find(3, |place| { asked.borrow_mut().push(place); false }).is_err());
        assert_eq!(asked.into_inner(), (0..8).map(|step| 3 + 5 * step).collect::<Vec<u32>>());
    }
}
