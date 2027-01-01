//! Which part of a spill a row goes to: some neighbouring bits of the hash of its key.
//!
//! How many parts there are is a guess about size and never about the answer. [`Split::of`] checks a guess, and a row's
//! part then depends on its hash alone, so all rows of one key share a part. [`Split::deal`] is the one place that hands the
//! rows of a page to their parts, for a join as for a grouping or a set operation (Lean `Splits.part`). A join may cut its probe side finer than its
//! build side. [`Nesting`] checks the two splits and pairs their parts: while one build part is loaded, every probe row
//! that can match it is read, and each probe part is read once. [`Walk`] takes the pairs in turn and closes a build part
//! only past its last probe part, so its unmatched rows are known then. A part that is too large is split again by
//! [`Split::again`], unless one hash fills it, and each such split leaves fewer bits, so the splitting ends (`laws.rs`
//! `a_step_shrinks_the_work`). `verification/verus/hash_split` mounts this file.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum JoinParts { InvalidMinimum, Oversized, Count(usize) }

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn signed_power(parts: usize) -> bool {
    0 < parts <= i32::MAX && ((parts as u32) & sub(parts as u32, 1)) == 0
}

proof fn double_one_bit(n: u32) by (bit_vector)
    requires n & sub(n, 1) == 0u32,
    ensures add(n, n) & sub(add(n, n), 1) == 0u32,
{}

}

/// Take the first power above the block count, subject to the probe minimum.
/// A doubling into the sign bit would produce a negative signed count, so the minimum wins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is InvalidMinimum <==> !signed_power(minimum),
    out is Oversized <==> (signed_power(minimum) && blocks > i32::MAX),
    out is Count <==> (signed_power(minimum) && blocks <= i32::MAX),
    out matches JoinParts::Count(n) ==> {
        &&& signed_power(n)
        &&& n >= minimum
        &&& if blocks >= 0x4000_0000 { n == minimum }
            else { n > blocks && (n == minimum || n <= 2 * blocks) }
    },
))]
pub(crate) fn join_parts(blocks: usize, minimum: usize) -> JoinParts {
    if minimum == 0 || minimum > i32::MAX as usize { return JoinParts::InvalidMinimum; }
    let mut count = minimum as u32;
    if count & (count - 1) != 0 { return JoinParts::InvalidMinimum; }
    if blocks > i32::MAX as usize { return JoinParts::Oversized; }
    if blocks >= 0x4000_0000 { return JoinParts::Count(minimum); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            signed_power(minimum), blocks < 0x4000_0000,
            minimum <= count <= i32::MAX,
            count & sub(count, 1) == 0,
            count == minimum || count <= 2 * blocks,
        decreases i32::MAX - count,
    ))]
    while (count as usize) <= blocks {
        #[cfg(verus_keep_ghost)]
        proof! { double_one_bit(count); }
        count = count + count;
    }
    JoinParts::Count(count as usize)
}

/// The bits that name a part: `bits` of them, above the lowest `shift`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Split {
    shift: u32,
    bits: u32,
    mask: u32,
}

/// A whole nonempty page for one part, or the positions of each part in page order.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum Deal {
    Whole(usize),
    Rows(Vec<Vec<(usize, usize)>>),
}

/// A build split, and a probe split that cuts the same bits as fine or finer.
#[derive(Clone, Copy)]
pub struct Nesting {
    build: Split,
    probe: Split,
}

/// Whether the rows of a part have different hashes. Rows of one hash share every part, so no split divides them.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hashes {
    first: Option<u32>,
    varied: bool,
}

/// What a walk over the pairs does next.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// Read this probe part beside the loaded build part.
    Probe(usize),
    /// Every probe part of the loaded build part is read.
    Close,
    /// Every build part is closed.
    Done,
}

/// The place of a join in the pairs of its parts.
#[derive(Clone, Copy)]
pub struct Walk {
    nesting: Nesting,
    part: usize,
    turn: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Hashes {
    /// These are the facts of the rows whose hashes are `seen`.
    pub closed spec fn of(self, seen: Seq<u32>) -> bool {
        match self.first {
            None => seen.len() == 0 && !self.varied,
            Some(first) => {
                &&& seen.contains(first)
                &&& self.varied == (exists|at: int| 0 <= at < seen.len() && #[trigger] seen[at] != first)
            },
        }
    }

    pub closed spec fn mixed(self) -> bool { self.varied }

    pub proof fn mixed_rows_differ(self, seen: Seq<u32>)
        requires self.of(seen),
        ensures self.mixed() == (exists|a: int, b: int|
            0 <= a < seen.len() && 0 <= b < seen.len() && #[trigger] seen[a] != #[trigger] seen[b]),
    {
        if let Some(first) = self.first {
            let at = choose|at: int| 0 <= at < seen.len() && seen[at] == first;
            if self.varied {
                let other = choose|other: int| 0 <= other < seen.len() && #[trigger] seen[other] != first;
                assert(seen[at] != seen[other]);
            }
        }
    }
    proof fn beside_of(self, other: Self, out: Self, seen: Seq<u32>, also: Seq<u32>)
        requires
            self.of(seen), other.of(also),
            match (self.first, other.first) {
                (None, _) => out == other,
                (Some(_), None) => out == self,
                (Some(first), Some(theirs)) => out.first == Some(first)
                    && out.varied == (self.varied || other.varied || first != theirs),
            },
        ensures out.of(seen + also),
    {
        let all = seen + also;
        if self.first is None {
            assert(all =~= also);
        } else if other.first is None {
            assert(all =~= seen);
        } else {
            let first = self.first->Some_0;
            let theirs = other.first->Some_0;
            let at = choose|at: int| 0 <= at < seen.len() && seen[at] == first;
            assert(all[at] == first);
            let place = choose|place: int| 0 <= place < also.len() && also[place] == theirs;
            assert(all[seen.len() + place] == theirs);
            if self.varied {
                let far = choose|far: int| 0 <= far < seen.len() && #[trigger] seen[far] != first;
                assert(all[far] != first);
            }
            if other.varied {
                let far = choose|far: int| 0 <= far < also.len() && #[trigger] also[far] != theirs;
                assert(all[seen.len() + far] == also[far]);
            }
            assert forall|far: int| 0 <= far < all.len() && #[trigger] all[far] != first implies
                self.varied || other.varied || first != theirs by {
                if far < seen.len() { assert(seen[far] != first); } else { assert(also[far - seen.len()] == all[far]); }
            }
        }
    }
}

impl Walk {
    pub closed spec fn sound(self) -> bool {
        &&& self.nesting.sound()
        &&& self.part <= self.nesting.build.count() && self.turn <= self.nesting.turns_of()
        &&& self.part == self.nesting.build.count() ==> self.turn == 0
    }

    pub closed spec fn nesting(self) -> Nesting { self.nesting }

    /// The build part, and how many of its probe parts are read.
    pub closed spec fn place(self) -> (nat, nat) { (self.part as nat, self.turn as nat) }

    pub open spec fn step_of(self) -> Step {
        let (part, turn) = self.place();
        if part == self.nesting().build().count() {
            Step::Done
        } else if turn == self.nesting().turns_of() {
            Step::Close
        } else {
            Step::Probe(self.nesting().read_at(part, turn) as usize)
        }
    }
}

impl Split {
    /// The split names bits that a hash has.
    pub closed spec fn sound(self) -> bool {
        self.bits < 32 && self.shift < 32 && self.shift + self.bits <= 32 && self.mask == sub(1u32 << self.bits, 1)
    }

    /// The rows of one part among the first `count` rows of a page, in the order of the page.
    #[verifier::opaque]
    pub open spec fn dealt(self, page: usize, hashes: Seq<u32>, part: nat, count: int) -> Seq<(usize, usize)>
        decreases count,
    {
        if count <= 0 {
            Seq::empty()
        } else if self.part_of(hashes[count - 1]) == part {
            self.dealt(page, hashes, part, count - 1).push((page, (count - 1) as usize))
        } else {
            self.dealt(page, hashes, part, count - 1)
        }
    }

    /// How many parts there are.
    pub closed spec fn count(self) -> nat { (1u32 << self.bits) as nat }

    /// The part of the rows with this hash.
    pub closed spec fn part_of(self, hash: u32) -> nat { ((hash >> self.shift) & self.mask) as nat }

    /// The lowest bit of a hash that the split reads, and the first above it that it does not.
    pub closed spec fn reads(self) -> (nat, nat) { (self.shift as nat, (self.shift + self.bits) as nat) }

    /// The bits of a hash above those that the split reads.
    pub open spec fn left(self) -> nat { (32 - self.reads().1) as nat }
}

impl Nesting {
    pub closed spec fn sound(self) -> bool {
        &&& self.build.sound() && self.probe.sound()
        &&& self.build.shift == self.probe.shift && self.build.bits <= self.probe.bits
    }

    pub closed spec fn build(self) -> Split { self.build }

    pub closed spec fn probe(self) -> Split { self.probe }

    /// How many probe parts stand under each build part.
    pub closed spec fn turns_of(self) -> nat { (1u32 << sub(self.probe.bits, self.build.bits)) as nat }

    /// The probe part that build part `part` reads at `turn`.
    pub closed spec fn read_at(self, part: nat, turn: nat) -> nat {
        ((turn as u32) << self.build.bits | (part as u32)) as nat
    }

    /// Each probe row is read while the build part of its hash is loaded.
    pub proof fn every_probe_row_has_a_turn(self, hash: u32)
        requires self.sound(),
        ensures exists|turn: nat| turn < self.turns_of()
            && #[trigger] self.read_at(self.build().part_of(hash), turn) == self.probe().part_of(hash),
    {
        let bits = hash >> self.build.shift;
        let turn = (bits & self.probe.mask) >> self.build.bits;
        a_part_splits(bits, self.build.bits, self.probe.bits);
        let turn = turn as nat;
        assert(turn < self.turns_of());
        assert(self.read_at(self.build().part_of(hash), turn) == self.probe().part_of(hash));
    }

    /// No probe part is read twice.
    pub proof fn a_probe_part_is_read_once(self, part: nat, turn: nat, other_part: nat, other_turn: nat)
        requires
            self.sound(), part < self.build().count(), other_part < self.build().count(),
            turn < self.turns_of(), other_turn < self.turns_of(),
            self.read_at(part, turn) == self.read_at(other_part, other_turn),
        ensures part == other_part, turn == other_turn,
    {
        a_pair_is_told_apart(
            part as u32, turn as u32, other_part as u32, other_turn as u32, self.build.bits, self.probe.bits,
        );
    }
}

proof fn a_part_is_below(bits: u32, width: u32) by (bit_vector)
    requires width < 32u32,
    ensures bits & sub(1u32 << width, 1) < 1u32 << width,
{}

proof fn a_part_splits(bits: u32, coarse: u32, fine: u32) by (bit_vector)
    requires coarse <= fine, fine < 32u32,
    ensures
        (bits & sub(1u32 << fine, 1)) >> coarse < 1u32 << sub(fine, coarse),
        ((bits & sub(1u32 << fine, 1)) >> coarse) << coarse | (bits & sub(1u32 << coarse, 1))
            == bits & sub(1u32 << fine, 1),
{}

proof fn a_pair_is_a_part(part: u32, turn: u32, coarse: u32, fine: u32) by (bit_vector)
    requires coarse <= fine, fine < 32u32, part < 1u32 << coarse, turn < 1u32 << sub(fine, coarse),
    ensures turn << coarse | part < 1u32 << fine,
{}

proof fn a_pair_names_its_part(bits: u32, part: u32, turn: u32, coarse: u32, fine: u32) by (bit_vector)
    requires
        coarse <= fine, fine < 32u32, part < 1u32 << coarse, turn < 1u32 << sub(fine, coarse),
        bits & sub(1u32 << fine, 1) == turn << coarse | part,
    ensures bits & sub(1u32 << coarse, 1) == part,
{}

proof fn a_pair_is_told_apart(part: u32, turn: u32, other_part: u32, other_turn: u32, coarse: u32, fine: u32)
    by (bit_vector)
    requires
        coarse <= fine, fine < 32u32, part < 1u32 << coarse, other_part < 1u32 << coarse,
        turn < 1u32 << sub(fine, coarse), other_turn < 1u32 << sub(fine, coarse),
        turn << coarse | part == other_turn << coarse | other_part,
    ensures part == other_part, turn == other_turn,
{}

proof fn several_parts_read_a_bit(width: u32) by (bit_vector)
    requires width < 32u32, 1u32 << width > 1u32,
    ensures width > 0u32,
{}

proof fn a_count_has_a_mask(width: u32) by (bit_vector)
    requires width < 32u32,
    ensures 1u32 << width >= 1u32,
{}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Split {
    /// Checks a split into `parts` parts by the bits from `shift` on. `None` unless `parts` is a power of two and the hash
    /// has that many bits left.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Some(split) ==> split.sound() && split.count() == parts && split.reads().0 == shift,
    ))]
    pub fn of(parts: usize, shift: u32) -> Option<Self> {
        if shift >= 32 { return None; }
        let mut bits = 0u32;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant bits < 32, shift < 32, shift + bits <= 32,
            decreases 32 - bits,
        ))]
        while bits < 31 && bits < 32 - shift && ((1u32 << bits) as usize) < parts { bits = bits + 1; }
        if (1u32 << bits) as usize != parts { return None; }
        #[cfg(verus_keep_ghost)]
        proof! { a_count_has_a_mask(bits); }
        Some(Self { shift, bits, mask: (1u32 << bits) - 1 })
    }

    /// The split of one part into as many again by the next bits of the hash, or `None` when too few are left.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures out matches Some(next) ==> {
            &&& next.sound() && next.count() == self.count()
            &&& next.reads().0 == self.reads().1
            &&& self.count() > 1 ==> next.left() < self.left()
        },
    ))]
    pub fn next(self) -> Option<Self> {
        let next = Self::of(self.parts(), self.shift + self.bits);
        #[cfg(verus_keep_ghost)]
        proof! {
            if let Some(split) = next {
                if self.count() > 1 { several_parts_read_a_bit(split.bits); }
            }
        }
        next
    }

    /// The split by which a part of this one is divided again, or `None` when the part is read as it is: it is `size`
    /// large and fits into `room`, one hash fills it, or the hash has no more bits.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures out matches Some(next) ==> {
            &&& room < size && hashes.mixed()
            &&& next.sound() && next.count() == self.count()
            &&& next.reads().0 == self.reads().1
            &&& self.count() > 1 ==> next.left() < self.left()
        },
    ))]
    pub fn again(self, size: usize, room: usize, hashes: Hashes) -> Option<Self> {
        if size <= room || !hashes.varied { return None; }
        self.next()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.sound(), ensures out == self.count()))]
    pub fn parts(self) -> usize { (1u32 << self.bits) as usize }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures out == self.part_of(hash), out < self.count(),
    ))]
    pub fn part(self, hash: u32) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! { a_part_is_below(hash >> self.shift, self.bits); }
        ((hash >> self.shift) & self.mask) as usize
    }

    /// A nonempty page can be sent as a unit when the split reads the same bits of every hash.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures out matches Some(part) ==> hashes@.len() > 0 && part < self.count()
            && (forall|i: int| 0 <= i < hashes@.len() ==> #[trigger] self.part_of(hashes@[i]) == part),
    ))]
    pub fn whole(self, hashes: &[u32]) -> Option<usize> {
        if !hashes.is_empty() {
            let part = self.part(hashes[0]);
            let mut prefix = 0usize;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    self.sound(), 0 < hashes@.len(), part < self.count(), prefix <= hashes@.len(),
                    forall|i: int| 0 <= i < prefix ==> #[trigger] self.part_of(hashes@[i]) == part,
                decreases hashes@.len() - prefix,
            ))]
            while prefix < hashes.len() {
                if self.part(hashes[prefix]) != part { break; }
                prefix += 1;
            }
            if prefix == hashes.len() { return Some(part); }
        }
        None
    }

    /// The rows of each part, as positions in `page`, where `hashes` holds the hash of each row. Each row is in the part of its
    /// hash and in no other (`laws.rs` `a_row_is_in_the_part_of_its_hash`), and a part keeps the order of the page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures match out {
            Deal::Whole(part) => hashes@.len() > 0 && part < self.count()
                && (forall|i: int| 0 <= i < hashes@.len() ==> #[trigger] self.part_of(hashes@[i]) == part),
            Deal::Rows(rows) => rows@.len() == self.count()
                && (forall|part: int| 0 <= part < rows@.len() ==>
                    #[trigger] rows@[part]@ == self.dealt(page, hashes@, part as nat, hashes@.len() as int)),
        },
    ))]
    pub fn deal(self, page: usize, hashes: &[u32]) -> Deal {
        if let Some(part) = self.whole(hashes) { return Deal::Whole(part); }
        let parts = self.parts();
        let mut dealt: Vec<Vec<(usize, usize)>> = Vec::with_capacity(parts);
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                dealt@.len() <= parts,
                forall|part: int| 0 <= part < dealt@.len() ==>
                    #[trigger] dealt@[part]@ == self.dealt(page, hashes@, part as nat, 0),
            decreases parts - dealt@.len(),
        ))]
        while dealt.len() < parts {
            let none: Vec<(usize, usize)> = Vec::new();
            #[cfg(verus_keep_ghost)]
            proof! {
                reveal_with_fuel(Split::dealt, 1);
                assert(none@ =~= self.dealt(page, hashes@, dealt@.len() as nat, 0));
            }
            dealt.push(none);
        }
        let mut row = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.sound(), row <= hashes@.len(), dealt@.len() == self.count(),
                forall|part: int| 0 <= part < dealt@.len() ==>
                    #[trigger] dealt@[part]@ == self.dealt(page, hashes@, part as nat, row as int),
            decreases hashes@.len() - row,
        ))]
        while row < hashes.len() {
            let part = self.part(hashes[row]);
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = dealt@; }
            dealt[part].push((page, row));
            #[cfg(verus_keep_ghost)]
            proof! {
                reveal_with_fuel(Split::dealt, 1);
                assert forall|other: int| 0 <= other < dealt@.len() implies
                    #[trigger] dealt@[other]@ == self.dealt(page, hashes@, other as nat, row + 1) by {
                    assert(before[other]@ == self.dealt(page, hashes@, other as nat, row as int));
                }
            }
            row += 1;
        }
        Deal::Rows(dealt)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Hashes {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.of(seq![])))]
    pub fn none() -> Self { Self { first: None, varied: false } }

    /// These rows and one more.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|seen: Seq<u32>| #[trigger] self.of(seen) ==> out.of(seen.push(hash)),
    ))]
    pub fn with(self, hash: u32) -> Self {
        let out = match self.first {
            None => Self { first: Some(hash), varied: false },
            Some(first) => Self { first: Some(first), varied: self.varied || first != hash },
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|seen: Seq<u32>| #[trigger] self.of(seen) implies out.of(seen.push(hash)) by {
                let more = seen.push(hash);
                assert(more[seen.len() as int] == hash);
                assert forall|at: int| 0 <= at < seen.len() implies #[trigger] more[at] == seen[at] by {}
                if let Some(first) = self.first {
                    let at = choose|at: int| 0 <= at < seen.len() && seen[at] == first;
                    assert(more[at] == first);
                    if self.varied {
                        let other = choose|other: int| 0 <= other < seen.len() && #[trigger] seen[other] != first;
                        assert(more[other] != first);
                    }
                }
            }
        }
        out
    }

    /// These rows and those of another input of the same part.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|seen: Seq<u32>, also: Seq<u32>|
            #[trigger] self.of(seen) && #[trigger] other.of(also) ==> out.of(seen + also),
    ))]
    pub fn beside(self, other: Self) -> Self {
        let out = match self.first {
            None => other,
            Some(first) => match other.first {
                None => self,
                Some(theirs) => Self { first: Some(first), varied: self.varied || other.varied || first != theirs },
            },
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|seen: Seq<u32>, also: Seq<u32>|
                self.of(seen) && other.of(also) implies #[trigger] out.of(seen + also) by {
                self.beside_of(other, out, seen, also);
            }
        }
        out
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Nesting {
    /// `None` unless both splits start at the same bit and the probe side is cut at least as fine as the build side.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires build.sound(), probe.sound(),
        ensures out matches Some(nesting) ==> nesting.sound() && nesting.build() == build && nesting.probe() == probe,
    ))]
    pub fn of(build: Split, probe: Split) -> Option<Self> {
        if build.shift != probe.shift || build.bits > probe.bits { return None; }
        Some(Self { build, probe })
    }

    /// How many probe parts each build part reads.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.sound(), ensures out == self.turns_of()))]
    pub fn turns(self) -> usize { (1u32 << (self.probe.bits - self.build.bits)) as usize }

    /// The probe part that build part `part` reads at `turn`. Its rows all belong to that build part.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(), part < self.build().count(), turn < self.turns_of(),
        ensures
            out == self.read_at(part as nat, turn as nat), out < self.probe().count(),
            forall|hash: u32| #[trigger] self.probe().part_of(hash) == out ==> self.build().part_of(hash) == part,
    ))]
    pub fn probe_part(self, part: usize, turn: usize) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! {
            let (coarse, fine) = (self.build.bits, self.probe.bits);
            a_pair_is_a_part(part as u32, turn as u32, coarse, fine);
            assert forall|hash: u32| #[trigger] self.probe.part_of(hash)
                == (((turn as u32) << coarse) | (part as u32)) as nat implies self.build.part_of(hash) == part by {
                a_pair_names_its_part(hash >> self.build.shift, part as u32, turn as u32, coarse, fine);
            }
        }
        (((turn as u32) << self.build.bits) | (part as u32)) as usize
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Walk {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires nesting.sound(),
        ensures out.sound(), out.nesting() == nesting, out.place() == (0nat, 0nat),
    ))]
    pub fn new(nesting: Nesting) -> Self { Self { nesting, part: 0, turn: 0 } }

    /// The build part that is loaded, or that is to be loaded for the next step.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.place().0))]
    pub fn part(self) -> usize { self.part }

    /// Each row of a probe part to read belongs to the build part of [`Self::part`].
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.sound(),
        ensures
            out == self.step_of(),
            out matches Step::Probe(read) ==> forall|hash: u32| #[trigger] self.nesting().probe().part_of(hash) == read
                ==> self.nesting().build().part_of(hash) == self.place().0,
    ))]
    pub fn step(self) -> Step {
        if self.part == self.nesting.build.parts() {
            Step::Done
        } else if self.turn == self.nesting.turns() {
            Step::Close
        } else {
            Step::Probe(self.nesting.probe_part(self.part, self.turn))
        }
    }

    /// Moves past the step once its work is done.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).sound(),
        ensures
            final(self).sound(), final(self).nesting() == old(self).nesting(),
            final(self).place() == match old(self).step_of() {
                Step::Probe(_) => (old(self).place().0, old(self).place().1 + 1),
                Step::Close => (old(self).place().0 + 1, 0nat),
                Step::Done => old(self).place(),
            },
    ))]
    pub fn advance(&mut self) {
        match self.step() {
            Step::Probe(_) => self.turn = self.turn + 1,
            Step::Close => {
                self.part = self.part + 1;
                self.turn = 0;
            }
            Step::Done => {}
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const HASHES: [u32; 8] = [0, 1, 7, 0x1234_5678, 0x8000_0000, 0xdead_beef, u32::MAX - 1, u32::MAX];

    #[test]
    fn a_split_is_a_power_of_two_within_the_bits_that_are_left() {
        for (parts, shift, admitted) in [
            (1, 0, true), (16, 0, true), (16, 28, true), (1 << 30, 0, true), (0, 0, false), (3, 0, false),
            (12, 0, false), (16, 29, false), (16, 32, false), (2, 33, false), (usize::MAX, 0, false),
        ] {
            assert_eq!(Split::of(parts, shift).map(Split::parts), admitted.then_some(parts), "{parts} from bit {shift}");
        }
    }

    #[test]
    fn a_page_is_dealt_whole_and_in_order() {
        let split = Split::of(4, 0).unwrap();
        assert_eq!(split.deal(7, &[2, 6, 1, 2]), Deal::Rows(vec![vec![], vec![(7, 2)], vec![(7, 0), (7, 1), (7, 3)], vec![]]));
        assert_eq!(split.deal(0, &[]), Deal::Rows(vec![vec![]; 4]));
        assert_eq!(split.deal(9, &[2, 6, 10]), Deal::Whole(2));
        assert_eq!(split.deal(9, &[u32::MAX]), Deal::Whole(3));
        assert_eq!(Split::of(1, 0).unwrap().deal(3, &HASHES), Deal::Whole(0));
        let next = split.next().unwrap();
        assert_eq!(next.deal(4, &[4, 5, 6]), Deal::Whole(1));
        assert_eq!(next.deal(4, &[4, 5, 8]), Deal::Rows(vec![vec![], vec![(4, 0), (4, 1)], vec![(4, 2)], vec![]]));
    }

    #[test]
    fn sixteen_parts_split_eight_times_and_read_the_whole_hash() {
        let depths: Vec<Split> = std::iter::successors(Split::of(16, 0), |split| split.next()).collect();
        assert_eq!(depths.len(), 8);
        for hash in HASHES {
            assert_eq!(depths.iter().rev().fold(0, |read, split| read << 4 | split.part(hash) as u32), hash);
        }
    }

    #[test]
    fn a_part_is_split_again_only_while_a_split_can_divide_it() {
        let split = Split::of(16, 0).unwrap();
        let hashes = |hashes: &[u32]| hashes.iter().fold(Hashes::none(), |seen, &hash| seen.with(hash));
        assert_eq!(split.again(9, 8, hashes(&[3, 3, 7])), split.next());
        assert_eq!(split.again(8, 8, hashes(&[3, 7])), None);
        assert_eq!(split.again(usize::MAX, 0, hashes(&[3, 3, 3])), None);
        assert_eq!(split.again(usize::MAX, 0, hashes(&[])), None);
        for (left, right, mixed) in [
            (&[3][..], &[3, 3][..], false), (&[3], &[7], true), (&[], &[3], false), (&[3, 7], &[3], true), (&[3], &[3, 7], true),
        ] {
            assert_eq!(split.again(1, 0, hashes(left).beside(hashes(right))).is_some(), mixed, "{left:?} beside {right:?}");
        }
        let last = Split::of(16, 28).unwrap();
        assert_eq!(last.again(usize::MAX, 0, hashes(&[3, 7])), None);
    }

    #[test]
    fn a_probe_part_is_read_once_beside_the_build_part_of_its_rows() {
        for (builds, probes) in [(1, 1), (1, 8), (4, 4), (4, 32)] {
            let (build, probe) = (Split::of(builds, 0).unwrap(), Split::of(probes, 0).unwrap());
            let nesting = Nesting::of(build, probe).unwrap();
            let mut read: Vec<usize> = (0..builds)
                .flat_map(|part| (0..nesting.turns()).map(move |turn| nesting.probe_part(part, turn)))
                .collect();
            read.sort_unstable();
            assert_eq!(read, (0..probes).collect::<Vec<_>>());
            for hash in HASHES {
                assert!((0..nesting.turns()).any(|turn| nesting.probe_part(build.part(hash), turn) == probe.part(hash)));
            }
        }
        let nesting = Nesting::of(Split::of(2, 0).unwrap(), Split::of(4, 0).unwrap()).unwrap();
        let mut walk = Walk::new(nesting);
        let steps: Vec<(usize, Step)> = std::iter::from_fn(|| {
            let step = (walk.part(), walk.step());
            walk.advance();
            (step.1 != Step::Done).then_some(step)
        }).collect();
        assert_eq!(steps, [
            (0, Step::Probe(0)), (0, Step::Probe(2)), (0, Step::Close),
            (1, Step::Probe(1)), (1, Step::Probe(3)), (1, Step::Close),
        ]);
        assert!(Nesting::of(Split::of(4, 0).unwrap(), Split::of(2, 0).unwrap()).is_none());
        assert!(Nesting::of(Split::of(2, 0).unwrap(), Split::of(2, 4).unwrap()).is_none());
    }
}
