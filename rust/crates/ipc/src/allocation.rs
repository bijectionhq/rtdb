//! What decoding an Arrow message allocates, as sums over the lengths that it states.
//!
//! Every length was judged against the bytes that are held before it is counted here. A sum that no `usize` holds has no
//! bound, so nothing is reserved for it and nothing is read. `verification/verus/arrow_allocation` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::num::next_multiple_of};

/// Where the body of a copied block starts, and what an Arrow buffer is a multiple of.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const BLOCK_ALIGNMENT: usize = 64;

/// The widest alignment of a value that Arrow reads in place, that of a `u128`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const WIDEST_VALUE: usize = 16;

/// What the copies of a block and of its buffers take, while its buffers are counted one by one.
#[derive(Clone, Copy)]
pub struct BlockCopies {
    block: usize,
    misplaced: usize,
    lent: usize,
}

/// What one message of a stream takes: what it keeps, and what it needs while it is decoded.
#[derive(Clone, Copy)]
pub struct FrameCost {
    storage: usize,
    scratch: usize,
}

/// What the messages of a stream take together. They are decoded one after the other, so the scratch is that of one.
#[derive(Clone, Copy)]
pub struct StreamCost {
    storage: usize,
    scratch: usize,
    pages: usize,
    dictionaries: usize,
}

/// What a COPY reader holds. Schemas, dictionaries and the footer stay, and of the records only one is held at a time.
#[derive(Clone, Copy)]
pub struct CopyCost {
    permanent: usize,
    record: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What an Arrow buffer of `length` bytes takes.
pub open spec fn rounded(length: int) -> int { next_multiple_of(length, BLOCK_ALIGNMENT as int) }

/// The room of a copied block, with what aligns its body.
pub open spec fn block_of(body: int) -> int { rounded(body) + 2 * BLOCK_ALIGNMENT }

/// Whether a value of any width can be read in place at this offset of an aligned body.
pub open spec fn in_place(start: int) -> bool { start % (WIDEST_VALUE as int) == 0 }

/// One copy of each buffer, or only of those that cannot be read in place. A buffer is its offset and its length.
#[verifier::opaque]
pub open spec fn copies(buffers: Seq<(int, int)>, misplaced: bool) -> int
    decreases buffers.len(),
{
    if buffers.len() == 0 {
        0
    } else {
        copies(buffers.drop_last(), misplaced)
            + if misplaced && in_place(buffers.last().0) { 0 } else { rounded(buffers.last().1) }
    }
}

pub open spec fn larger(a: int, b: int) -> int { if a > b { a } else { b } }

/// Either the block is copied once and then its misplaced buffers, or it is lent and each buffer may be copied. Unknown
/// null counts are written into one more copy.
pub open spec fn block_total(described: int, body: int, buffers: Seq<(int, int)>, unknown: bool) -> int {
    described + larger(block_of(body) + copies(buffers, true), copies(buffers, false)) + if unknown { block_of(body) } else { 0 }
}

/// What the messages of a stream add up to: storage, the largest scratch, pages, dictionaries.
pub struct Sums { pub storage: int, pub scratch: int, pub pages: int, pub dictionaries: int }

/// A message is its storage, its scratch, whether it is a page, and whether it is a dictionary.
#[verifier::opaque]
pub open spec fn summed(frames: Seq<(int, int, bool, bool)>) -> Sums
    decreases frames.len(),
{
    if frames.len() == 0 {
        Sums { storage: 0, scratch: 0, pages: 0, dictionaries: 0 }
    } else {
        let before = summed(frames.drop_last());
        let last = frames.last();
        Sums {
            storage: before.storage + last.0,
            scratch: larger(before.scratch, last.1),
            pages: before.pages + if last.2 { 1int } else { 0 },
            dictionaries: before.dictionaries + if last.3 { 1int } else { 0 },
        }
    }
}

/// What stays of the messages of a COPY file, and its largest record. A message is its bound and whether it is a record.
#[verifier::opaque]
pub open spec fn copy_summed(base: int, messages: Seq<(int, bool)>) -> (int, int)
    decreases messages.len(),
{
    if messages.len() == 0 {
        (base, 0)
    } else {
        let (permanent, record) = copy_summed(base, messages.drop_last());
        let (bound, is_record) = messages.last();
        if is_record { (permanent, larger(record, bound)) } else { (permanent + bound, record) }
    }
}

/// Each page is its bound and eight times its encoded bytes.
#[verifier::opaque]
pub open spec fn pages_total(bounds: Seq<usize>, encoded: Seq<usize>, count: int) -> int
    decreases count,
{
    if count <= 0 { 0 } else { pages_total(bounds, encoded, count - 1) + bounds[count - 1] + 8 * encoded[count - 1] }
}

pub proof fn pages_only_add(bounds: Seq<usize>, encoded: Seq<usize>, some: int, all: int)
    requires 0 <= some <= all <= bounds.len(), all <= encoded.len(),
    ensures 0 <= pages_total(bounds, encoded, some) <= pages_total(bounds, encoded, all),
    decreases all,
{
    reveal(pages_total);
    if some < all {
        pages_only_add(bounds, encoded, some, all - 1);
    } else if all > 0 {
        pages_only_add(bounds, encoded, all - 1, all - 1);
    }
}

impl BlockCopies {
    /// The sums over these buffers of a body of `body` bytes.
    pub closed spec fn holds(self, body: int, buffers: Seq<(int, int)>) -> bool {
        self.block == block_of(body) && self.misplaced == copies(buffers, true) && self.lent == copies(buffers, false)
    }
}

impl FrameCost {
    /// What the message keeps, and what it needs besides while it is decoded.
    pub closed spec fn parts(self) -> (int, int) { (self.storage as int, self.scratch as int) }
}

impl CopyCost {
    pub closed spec fn sums(self) -> (int, int) { (self.permanent as int, self.record as int) }
}

impl StreamCost {
    pub closed spec fn sums(self) -> Sums {
        Sums {
            storage: self.storage as int, scratch: self.scratch as int,
            pages: self.pages as int, dictionaries: self.dictionaries as int,
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> bytes <= usize::MAX,
    out matches Some(held) ==> held == bytes,
))]
fn addressed(bytes: u128) -> Option<usize> { if bytes <= usize::MAX as u128 { Some(bytes as usize) } else { None } }

/// COPY charges metadata at sixty-four bytes per input byte, plus the base of this reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (64 * length + base <= usize::MAX),
    out matches Some(bytes) ==> bytes == 64 * length + base,
))]
pub fn copy_metadata(length: usize, base: usize) -> Option<usize> {
    addressed(64 * length as u128 + base as u128)
}

/// The next message starts immediately after this body, at most at the input boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (body + length <= end),
    out matches Some(next) ==> next == body + length && body <= next <= end,
))]
pub fn copy_body_end(body: u64, length: u64, end: u64) -> Option<u64> {
    let next = body.checked_add(length)?;
    if next <= end { Some(next) } else { None }
}

/// COPY TO emits whole Arrow blocks, including the empty schema body.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length % 64 == 0))]
pub fn copy_aligned(length: usize) -> bool { length % BLOCK_ALIGNMENT == 0 }

/// Each allocated message slot stays with the page, as do the grant and both Arc counters.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> slots * stride + grant + 2 * word <= usize::MAX,
    out matches Some(total) ==> total == slots * stride + grant + 2 * word,
))]
pub fn copy_descriptors(slots: usize, stride: usize, grant: usize, word: usize) -> Option<usize> {
    let messages = slots.checked_mul(stride)?;
    addressed(messages as u128 + grant as u128 + 2 * word as u128)
}

/// Both allocations stay live even when their written lengths are smaller.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> retained + metadata + body <= usize::MAX,
    out matches Some(total) ==> total == retained + metadata + body,
))]
pub fn copy_retained(retained: usize, metadata: usize, body: usize) -> Option<usize> {
    addressed(retained as u128 + metadata as u128 + body as u128)
}

/// What an Arrow buffer of `length` bytes allocates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(bytes) => bytes == rounded(length as int),
    None => rounded(length as int) > usize::MAX,
}))]
pub fn buffer_allocation(length: usize) -> Option<usize> { length.checked_next_multiple_of(BLOCK_ALIGNMENT) }

/// Bounds a buffer that a codec writes: its bytes while they are decoded and where they are kept, and one more copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(bytes) => bytes == 4 * length + 512,
    None => 4 * length + 512 > usize::MAX,
}))]
pub fn decoded_buffer_bound(length: usize) -> Option<usize> { addressed(4 * length as u128 + 512) }

/// Bounds one buffer that a projection keeps. One that is not decompressed is lent by the body or copied once to an
/// aligned place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ({
        let bytes = (if decompresses { 4 * length } else { rounded(length as int) }) + 512;
        match out { Some(bound) => bound == bytes, None => bytes > usize::MAX }
    }),
))]
pub fn kept_buffer_bound(length: usize, decompresses: bool) -> Option<usize> {
    if decompresses { return decoded_buffer_bound(length); }
    match buffer_allocation(length) { Some(bytes) => bytes.checked_add(512), None => None }
}

/// Bounds the description of a column and its bitmap of `rows` bits, wherever it is copied to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ({
        let bytes = 4096 + 4 * ((rows + 7) / 8);
        match out { Some(bound) => bound == bytes, None => bytes > usize::MAX }
    }),
))]
pub fn arrow_descriptors(rows: usize) -> Option<usize> { addressed(4096 + 4 * ((rows as u128 + 7) / 8)) }

/// Bounds a column whose rows are turned into values of their own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(bytes) => bytes == 4096 * (rows + 1),
    None => 4096 * (rows + 1) > usize::MAX,
}))]
pub fn row_descriptors(rows: usize) -> Option<usize> { addressed(4096 * (rows as u128 + 1)) }

/// Bounds the translation of a message's metadata, and its place in each copy of its block.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(bytes) => bytes == 8192 + 16 * metadata,
    None => 8192 + 16 * metadata > usize::MAX,
}))]
pub fn metadata_bound(metadata: usize) -> Option<usize> { addressed(8192 + 16 * metadata as u128) }

/// Bounds a message before its columns and buffers are counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(bytes) => bytes == 8192 + 16 * metadata + 4 * body,
    None => 8192 + 16 * metadata + 4 * body > usize::MAX,
}))]
pub fn message_base(metadata: usize, body: usize) -> Option<usize> {
    addressed(8192 + 16 * metadata as u128 + 4 * body as u128)
}

/// Bounds an open file: its footer and its dictionaries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(bytes) => bytes == 16 * footer + 65536 + dictionaries,
    None => 16 * footer + 65536 + dictionaries > usize::MAX,
}))]
pub fn opening_bound(footer: usize, dictionaries: usize) -> Option<usize> {
    addressed(16 * footer as u128 + 65536 + dictionaries as u128)
}

/// Bounds an open file and all of its pages. `None` also where the two lists do not name the same pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    bounds@.len() == encoded@.len() ==> match out {
        Some(bytes) => bytes == opening + pages_total(bounds@, encoded@, bounds@.len() as int),
        None => opening + pages_total(bounds@, encoded@, bounds@.len() as int) > usize::MAX,
    },
    bounds@.len() != encoded@.len() ==> out is None,
))]
pub fn full_bound(opening: usize, bounds: &[usize], encoded: &[usize]) -> Option<usize> {
    if bounds.len() != encoded.len() { return None; }
    let mut held = opening;
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(pages_total(bounds@, encoded@, 0) == 0) by { reveal(pages_total); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bounds@.len(), bounds@.len() == encoded@.len(),
            held == opening + pages_total(bounds@, encoded@, at as int),
        decreases bounds@.len() - at,
    ))]
    while at < bounds.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(pages_total(bounds@, encoded@, at + 1)
                == pages_total(bounds@, encoded@, at as int) + bounds@[at as int] + 8 * encoded@[at as int]) by {
                reveal(pages_total);
            }
            pages_only_add(bounds@, encoded@, at + 1, bounds@.len() as int);
        }
        held = match addressed(held as u128 + bounds[at] as u128 + 8 * encoded[at] as u128) {
            Some(bytes) => bytes,
            None => return None,
        };
        at += 1;
    }
    Some(held)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BlockCopies {
    /// The copies of a block with a body of `body` bytes, before its buffers are counted.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(sums) => sums.holds(body as int, Seq::empty()),
        None => block_of(body as int) > usize::MAX,
    }))]
    pub fn of(body: usize) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(copies); }
        let rounded = match buffer_allocation(body) { Some(bytes) => bytes, None => return None };
        match rounded.checked_add(2 * BLOCK_ALIGNMENT) {
            Some(block) => Some(Self { block, misplaced: 0, lent: 0 }),
            None => None,
        }
    }

    /// The copies after one more buffer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|body: int, buffers: Seq<(int, int)>| #[trigger] self.holds(body, buffers) ==> ({
            let more = buffers.push((start as int, length as int));
            match out {
                Some(after) => after.holds(body, more),
                None => copies(more, false) > usize::MAX || copies(more, true) > usize::MAX,
            }
        }),
    ))]
    pub fn with(self, start: usize, length: usize) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|body: int, buffers: Seq<(int, int)>| #[trigger] self.holds(body, buffers) implies
                copies(buffers.push((start as int, length as int)), false) == self.lent + rounded(length as int)
                && copies(buffers.push((start as int, length as int)), true)
                    == self.misplaced + if in_place(start as int) { 0 } else { rounded(length as int) } by {
                reveal(copies);
                assert(buffers.push((start as int, length as int)).drop_last() =~= buffers);
            }
        }
        let copy = match buffer_allocation(length) { Some(bytes) => bytes, None => return None };
        let lent = match self.lent.checked_add(copy) { Some(bytes) => bytes, None => return None };
        let misplaced = if start % WIDEST_VALUE == 0 {
            self.misplaced
        } else {
            match self.misplaced.checked_add(copy) { Some(bytes) => bytes, None => return None }
        };
        Some(Self { block: self.block, misplaced, lent })
    }

    /// The bound of the block, with what describes its columns.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|body: int, buffers: Seq<(int, int)>| #[trigger] self.holds(body, buffers) ==> ({
            let total = block_total(described as int, body, buffers, unknown);
            match out { Some(bytes) => bytes == total, None => total > usize::MAX }
        }),
    ))]
    pub fn total(self, described: usize, unknown: bool) -> Option<usize> {
        let copied = self.block as u128 + self.misplaced as u128;
        let held = if copied > self.lent as u128 { copied } else { self.lent as u128 };
        let normalized = if unknown { self.block as u128 } else { 0 };
        addressed(described as u128 + held + normalized)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FrameCost {
    /// A schema, whose bound covers its translation and what is kept of it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.parts() == (bound as int, 0int)))]
    pub fn schema(bound: usize) -> Self { Self { storage: bound, scratch: 0 } }

    /// Any other message, whose metadata takes `metadata` bytes to work on.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.parts() == (8192int, metadata as int)))]
    pub fn message(metadata: usize) -> Self { Self { storage: 8192, scratch: metadata } }

    /// With the columns of a batch and the memory of its codec. All that is kept so far may be held twice.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        ({
            let storage = self.parts().0 + columns;
            let scratch = self.parts().1 + storage + codec;
            match out {
                Some(cost) => cost.parts() == (storage, scratch),
                None => storage > usize::MAX || scratch > usize::MAX,
            }
        }),
    ))]
    pub fn batch(self, columns: usize, codec: usize) -> Option<Self> {
        let storage = match self.storage.checked_add(columns) { Some(bytes) => bytes, None => return None };
        match addressed(self.scratch as u128 + storage as u128 + codec as u128) {
            Some(scratch) => Some(Self { storage, scratch }),
            None => None,
        }
    }

    /// With one buffer of `decoded` bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        ({
            let storage = self.parts().0 + decoded + 512;
            let scratch = self.parts().1 + 3 * decoded + 256;
            match out {
                Some(cost) => cost.parts() == (storage, scratch),
                None => storage > usize::MAX || scratch > usize::MAX,
            }
        }),
    ))]
    pub fn buffer(self, decoded: usize) -> Option<Self> {
        let storage = addressed(self.storage as u128 + decoded as u128 + 512);
        let scratch = addressed(self.scratch as u128 + 3 * decoded as u128 + 256);
        match (storage, scratch) { (Some(storage), Some(scratch)) => Some(Self { storage, scratch }), _ => None }
    }

    /// With a copy of the message's body.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(cost) => cost.parts() == (self.parts().0 + body + 256, self.parts().1),
        None => self.parts().0 + body + 256 > usize::MAX,
    }))]
    pub fn copied(self, body: usize) -> Option<Self> {
        match addressed(self.storage as u128 + body as u128 + 256) {
            Some(storage) => Some(Self { storage, scratch: self.scratch }),
            None => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.parts().0))]
    pub fn storage(self) -> usize { self.storage }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl StreamCost {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.sums() == summed(Seq::empty())))]
    pub fn none() -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(summed); }
        Self { storage: 0, scratch: 0, pages: 0, dictionaries: 0 }
    }

    /// The sums after one more message.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|frames: Seq<(int, int, bool, bool)>| self.sums() == #[trigger] summed(frames) ==> ({
            let after = summed(frames.push((frame.parts().0, frame.parts().1, page, dictionary)));
            match out {
                Some(cost) => cost.sums() == after,
                None => after.storage > usize::MAX || after.pages > usize::MAX || after.dictionaries > usize::MAX,
            }
        }),
    ))]
    pub fn with(self, frame: FrameCost, page: bool, dictionary: bool) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|frames: Seq<(int, int, bool, bool)>| self.sums() == #[trigger] summed(frames) implies
                summed(frames.push((frame.parts().0, frame.parts().1, page, dictionary))) == (Sums {
                    storage: self.storage + frame.storage,
                    scratch: larger(self.scratch as int, frame.scratch as int),
                    pages: self.pages + if page { 1int } else { 0 },
                    dictionaries: self.dictionaries + if dictionary { 1int } else { 0 },
                }) by {
                reveal(summed);
                assert(frames.push((frame.parts().0, frame.parts().1, page, dictionary)).drop_last() =~= frames);
            }
        }
        let storage = self.storage.checked_add(frame.storage);
        let pages = self.pages.checked_add(if page { 1 } else { 0 });
        let dictionaries = self.dictionaries.checked_add(if dictionary { 1 } else { 0 });
        let scratch = if self.scratch > frame.scratch { self.scratch } else { frame.scratch };
        match (storage, pages, dictionaries) {
            (Some(storage), Some(pages), Some(dictionaries)) => Some(Self { storage, scratch, pages, dictionaries }),
            _ => None,
        }
    }

    /// What is reserved for the messages of which `paid` bytes of storage are held already. `None` also where the stream
    /// keeps less than that.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        ({
            let sums = self.sums();
            let bytes = sums.storage - paid + sums.scratch + 256 * sums.dictionaries;
            match out {
                Some(bound) => paid <= sums.storage && bound == bytes,
                None => paid > sums.storage || bytes > usize::MAX,
            }
        }),
    ))]
    pub fn reserved(self, paid: usize) -> Option<usize> {
        if paid > self.storage { return None; }
        addressed((self.storage - paid) as u128 + self.scratch as u128 + 256 * self.dictionaries as u128)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.sums().pages))]
    pub fn pages(self) -> usize { self.pages }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CopyCost {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.sums() == copy_summed(base as int, Seq::empty())))]
    pub fn of(base: usize) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(copy_summed); }
        Self { permanent: base, record: 0 }
    }

    /// The sums after one more message.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|base: int, messages: Seq<(int, bool)>| self.sums() == #[trigger] copy_summed(base, messages) ==> ({
            let after = copy_summed(base, messages.push((bound as int, record)));
            match out { Some(cost) => cost.sums() == after, None => after.0 > usize::MAX }
        }),
    ))]
    pub fn with(self, bound: usize, record: bool) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|base: int, messages: Seq<(int, bool)>| self.sums() == #[trigger] copy_summed(base, messages) implies
                copy_summed(base, messages.push((bound as int, record)))
                    == (if record { (self.permanent as int, larger(self.record as int, bound as int)) }
                        else { (self.permanent + bound, self.record as int) }) by {
                reveal(copy_summed);
                assert(messages.push((bound as int, record)).drop_last() =~= messages);
            }
        }
        if record {
            return Some(Self { permanent: self.permanent, record: if self.record > bound { self.record } else { bound } });
        }
        match self.permanent.checked_add(bound) {
            Some(permanent) => Some(Self { permanent, record: self.record }),
            None => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(bytes) => bytes == self.sums().0 + self.sums().1,
        None => self.sums().0 + self.sums().1 > usize::MAX,
    }))]
    pub fn total(self) -> Option<usize> { self.permanent.checked_add(self.record) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_buffer_takes_whole_blocks() {
        assert_eq!([0, 1, 64, 65].map(buffer_allocation), [Some(0), Some(64), Some(64), Some(128)]);
        assert_eq!((buffer_allocation(usize::MAX - 63), buffer_allocation(usize::MAX - 62)), (Some(usize::MAX - 63), None));
        assert_eq!((kept_buffer_bound(65, false), kept_buffer_bound(65, true)), (Some(640), Some(772)));
        assert_eq!((decoded_buffer_bound(usize::MAX / 4), arrow_descriptors(9), row_descriptors(1)), (None, Some(4104), Some(8192)));
        assert_eq!((metadata_bound(1), message_base(1, 2), opening_bound(1, 2)), (Some(8208), Some(8216), Some(65554)));
        assert_eq!(WIDEST_VALUE, std::mem::align_of::<u128>());
    }

    #[test]
    fn a_block_is_copied_whole_or_buffer_by_buffer() {
        let sums = BlockCopies::of(100).unwrap().with(0, 64).unwrap().with(68, 32).unwrap();
        assert_eq!((sums.total(10, false), sums.total(10, true)), (Some(10 + 256 + 64), Some(10 + 256 + 64 + 256)));
        let shared = (0..6).try_fold(BlockCopies::of(100).unwrap(), |sums, _| sums.with(0, 64)).unwrap();
        assert_eq!(shared.total(0, false), Some(6 * 64));
        assert!(BlockCopies::of(usize::MAX - 127).is_none());
    }

    #[test]
    fn copy_admits_the_last_byte_but_no_wrapped_extent_or_charge() {
        assert_eq!(copy_body_end(10, 0, 9), None);
        assert_eq!(copy_body_end(10, 0, 10), Some(10));
        assert_eq!(copy_body_end(u64::MAX - 1, 1, u64::MAX), Some(u64::MAX));
        assert_eq!(copy_body_end(u64::MAX, 1, u64::MAX), None);
        let last = usize::MAX / 64;
        assert_eq!(copy_metadata(last, 63), Some(usize::MAX));
        assert_eq!(copy_metadata(last, 64), None);
        assert_eq!(copy_metadata(last + 1, 0), None);
    }

    #[test]
    fn copy_output_counts_all_slots_and_both_allocations_per_message() {
        assert!([0, 64, 128].into_iter().all(copy_aligned));
        assert!([1, 63, 65].into_iter().all(|length| !copy_aligned(length)));
        let base = copy_descriptors(4, 10, 7, 8).unwrap();
        assert_eq!(base, 63);
        assert_eq!(copy_descriptors(usize::MAX, 2, 0, 0), None);
        assert_eq!(copy_descriptors(1, usize::MAX - 2, 1, 1), None);
        let dictionary = copy_retained(base, 12, 64).unwrap();
        assert_eq!(copy_retained(dictionary, 9, 128), Some(276));
        assert_eq!(copy_retained(dictionary, usize::MAX - 139, 0), Some(usize::MAX));
        assert_eq!(copy_retained(dictionary, usize::MAX - 139, 1), None);
    }

    #[test]
    fn a_copy_holds_one_record_at_a_time() {
        let cost = [(5, false), (7, true), (3, true), (2, false)].into_iter()
            .try_fold(CopyCost::of(100), |cost, (bound, record)| cost.with(bound, record)).unwrap();
        assert_eq!(cost.total(), Some(100 + 5 + 2 + 7));
        assert!(cost.with(usize::MAX, false).is_none() && cost.with(usize::MAX, true).unwrap().total().is_none());
    }

    #[test]
    fn a_stream_reserves_its_storage_and_one_scratch() {
        let schema = FrameCost::schema(1000);
        let page = FrameCost::message(50).batch(100, 7).unwrap().buffer(10).unwrap().copied(4).unwrap();
        assert_eq!((page.storage(), page.scratch), (8192 + 100 + 522 + 260, 50 + 8292 + 7 + 286));
        let cost = StreamCost::none().with(schema, false, false).unwrap().with(page, true, false).unwrap().with(page, false, true).unwrap();
        assert_eq!((cost.pages(), cost.reserved(1000)), (1, Some(2 * page.storage + page.scratch + 256)));
        assert_eq!((cost.reserved(usize::MAX), StreamCost::none().with(FrameCost::schema(usize::MAX), false, false).unwrap().with(schema, false, false).is_none()), (None, true));
        assert_eq!((full_bound(5, &[1, 2], &[3, 4]), full_bound(5, &[1], &[]), full_bound(5, &[usize::MAX], &[0])), (Some(64), None, None));
    }
}
