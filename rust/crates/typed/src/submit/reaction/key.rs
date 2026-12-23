//! The row key under which a reaction's deadline stands: a tag, the reaction, for a keyed reaction its layout and lane, and
//! the place.
//!
//! A key names one reaction, one lane and one place, and every writer, sweep and restore reads it back through [`read`]. The
//! laws are `a_key_reads_back` and `a_key_that_reads_is_the_key`. The Verus area is `reaction_key`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::big_endian;

/// The length of the tag and the reaction.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const HEAD: usize = 18;

/// What a row key names. `lane` is the generation of the layout and the first hash of the lane.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub(super) struct ReactionKey<'a> {
    pub(super) id: [u8; 16],
    pub(super) lane: Option<(u64, u32)>,
    pub(super) place: &'a [u8],
}

#[cfg(verus_keep_ghost)]
verus! {

/// The parts of a key.
pub ghost struct Parts {
    pub id: Seq<u8>,
    pub lane: Option<(u64, u32)>,
    pub place: Seq<u8>,
}

pub open spec fn head(id: Seq<u8>, keyed: bool) -> Seq<u8> { seq![0xffu8, if keyed { 0xfdu8 } else { 0xffu8 }] + id }

pub open spec fn word(n: u32) -> Seq<u8> { seq![(n >> 24u32) as u8, (n >> 16u32) as u8, (n >> 8u32) as u8, n as u8] }

pub open spec fn number(data: Seq<u8>) -> u32 {
    ((data[0] as u32) << 24u32) | ((data[1] as u32) << 16u32) | ((data[2] as u32) << 8u32) | data[3] as u32
}

/// The bytes of a key.
pub open spec fn spelled(key: Parts) -> Seq<u8> {
    match key.lane {
        Some((generation, start)) => head(key.id, true) + big_endian::bytes(generation) + word(start) + key.place,
        None => head(key.id, false) + key.place,
    }
}

/// The key names a reaction, a layout that exists and a place of at most `most` bytes.
pub open spec fn sound(key: Parts, most: int) -> bool {
    &&& key.id.len() == 16
    &&& exists|i: int| 0 <= i < 16 && #[trigger] key.id[i] != 0
    &&& 0 < key.place.len() <= most
    &&& key.lane matches Some((generation, _)) ==> generation != 0
}

/// The parts of the bytes, whether or not they are sound.
pub open spec fn parts(data: Seq<u8>) -> Option<Parts> {
    if data.len() < 18 || data[0] != 0xff {
        None
    } else if data[1] == 0xff {
        Some(Parts { id: data.subrange(2, 18), lane: None, place: data.skip(18) })
    } else if data[1] == 0xfd && data.len() >= 30 {
        Some(Parts {
            id: data.subrange(2, 18),
            lane: Some((big_endian::value(data.skip(18)), number(data.skip(26)))),
            place: data.skip(30),
        })
    } else {
        None
    }
}

/// What `read` answers.
pub open spec fn named(data: Seq<u8>, most: int) -> Option<Parts> {
    match parts(data) {
        Some(key) => if sound(key, most) { Some(key) } else { None },
        None => None,
    }
}

proof fn number_of_word(n: u32)
    ensures number(word(n)) == n,
{
    assert(((((n >> 24u32) as u8 as u32) << 24u32) | (((n >> 16u32) as u8 as u32) << 16u32)
        | (((n >> 8u32) as u8 as u32) << 8u32) | (n as u8 as u32)) == n) by (bit_vector);
}

proof fn word_of_number(data: Seq<u8>)
    requires data.len() >= 4,
    ensures word(number(data)) == data.take(4),
{
    let (a, b, c, d) = (data[0], data[1], data[2], data[3]);
    let n = number(data);
    assert((n >> 24u32) as u8 == a && (n >> 16u32) as u8 == b && (n >> 8u32) as u8 == c && n as u8 == d) by (bit_vector)
        requires n == (((a as u32) << 24u32) | ((b as u32) << 16u32) | ((c as u32) << 8u32) | d as u32);
    assert(word(n) =~= data.take(4));
}

/// Law REACTION-KEY-1. A key reads back as the reaction, the lane and the place that it was made of. So two of them never
/// share a key.
pub proof fn a_key_reads_back(key: Parts, most: int)
    requires sound(key, most),
    ensures named(spelled(key), most) == Some(key),
{
    let data = spelled(key);
    assert(data.subrange(2, 18) =~= key.id);
    if let Some((generation, start)) = key.lane {
        assert(data.skip(30) =~= key.place);
        let (first, second) = (data.skip(18), data.skip(26));
        let (long, short) = (big_endian::bytes(generation), word(start));
        assert(forall|i: int| 0 <= i < 8 ==> #[trigger] first[i] == long[i]);
        assert(forall|i: int| 0 <= i < 4 ==> #[trigger] second[i] == short[i]);
        assert(big_endian::value(first) == big_endian::value(long));
        assert(number(second) == number(short));
        big_endian::value_bytes(generation);
        number_of_word(start);
    } else {
        assert(data.skip(18) =~= key.place);
    }
}

/// Law REACTION-KEY-2. Bytes that read as a key are the key of what they name.
pub proof fn a_key_that_reads_is_the_key(data: Seq<u8>, most: int)
    requires named(data, most) is Some,
    ensures spelled(named(data, most)->Some_0) == data,
{
    let key = named(data, most)->Some_0;
    if key.lane is Some {
        big_endian::bytes_value(data.skip(18));
        word_of_number(data.skip(26));
    }
    assert(spelled(key) =~= data);
}

}

/// The start of every key of the reaction: of its lanes if `keyed`, else of its one ordinary key at each place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == head(id@, keyed)))]
pub(super) fn start_of(id: &[u8; 16], keyed: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEAD);
    out.push(0xff);
    out.push(if keyed { 0xfd } else { 0xff });
    out.extend_from_slice(id);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= head(id@, keyed)); }
    out
}

/// The start of every key of one layout of the reaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == head(id@, true) + big_endian::bytes(generation)))]
pub(super) fn start_of_layout(id: &[u8; 16], generation: u64) -> Vec<u8> {
    let mut out = start_of(id, true);
    out.extend_from_slice(&big_endian::encode(generation));
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= head(id@, true) + big_endian::bytes(generation)); }
    out
}

/// The key of these parts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == spelled(Parts { id: id@, lane, place: place@ })))]
pub(super) fn write(id: &[u8; 16], lane: Option<(u64, u32)>, place: &[u8]) -> Vec<u8> {
    let mut out = match lane {
        Some((generation, start)) => {
            let mut out = start_of_layout(id, generation);
            out.extend_from_slice(&[(start >> 24) as u8, (start >> 16) as u8, (start >> 8) as u8, start as u8]);
            #[cfg(verus_keep_ghost)]
            proof! { assert(out@ =~= head(id@, true) + big_endian::bytes(generation) + word(start)); }
            out
        }
        None => start_of(id, false),
    };
    out.extend_from_slice(place);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= spelled(Parts { id: id@, lane, place: place@ })); }
    out
}

/// What the row key names, or `None` where it is no key of a reaction at a place of at most `most` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some == (named(data@, most as int) is Some),
        out matches Some(key) ==> named(data@, most as int) == Some(Parts { id: key.id@, lane: key.lane, place: key.place@ }),
))]
pub(super) fn read(data: &[u8], most: usize) -> Option<ReactionKey<'_>> {
    if data.len() < HEAD || data[0] != 0xff { return None; }
    let (lane, place) = if data[1] == 0xff {
        (None, &data[HEAD..])
    } else if data[1] == 0xfd {
        let (generation, rest) = big_endian::split(&data[HEAD..])?;
        if generation == 0 || rest.len() < 4 { return None; }
        let start = (rest[0] as u32) << 24 | (rest[1] as u32) << 16 | (rest[2] as u32) << 8 | rest[3] as u32;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rest@ =~= data@.skip(26));
            assert(rest@.skip(4) =~= data@.skip(30));
        }
        (Some((generation, start)), &rest[4..])
    } else {
        return None;
    };
    if place.is_empty() || place.len() > most { return None; }
    let mut id = [0u8; 16];
    let mut nil = true;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 16, data@.len() >= 18, id@.len() == 16,
            forall|j: int| 0 <= j < i ==> #[trigger] id@[j] == data@[j + 2],
            nil ==> forall|j: int| 0 <= j < i ==> #[trigger] id@[j] == 0,
            !nil ==> exists|j: int| 0 <= j < i && #[trigger] id@[j] != 0,
        decreases 16 - i,
    ))]
    while i < 16 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = id@; }
        id[i] = data[i + 2];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(forall|j: int| 0 <= j < i ==> #[trigger] id@[j] == before[j]);
            if !nil {
                let j = choose|j: int| 0 <= j < i && #[trigger] before[j] != 0;
                assert(id@[j] != 0);
            }
        }
        nil = nil && id[i] == 0;
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(id@ =~= data@.subrange(2, 18)); }
    if nil { None } else { Some(ReactionKey { id, lane, place }) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_reads_back_and_every_other_row_key_does_not() {
        let id = [7u8; 16];
        for lane in [None, Some((1, 0)), Some((u64::MAX, 0x0102_0304))] {
            let bytes = write(&id, lane, b"place");
            assert_eq!(read(&bytes, 5), Some(ReactionKey { id, lane, place: b"place" }));
            assert_eq!(read(&bytes, 4), None);
            assert_eq!(read(&write(&id, lane, b""), 5), None);
            assert_eq!(read(&write(&[0; 16], lane, b"place"), 5), None);
        }
        assert!(write(&id, Some((9, 1)), b"p").starts_with(&start_of_layout(&id, 9)));
        assert_eq!(read(&write(&id, Some((0, 1)), b"p"), 5), None);
        assert_eq!(read(&start_of_layout(&id, 9), 5), None);
        assert_eq!(read(b"\xff\xfe0123456789abcdefplace", 5), None);
    }
}
