// What a reader may do with a length that came from outside.

#[allow(unused_imports)]
use crate::stated::{FIRST_ROOM, Stated};
use vstd::prelude::*;

verus! {

/// A count that is given as a size leaves every item its least bytes, so none is read past the end.
fn every_counted_item_has_its_bytes(stated: u64, bytes: &[u8], least: usize, item: usize)
    requires 0 < least,
{
    if let Ok(count) = Stated::new(stated).items(bytes.len(), least) {
        assert(count == stated);
        if item < count {
            assert(item * least + least <= count * least) by (nonlinear_arith) requires 0 <= item < count, 0 < least;
            let last = bytes[item * least + (least - 1)];
        }
    }
}

/// A refused count is one that the bytes cannot hold.
fn a_count_that_fits_is_not_refused(stated: u64, bytes: &[u8], least: usize)
    requires 0 < least, stated * least <= bytes@.len(),
{
    let count = Stated::new(stated).items(bytes.len(), least);
    assert(count is Ok);
}

/// A reader that asks for room step by step ends with exactly the stated bytes. While a step waits, the room is at most
/// twice what arrived, or that and the first room.
fn a_stated_length_takes_room_as_it_arrives(stated: u64, grant: usize) -> (out: Option<usize>)
    ensures
        out is None <==> stated > grant,
        out matches Some(held) ==> held == stated,
{
    let mut arriving = match Stated::new(stated).arriving(grant) {
        Ok(arriving) => arriving,
        Err(_) => return None,
    };
    let mut held: usize = 0;
    loop
        invariant arriving.held() == held, arriving.stated() == stated, held <= stated, stated <= grant,
        ensures held == stated,
        decreases stated - held,
    {
        match arriving.step() {
            Some(next) => {
                assert(next.start == held && next.end <= 2 * held + FIRST_ROOM);
                held = next.end;
            }
            None => break,
        }
    }
    Some(held)
}

/// Model each successful read_exact by the next slice of the input stream.
/// A short last read cannot yield a frame, and the next frame is never part of the one returned.
fn peer_frame_preserves_the_suffix(input: &[u8], stated: u32, grant: usize) -> (out: Option<usize>)
    ensures
        out is None <==> stated > grant || stated > input@.len(),
        out matches Some(n) ==> n == stated,
{
    let mut arriving = match Stated::new(stated as u64).arriving(grant) {
        Err(_) => return None,
        Ok(arriving) => arriving,
    };
    let mut held = 0usize;
    let ghost mut collected: Seq<u8> = Seq::empty();
    assert(collected =~= input@.subrange(0, 0));
    loop
        invariant
            arriving.held() == held, arriving.stated() == stated,
            held <= stated <= grant, held <= input@.len(),
            collected == input@.subrange(0, held as int),
        decreases stated - held,
    {
        let next = match arriving.step() {
            None => {
                let rest = input.split_at(held).1;
                assert(collected == input@.subrange(0, stated as int));
                assert(collected + rest@ =~= input@);
                return Some(held);
            }
            Some(next) => next,
        };
        if input.len() < next.end {
            assert(input@.len() < stated);
            return None;
        }
        let through = input.split_at(next.end).0;
        let chunk = through.split_at(next.start).1;
        proof {
            assert(chunk@ =~= input@.subrange(held as int, next.end as int));
            collected = collected + chunk@;
            assert(collected =~= input@.subrange(0, next.end as int));
        }
        held = next.end;
    }
}

}
