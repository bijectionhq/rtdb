//! What was written reads back, so no two sections share their bytes.

use crate::proto_field::lemma_bytes_read;
use vstd::{prelude::*, utf8::{encode_utf8, encode_utf8_decode_utf8}};

use crate::{
    fields::{
        Field, headed_form, many_form, maybe_form, one_form, read_headed, read_many, read_maybe, read_text, text_one, write_headed, write_many,
        write_maybe, write_text,
    },
    index_rows_w46_step::whole,
    newest::DecidedThrough,
    plain::{HistoryFloorRaised, HistoryPinRequestRefused, HistoryWindow, Punctured, RootCovered},
    record::IndexRows,
};

verus! {

proof fn field_keys(a: u8, b: u8, held: bool)
    requires 0 < a <= 15, 0 < b <= 15,
    ensures
        crate::fields::number_key(a) == 8 * a,
        crate::fields::bytes_key(a) == 8 * a + 2,
        crate::fields::number_key(a) != crate::fields::bytes_key(b),
        (crate::fields::number_key(a) == crate::fields::number_key(b)) == (a == b),
        (crate::fields::bytes_key(a) == crate::fields::bytes_key(b)) == (a == b),
        crate::fields::truth(held) == if held { 1int } else { 0int },
{}

/// Reading the first field leaves the following bytes untouched, even if they are malformed.
fn field_prefix<A: Field>(value: A, number: u8, tail: Vec<u8>)
    requires 0 < number <= 15,
{
    let ghost sent = value;
    let ghost suffix = tail@;
    let mut bytes = Vec::new();
    value.put(&mut bytes, number);
    let mut tail = tail;
    bytes.append(&mut tail);
    let read = A::take(bytes.as_slice(), number);
    proof {
        assert(bytes@ == sent.image(number) + suffix);
        if read is Ok {
            let ghost (back, rest) = read->Ok_0;
            A::splits(number, sent, back, suffix, rest@);
        }
        assert(read matches Ok((back, rest)) && back == sent && rest@ == suffix);
    }
}

fn left_out<A: Field + Copy>(held: Option<A>) {
    let bytes = write_maybe(held);
    let read = read_maybe::<A>(bytes.as_slice());
    proof {
        if read is Ok {
            let ghost back = read->Ok_0; maybe_form(back, held); }
    }
    assert(read matches Ok(back) && back == held);
}

fn text<F: Fn(&[u8]) -> Option<String>>(name: &str, decode: F)
    requires crate::submessage::utf8(decode),
{
    let bytes = write_text(name);
    let read = read_text(bytes.as_slice(), decode);
    proof {
        if read is Ok {
            let ghost back = read->Ok_0;
            let none = Seq::<u8>::empty();
            let (a, b) = (encode_utf8(back@), encode_utf8(name@));
            assert(bytes.len() == bytes@.len());
            assert(text_one(back@).len() >= a.len() && text_one(name@).len() >= b.len());
            lemma_bytes_read(10, a, none);
            lemma_bytes_read(10, b, none);
            encode_utf8_decode_utf8(back@);
            encode_utf8_decode_utf8(name@);
        }
    }
    assert(read matches Ok(back) && back@ == name@);
}

fn repeated<A: Field + Copy, B: Field + Copy>(rows: &[(A, B)]) {
    let bytes = write_many(rows);
    let read = read_many::<A, B>(bytes.as_slice());
    proof {
        if read is Ok {
            let ghost back = read->Ok_0;
            assert(bytes.len() == bytes@.len());
            many_form(back@, rows@);
        }
    }
    assert(read matches Ok(back) && back@ == rows@);
}

fn repeated_after_a_head<H: Field + Copy, A: Field + Copy, B: Field + Copy>(head: H, rows: &[(A, B)]) {
    let bytes = write_headed(head, rows);
    let read = read_headed::<H, A, B>(bytes.as_slice());
    proof {
        if read is Ok {
            let ghost back = read->Ok_0;
            assert(bytes.len() == bytes@.len());
            headed_form((back.0, back.1@), (head, rows@));
        }
    }
    assert(read matches Ok(back) && back.0 == head && back.1@ == rows@);
}

fn refused(section: HistoryPinRequestRefused) {
    let bytes = section.payload();
    let read = HistoryPinRequestRefused::read_payload(bytes.as_slice());
    proof {
        if let Ok(held) = read { one_form((held.request, 0u64, 0u64), (section.request, 0u64, 0u64)); }
    }
    assert(read matches Ok(held) && held == section);
}

fn window(section: HistoryWindow) {
    let bytes = section.payload();
    let read = HistoryWindow::read_payload(bytes.as_slice());
    proof {
        if let Ok(held) = read { one_form((held.micros, 0u64, 0u64), (section.micros, 0u64, 0u64)); }
    }
    assert(read matches Ok(held) && held == section);
}

fn floor(section: HistoryFloorRaised) {
    let bytes = section.payload();
    let read = HistoryFloorRaised::read_payload(bytes.as_slice());
    proof {
        if let Ok(held) = read { one_form((held.position.0, held.time, 0u64), (section.position.0, section.time, 0u64)); }
    }
    assert(read matches Ok(held) && held == section);
}

fn punctured(section: Punctured) {
    let bytes = section.payload();
    let read = Punctured::read_payload(bytes.as_slice());
    proof {
        if let Ok(held) = read { one_form((held.issuer.0, held.erase.0, 0u64), (section.issuer.0, section.erase.0, 0u64)); }
    }
    assert(read matches Ok(held) && held == section);
}

fn covered(section: RootCovered) {
    if let Some(bytes) = section.payload() {
        let read = RootCovered::read_payload(bytes.as_slice());
        proof {
            if let Ok(held) = read {
                one_form((held.publication, held.through, held.root), (section.publication, section.through, section.root));
            }
        }
        assert(read matches Ok(held) && held == section);
    }
}

/// A control can arrive over a later decision, including one in a family unknown to this build.
fn family_order(section: DecidedThrough, a: crate::coord::Version, b: crate::coord::Version,
    first: Option<bool>, second: Option<bool>) {
    let mut forward = section;
    forward.fold_family(a, first);
    forward.fold_family(b, second);
    let mut backward = section;
    backward.fold_family(b, second);
    backward.fold_family(a, first);
    assert(forward.0 == backward.0);
    if first.is_none() {
        assert(forward.0 matches Some(held) && held.0 >= a.0);
    }
}

fn missing_sections(version: crate::coord::Version) {
    let mut frontier = DecidedThrough::default();
    frontier.fold_family(version, Some(false));
    let before = frontier.payload();
    assert(before is None);
    frontier.fold_family(version, None);
    assert(frontier.0 == Some(version));

    let rows = IndexRows::default();
    let payload = rows.payload();
    let complete = whole(rows.0);
    assert(payload is None && complete);
}

fn decided(section: DecidedThrough) {
    if let Some(bytes) = section.payload() {
        let read = DecidedThrough::read_payload(bytes.as_slice());
        proof {
            if let Ok(held) = read {
                one_form((held.0->Some_0.0, 0u64, 0u64), (section.0->Some_0.0, 0u64, 0u64));
            }
        }
        assert(read matches Ok(held) && held == section);
    }
}

fn inherited_entries(recorded: Option<bool>) {
    let parent = whole(recorded);
    let child = IndexRows::inherited(parent);
    let complete = whole(child.0);
    assert(complete == parent);
    assert(complete == (recorded != Some(false)));
    assert(!complete ==> child.0 == Some(false));
}

fn index_rows(section: IndexRows) {
    if let Some(bytes) = section.payload() {
        let read = IndexRows::read_payload(bytes.as_slice());
        proof {
            if let Ok(held) = read {
                one_form((held.0->Some_0, 0u64, 0u64), (section.0->Some_0, 0u64, 0u64));
            }
        }
        assert(read matches Ok(held) && held == section);
        if let Ok(held) = read {
            let complete = whole(held.0);
            assert(section.0 == Some(complete));
        }
    }
}

}
