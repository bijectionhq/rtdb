#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_format;
extern crate self as rtdb_value;
extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/storage-encoding/src/sequence.rs"]
pub mod sequence;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_tx_contract;
extern crate self as rtdb_typed_model;
extern crate self as rtdb_typed_engine;
extern crate self as rtdb_domain;

#[path = "../../../rust/crates/domain/src/retry_identity/slot.rs"]
mod retry_identity;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
mod varint;

#[path = "../../../rust/crates/storage-encoding/src/submessage.rs"]
mod submessage;

#[path = "../../../rust/crates/tx/src/transact/receipts/body.rs"]
mod body;

#[path = "../../../rust/crates/tx/src/transact/recorded.rs"]
mod recorded;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
use kind::Overload;
#[path = "../../../rust/crates/value/src/error_w43_step.rs"]
mod error_w43_step;
#[path = "../../../rust/crates/value/src/error_w46_step.rs"]
mod error_w46_step;
#[path = "../../../rust/crates/value/src/error/names.rs"]
mod names;
use names::ROW_PAGE_UNBOUNDED;
#[path = "../../../rust/crates/value/src/error/same_kind.rs"]
mod same_kind;
#[path = "../../../rust/crates/value/src/error/code.rs"]
pub mod code;
#[path = "../../../rust/crates/value/src/error/public.rs"]
pub mod public;
pub mod error {
    pub use crate::public;
    pub use crate::code::*;
    pub use crate::kind::*;
    pub(crate) use crate::same_kind;
}

#[path = "../../../rust/crates/tx/src/transact/refusal_label.rs"]
mod refusal_label;

#[path = "../../../rust/crates/tx/src/transact/failed_guards.rs"]
mod failed_guards;

#[path = "../../../rust/crates/tx-contract/src/transaction_api/settlement.rs"]
pub(crate) mod transaction;

mod transaction_api {
    pub(crate) use super::transaction as settlement;
}

#[path = "../../../rust/crates/tx/src/transact/answer.rs"]
mod answer;

#[path = "../../../rust/crates/tx/src/transact/answer_writer.rs"]
mod answer_writer;

mod storage;

#[path = "../../../rust/crates/storage-encoding/src/id/place.rs"]
mod place;

mod id {
    pub use crate::place::Place;
}

#[path = "../../../rust/crates/fold-core/src/temporal/time_map/address.rs"]
mod address;

#[path = "../../../rust/crates/fold-core/src/ancestry.rs"]
mod ancestry;

#[path = "../../../rust/crates/domain/src/cut_selection.rs"]
mod cut_selection;

mod persisted {
    pub use crate::receipt::ReceiptVersion;
}

mod judge {
    pub use crate::judge_step;
}

#[path = "../../../rust/crates/typed-engine/src/judge/judge_step.rs"]
pub mod judge_step;

#[path = "../../../rust/crates/tx/src/transact/receipts/query.rs"]
mod query;

mod round;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/account.rs"]
mod account;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/slot.rs"]
mod slot;

#[path = "../../../rust/crates/tx/src/transact/receipts/retained.rs"]
mod retained;

mod delivery;
use delivery::{Event, coordinates, read};

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;

#[path = "../../../rust/crates/storage-encoding/src/time/event_order.rs"]
mod event_order;

#[path = "../../../rust/crates/format/src/event/operation.rs"]
mod event;

#[path = "../../../rust/crates/adapter-feeds/src/scope_filter/image_step.rs"]
mod image_step;

#[path = "../../../rust/crates/fold-persisted/src/persisted/visible/receipt.rs"]
mod receipt;

#[path = "../../../rust/crates/fold-persisted/src/persisted/visible/selection.rs"]
mod selection;

use vstd::prelude::*;
use selection::{Coordinate, clear, select, wins};
use event::Operation;
use receipt::{ReceiptVersion, selected_receipt};
use timestamp::Timestamp;

verus! {

/// Lexicographic order of the actual sort key.
spec fn before(x: event_order::Key, y: event_order::Key) -> bool {
    x.0.0 < y.0.0 || (x.0 == y.0 && (x.1.0 < y.1.0 || (x.1.0 == y.1.0 && x.1.1 < y.1.1)))
}

spec fn earlier(left: Option<(i64, u64)>, a: u32, right: Option<(i64, u64)>, b: u32) -> bool {
    match (left, right) {
        (None, None) => a < b,
        (None, Some(_)) => true,
        (Some(_), None) => false,
        (Some((tx, i)), Some((ty, j))) => tx < ty || (tx == ty && i < j),
    }
}

/// Different source coordinates collide only if they differ on the
/// unused commit position of an already positioned event.
fn order_embedding(
    x: Timestamp, left: Option<(i64, u64)>, a: u32,
    y: Timestamp, right: Option<(i64, u64)>, b: u32,
) {
    let first = event_order::precedence(x, left, a);
    let second = event_order::precedence(y, right, b);
    assert(before(first, second) <==> x.0 < y.0 || (x == y && earlier(left, a, right, b)));
    assert(first == second <==> x == y && left == right && (left is Some || a == b));
}

/// With the unpositioned class below every signed transaction, no
/// strictly increasing nonnegative numbering can use a smaller bucket.
proof fn smallest_bucket(rank: spec_fn(Option<i64>) -> nat, tx: i64)
    requires
        rank(None) < rank(Some(i64::MIN)),
        forall|a: i64, b: i64| a < b ==> #[trigger] rank(Some(a)) < #[trigger] rank(Some(b)),
    ensures rank(Some(tx)) >= event_order::bucket(Some((tx, 0))),
    decreases tx - i64::MIN,
{
    if tx > i64::MIN {
        let prior = (tx - 1) as i64;
        smallest_bucket(rank, prior);
        assert(rank(Some(prior)) < rank(Some(tx)));
    }
}

proof fn unsigned_word_insufficient(rank: spec_fn(Option<i64>) -> nat)
    requires
        rank(None) < rank(Some(i64::MIN)),
        forall|a: i64, b: i64| a < b ==> #[trigger] rank(Some(a)) < #[trigger] rank(Some(b)),
    ensures rank(Some(i64::MAX)) > u64::MAX,
{
    smallest_bucket(rank, i64::MAX);
}

/// In particular an older body cannot make a redacted answer comparable
/// or contribute its own position or recording time.
fn redaction_does_not_fall_through<B>(body: B, position: u64, time: i64, at: i64)
    requires at < i64::MAX,
{
    let rows: [Event<B, ()>; 2] = [
        Event { op: Operation::Redacted, position, system_time: Timestamp(time),
            lower: i64::MIN, upper: i64::MAX },
        Event { op: Operation::Put(body), position: 0, system_time: Timestamp(i64::MIN),
            lower: i64::MIN, upper: i64::MAX },
    ];
    let (ordinary, receipt) = read(&rows, at, None);
    assert(wins(coordinates(rows@), at, None, 0));
    assert(ordinary is None);
    assert(receipt == Some(ReceiptVersion::Redacted { position, system_time: Timestamp(time) }));
}

/// Dropping the commit position on unpositioned events makes the two
/// orders tie, even though opposite orders disclose different answers.
fn tied_unpositioned_events(time: Timestamp, a: u32, b: u32)
    requires a < b,
{
    let older = event_order::precedence(time, None, a);
    let newer = event_order::precedence(time, None, b);
    assert(older.0 == newer.0 && older.1.0 == newer.1.0 && before(older, newer));
    let put = || -> (row: Event<u64, ()>)
        ensures row.op == Operation::<u64, ()>::Put(7), row.lower == 0, row.upper == 1,
    {
        Event { op: Operation::Put(7), position: 0, system_time: time, lower: 0, upper: 1 }
    };
    let redact = || -> (row: Event<u64, ()>)
        ensures row.op is Redacted, row.lower == 0, row.upper == 1,
    {
        Event { op: Operation::Redacted, position: 0, system_time: time, lower: 0, upper: 1 }
    };
    let ordered = [redact(), put()];
    let reversed = [put(), redact()];
    let (fresh, hidden) = read(&ordered, 0, None);
    let (stale, exposed) = read(&reversed, 0, None);
    assert(wins(coordinates(ordered@), 0, None, 0));
    assert(wins(coordinates(reversed@), 0, None, 0));
    assert(fresh is None && hidden matches Some(ReceiptVersion::Redacted { .. }));
    assert(stale == Some(&7u64) && exposed matches Some(ReceiptVersion::Body { .. }));
}

fn selected(rows: &[Coordinate], valid: i64, system: Option<i64>) -> (out: Option<&Coordinate>)
    ensures
        out is Some <==> (exists|i: int| #[trigger] wins(rows@, valid, system, i)),
        forall|i: int| #[trigger] wins(rows@, valid, system, i) ==> out == Some(&rows@[i]),
{
    let read = |row: &Coordinate| -> (result: Coordinate)
        ensures result == *row,
    {
        *row
    };
    let out = select(rows, valid, system, read);
    proof { assert(selection::projects(rows@, read, rows@)); }
    out
}

spec fn decisive(rows: Seq<Coordinate>, valid: i64, system: Option<i64>) -> bool {
    valid == i64::MAX || !clear(rows, valid, system, rows.len() as int)
}

/// A prefix with a covering row or a visible erase determines the exact
/// winner regardless of the older history. No interval covers the open
/// upper sentinel, even if the whole history is retained.
proof fn prefix_suffices(
    prefix: Seq<Coordinate>, tail: Seq<Coordinate>, valid: i64, system: Option<i64>, i: int,
)
    requires decisive(prefix, valid, system),
    ensures wins(prefix + tail, valid, system, i) == wins(prefix, valid, system, i),
{
    if 0 <= i < prefix.len() {
        assert((prefix + tail)[i] == prefix[i]);
        if clear(prefix, valid, system, i) {
            assert forall|j: int| 0 <= j < i implies
                !(#[trigger] (prefix + tail)[j]).active(valid, system) by {
                assert((prefix + tail)[j] == prefix[j]);
            }
        }
        if clear(prefix + tail, valid, system, i) {
            assert forall|j: int| 0 <= j < i implies
                !(#[trigger] prefix[j]).active(valid, system) by {
                assert((prefix + tail)[j] == prefix[j]);
            }
        }
    }
    if i >= prefix.len() && clear(prefix + tail, valid, system, i) {
        assert forall|j: int| 0 <= j < prefix.len() implies
            !(#[trigger] prefix[j]).active(valid, system) by {
            assert((prefix + tail)[j] == prefix[j]);
        }
    }
}

/// Necessity for the language of arbitrary older coordinate sequences.
/// A single older put distinguishes every prefix that fails to settle.
proof fn exact_stop(prefix: Seq<Coordinate>, valid: i64, system: Option<i64>)
    ensures
        decisive(prefix, valid, system) <==>
            (forall|tail: Seq<Coordinate>, i: int|
                #[trigger] wins(prefix + tail, valid, system, i) == wins(prefix, valid, system, i)),
{
    if decisive(prefix, valid, system) {
        assert forall|tail: Seq<Coordinate>, i: int| #[trigger] wins(prefix + tail, valid, system, i)
            == wins(prefix, valid, system, i) by {
            prefix_suffices(prefix, tail, valid, system, i);
        }
    } else {
        let old = Coordinate { system: i64::MIN, lower: i64::MIN, upper: i64::MAX, erase: false };
        let tail = seq![old];
        let i = prefix.len() as int;
        assert(clear(prefix + tail, valid, system, i));
        assert(wins(prefix + tail, valid, system, i));
        assert(!wins(prefix, valid, system, i));
    }
}

fn stop_after(rows: &[Coordinate], end: usize, valid: i64, system: Option<i64>)
    requires end <= rows@.len(), decisive(rows@.take(end as int), valid, system),
{
    let prefix = &rows[..end];
    let full = selected(rows, valid, system);
    let shortened = selected(prefix, valid, system);
    assert(prefix@ + rows@.skip(end as int) =~= rows@);
    assert forall|i: int| #[trigger] wins(rows@, valid, system, i)
        == wins(prefix@, valid, system, i) by {
        prefix_suffices(prefix@, rows@.skip(end as int), valid, system, i);
    }
    if let Some(_) = full {
        let ghost i = choose|i: int| wins(rows@, valid, system, i);
        assert(wins(prefix@, valid, system, i));
        assert(prefix@[i] == rows@[i]);
        assert(full == Some(&rows@[i]));
        assert(shortened == Some(&prefix@[i]));
    } else if let Some(_) = shortened {
        let ghost i = choose|i: int| wins(prefix@, valid, system, i);
        assert(wins(rows@, valid, system, i));
        assert(false);
    }
    assert(full == shortened);
}

fn erase_respects_both_cuts() {
    let newest = Coordinate { system: 7, lower: 2, upper: 4, erase: false };
    let barrier = Coordinate { system: 6, lower: 0, upper: 0, erase: true };
    let original = Coordinate { system: 5, lower: 0, upper: 9, erase: false };
    let rows = [newest, barrier, original];
    let before = selected(&rows, 3, Some(5));
    let erased = selected(&rows, 3, Some(6));
    let restored = selected(&rows, 2, Some(7));
    let upper = selected(&rows, 4, None);
    assert(wins(rows@, 3, Some(5), 2));
    assert(wins(rows@, 2, Some(7), 0));
    assert(before == Some(&original));
    assert(erased is None);
    assert(restored == Some(&newest));
    assert(upper is None);
}

/// Prepending a fork edge intersects the parent's shared prefix with
/// the new cut. The parent itself shares exactly through the cut.
proof fn prepend(
    rows: Seq<ancestry::Ancestor>, edge: ancestry::Ancestor, id: [u8; 16], p: u64,
)
    ensures ancestry::inherited(seq![edge] + rows, id, p) <==>
        p <= edge.forked_at && (id == edge.database_id || ancestry::inherited(rows, id, p)),
{
    let next = seq![edge] + rows;
    if ancestry::inherited(next, id, p) {
        let i = choose|i: int| #[trigger] ancestry::path(next, id, p, i);
        assert(next[0] == edge);
        if i > 0 {
            assert(next[i] == rows[i - 1]);
            assert forall|j: int| 0 <= j < i implies p <= (#[trigger] rows[j]).forked_at by {
                assert(next[j + 1] == rows[j]);
            }
            assert(ancestry::path(rows, id, p, i - 1));
        }
    } else if p <= edge.forked_at {
        if id == edge.database_id {
            assert(ancestry::path(next, id, p, 0));
        } else if ancestry::inherited(rows, id, p) {
            let i = choose|i: int| #[trigger] ancestry::path(rows, id, p, i);
            assert(next[i + 1] == rows[i]);
            assert forall|j: int| 0 <= j <= i + 1 implies p <= (#[trigger] next[j]).forked_at by {
                if j > 0 { assert(next[j] == rows[j - 1]); }
            }
            assert(ancestry::path(next, id, p, i + 1));
        }
    }
}

/// A returned bound is the exact state for one foreign issuer. The
/// larger endpoint distinguishes any unequal pair, including a zero
/// prefix on one path and no path at all on the other.
fn issuer_state(
    a: &[ancestry::Ancestor], b: &[ancestry::Ancestor], local: [u8; 16], issuer: [u8; 16],
) -> (witness: Option<u64>)
    requires local != issuer,
    ensures
        witness is None <==> (forall|p: u64| #[trigger] ancestry::inherited(a@, issuer, p)
            == ancestry::inherited(b@, issuer, p)),
        witness matches Some(p) ==> ancestry::inherited(a@, issuer, p) != ancestry::inherited(b@, issuer, p),
{
    let left = ancestry::Ancestor::shared_through(a, issuer);
    let right = ancestry::Ancestor::shared_through(b, issuer);
    if left == right {
        assert forall|p: u64| #[trigger] ancestry::inherited(a@, issuer, p) == ancestry::inherited(b@, issuer, p) by {}
        return None;
    }
    let p = match (left, right) {
        (Some(x), Some(y)) => x.max(y),
        (Some(x), None) => x,
        (None, Some(y)) => y,
        (None, None) => return None,
    };
    let stays = ancestry::Ancestor::contains_origin(a, local, issuer, p);
    let changes = ancestry::Ancestor::contains_origin(b, local, issuer, p);
    assert(stays != changes);
    Some(p)
}

/// The nearest fork can shorten the reach of a distant issuer. Dropping
/// that edge admits a receipt outside the shared history.
fn intervening_fork(local: [u8; 16], parent: [u8; 16], issuer: [u8; 16])
    requires local != issuer, parent != issuer,
{
    let edge = ancestry::Ancestor { database_id: parent, forked_at: 4 };
    let older = ancestry::Ancestor { database_id: issuer, forked_at: 8 };
    let child = [edge, older];
    let direct = [older];
    let shared = ancestry::Ancestor::contains_origin(&child, local, issuer, 4);
    let beyond = ancestry::Ancestor::contains_origin(&child, local, issuer, 5);
    let lost = ancestry::Ancestor::contains_origin(&direct, local, issuer, 5);
    proof {
        assert(child@ =~= seq![edge] + direct@);
        prepend(direct@, edge, issuer, 4);
        prepend(direct@, edge, issuer, 5);
        assert(ancestry::path(direct@, issuer, 4, 0));
        assert(ancestry::path(direct@, issuer, 5, 0));
    }
    assert(shared && !beyond && lost);
}


/// The namespace frame distinguishes absence and preserves all 32 bytes before hashing.
fn namespace_frames_identify_the_namespace(left: Option<[u8; 32]>, right: Option<[u8; 32]>) {
    let a = address::namespace_frame(&left);
    let b = address::namespace_frame(&right);
    proof {
        if a.0 == b.0 && a.1@ == b.1@ {
            if let (Some(x), Some(y)) = (left, right) {
                assert(x@ == y@);
                assert(x =~= y);
            }
            assert(left == right);
        }
        assert(left == right ==> a.0 == b.0 && a.1@ == b.1@);
    }
}

/// The address recovers its anchor and all 16 bytes of the receipt
/// digest. Every successful parse has a unique canonical re-encoding.
fn address_bijection(
    digest: [u8; 16], other: [u8; 16], anchor: place::Place, id: &[u8],
) {
    let encoded = address::encode(digest, anchor);
    let parsed = address::decode(other, encoded.as_slice());
    if let Some(p) = parsed {
        assert(encoded@ == address::wire(other, p));
        assert forall|i: int| 0 <= i < 16 implies digest@[i] == other@[i] by {
            assert(encoded@[i] == digest@[i]);
            assert(encoded@[i] == other@[i]);
        }
        assert(digest =~= other);
    }
    assert(parsed == if digest == other { Some(anchor) } else { None });
    assert(encoded@.len() == if anchor is Home { 16int } else { 20int });
    if let Some(p) = address::decode(digest, id) {
        let canonical = address::encode(digest, p);
        assert(canonical@ == id@);
    } else {
        assert(forall|p: place::Place| id@ != #[trigger] address::wire(digest, p));
    }
}

/// Sharing a physical digest cannot make two column identities equal.
/// This checks the same read predicate even on noncanonical column keys.
fn check_row(
    digest: [u8; 16], anchor: place::Place, namespace: Option<[u8; 32]>, key: &[u8],
    stored: place::Place, owner: Option<[u8; 32]>, recorded: &[u8],
) {
    let id = address::encode(digest, stored);
    let parsed = address::decode(digest, id.as_slice());
    assert(parsed == Some(stored));
    let accepted = retained::same_row(anchor, key, namespace, parsed.unwrap(), recorded, owner);
    assert(accepted <==> anchor == stored && namespace == owner && key@ == recorded@);
    assert(stored is Home && anchor == place::Place::At([0u8, 0, 0, 0]) ==> !accepted);
}

}

fn main() {}
