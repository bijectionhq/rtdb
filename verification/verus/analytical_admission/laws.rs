use crate::{lex, reply_step::{Envelope, Selection, advances, envelope, select_cut}};
use crate::reply_step::{Cursor, progress};
use crate::request_step::{CursorTerm, Scalar, write_term};
use crate::refusal_step::{Cause, ReadError, admit_refusal_step, diagnose_step, status, PAGE_BYTES, MESSAGE_SIZE};
use crate::error::{BusyKind, IncorrectKind, Kind, LimitKind};
use vstd::prelude::*;

verus! {

/// The same producer name means the same erasure on a Busy refusal and a proxied Busy status.
fn busy_transports_agree(code: String, erased: &[u8]) {
    let kind = Kind::Busy(BusyKind::Busy);
    let proxied = status(&kind, None, Some(code.as_str().as_bytes()), erased);
    let direct = diagnose_step(Ok(Some(Cause::Busy(code))), erased);
    let shrink = direct.page_size_exceeded();
    assert(proxied is Erased <==> direct is ErasedSinceBasis);
    assert(proxied is Other <==> direct == ReadError::Busy(code));
    assert(!shrink);
}

/// A storage work refusal and a message ceiling remain distinct even with a matching busy diagnostic.
fn storage_work_is_not_a_byte_ceiling(name: &[u8], limit: Option<u64>) {
    let work = Kind::Incorrect(IncorrectKind::RowPageUnbounded);
    let size = Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MessageSize));
    let work_status = status(&work, None, Some(name), name);
    let size_status = status(&size, None, Some(name), name);
    let work_refusal = diagnose_step(Ok(Some(Cause::RowPageUnbounded)), name);
    let size_refusal = diagnose_step(Ok(Some(Cause::OrdinaryLimit(MESSAGE_SIZE, limit))), name);
    let retry_work = work_refusal.page_size_exceeded();
    let retry_size = size_refusal.page_size_exceeded();
    assert(work_status is RowPageUnbounded && work_refusal is RowPageUnbounded && !retry_work);
    assert(size_status is MessageSize && retry_size);
}

/// Joining the descriptor walk of a nested message cannot hide either a count breach or an allocation breach.
fn admitted_children(
    frame: usize, child_frame: usize, prior: crate::fields_rule::Walked, child: crate::fields_rule::Walked,
)
    requires child_frame <= frame,
{
    let total = crate::fields_rule::merge_walks(prior, child);
    let accepted = crate::reply_step::within_budget(total.too_many, frame, total.memory);
    let part = crate::reply_step::within_budget(child.too_many, child_frame, child.memory);
    assert(accepted ==> part);
    assert(accepted ==> prior.memory as int + child.memory <= 134217728);
}

/// Only a decoded ordinary byte limit permits a smaller page.
fn retry_keeps_the_ordinary_bound<C, W>(
    effect: i32, recorded: Option<&C>, work: &[W], cause: Option<Cause>, erased: &[u8],
) {
    let admitted = admit_refusal_step(effect, recorded, work, cause);
    let error = diagnose_step(admitted, erased);
    let shrink = error.page_size_exceeded();
    let action = error.page_step();
    assert(action is TooLarge <==> shrink);
    assert(action is Malformed <==> error is Protocol);
    assert(shrink <==> (effect == 1 && recorded is None && work@.len() == 0
        && (cause matches Some(Cause::OrdinaryLimit(kind, limit))
        && (kind == PAGE_BYTES || kind == MESSAGE_SIZE))));
    if let ReadError::LimitExceeded { kind, limit } = error {
        assert(effect == 1 && recorded is None && work@.len() == 0);
        assert(cause == Some(Cause::OrdinaryLimit(kind, limit)));
        assert(shrink <==> kind == PAGE_BYTES || kind == MESSAGE_SIZE);
    }
}

/// An exact selection cannot splice a cut from another database into an admitted envelope.
fn exact_identity<T>(
    request: &[u8], received: &[u8], outcome: Option<T>, cut: &[u8], position: u64, requested: u64, timed: bool,
) {
    let reply = envelope(received, request, outcome);
    let selection = select_cut(cut, request, position, requested, timed);
    if let Envelope::Addressed(value) = reply {
        assert(outcome == Some(value));
        if let Selection::Exact(at) = selection {
            assert(received@ == cut@ && cut@ == request@ && request@.len() == 16);
            assert(at == position && at == requested && (position > 0 || !timed));
        }
    }
}

/// M59. Reopening the exact request fields preserves every key byte and the optional signed time.
fn resume_round_trip(key: &[u8], start: Option<i64>) {
    let first = write_term(CursorTerm::Key(key));
    let (arity, second) = match start {
        None => (1usize, None),
        Some(time) => (2usize, Some(write_term(CursorTerm::Start(time)))),
    };
    let opened = crate::reply_step::cursor_position(arity, Some(first), second);
    assert(opened == if key@.len() > 0 { Cursor::Key(key, start) } else { Cursor::Malformed });
}

/// M59. Reissuing an accepted continuation preserves both oneof tags and the exact field count.
fn resume_reencodes<'a>(arity: usize, first: Option<Scalar<'a>>, second: Option<Scalar<'a>>) {
    if let Cursor::Key(key, start) = crate::reply_step::cursor_position(arity, first, second) {
        let head = write_term(CursorTerm::Key(key));
        assert(first == Some(head));
        match start {
            None => assert(arity == 1 && second is None),
            Some(time) => {
                let tail = write_term(CursorTerm::Start(time));
                assert(arity == 2 && second == Some(tail));
            },
        }
    }
}

/// M59. Reissuing a cursor as the predecessor can never turn its replay into a first step.
fn reissued_cursor_cannot_restart(key: &[u8], start: Option<i64>) {
    let first = write_term(CursorTerm::Key(key));
    let (arity, second) = match start {
        None => (1usize, None),
        Some(time) => (2usize, Some(write_term(CursorTerm::Start(time)))),
    };
    let opened = crate::reply_step::cursor_position(arity, Some(first), second);
    let initial = progress(None, opened);
    let replay = progress(Some(opened), opened);
    let malformed = progress(Some(Cursor::Malformed), opened);
    proof! { lex::order(key@, key@); }
    assert(initial is Forward <==> key@.len() > 0);
    assert(replay is Stalled <==> key@.len() > 0);
    assert(replay is Malformed <==> key@.len() == 0);
    assert(malformed is Malformed);
}

/// The next page has the same number of terms even when its key differs.
fn resume_preserves_shape(a: &[u8], b: &[u8], x: Option<i64>, y: Option<i64>, n: usize, m: usize) {
    let left_time = match x { None => None, Some(t) => Some(Scalar::TimestampMicros(t)) };
    let right_time = match y { None => None, Some(t) => Some(Scalar::TimestampMicros(t)) };
    let old = crate::reply_step::cursor_position(n, Some(Scalar::Binary(a)), left_time);
    let new = crate::reply_step::cursor_position(m, Some(Scalar::Binary(b)), right_time);
    let step = progress(Some(old), new);
    if let (Cursor::Key(left, start), Cursor::Key(right, end)) = (old, new) {
        let forward = advances(left, right, start, end);
        assert(step is Forward <==> forward);
        proof! { lex::order(a@, b@); }
        assert(forward ==> n == m && (n == 1 || n == 2));
        assert(forward && a@ == b@ ==> n == 2);
    }
}

/// No pair of successful page transitions can return to the original cursor.
fn forward_only(a: &[u8], b: &[u8], x: Option<i64>, y: Option<i64>) {
    let forward = advances(a, b, x, y);
    let back = advances(b, a, y, x);
    proof! { lex::order(a@, b@); }
    assert(!(forward && back));
}

/// A continuation can skip an intermediate page without losing strict progress.
fn skip_page(a: &[u8], b: &[u8], c: &[u8], x: Option<i64>, y: Option<i64>, z: Option<i64>) {
    let first = advances(a, b, x, y);
    let second = advances(b, c, y, z);
    let direct = advances(a, c, x, z);
    proof! {
        if lex::before(a@, b@) && lex::before(b@, c@) {
            lex::transitive(a@, b@, c@);
        }
    }
    assert(first && second ==> direct);
}

}
