//! When an owner counter is due, and what a decision may do with it. The page that finds the closed counters and the settlement
//! that ends one ask the same functions, so a counter that a page gives can be settled. The Verus area is `owner_counter_step`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;
use {rtdb_value::record_field, rtdb_scalar::signed_bytes};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

pub(super) enum TenureFault {
    Missing,
    Database,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0@ == database@,
    out.1 == Some(owner),
    out.2 == epoch,
))]
pub(super) fn write_tenure(database: [u8; 16], owner: u32, epoch: u64) -> (Vec<u8>, Option<u32>, u64) {
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(&database);
    (out, Some(owner), epoch)
}

/// Check the epoch before the database width. Leave owner presence to the record reader, including owner zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match fields {
        None => out == Err(TenureFault::Missing),
        Some((bytes, owner, epoch)) => if epoch == 0 { out == Err(TenureFault::Missing) }
            else if bytes@.len() != 16 { out == Err(TenureFault::Database) }
            else { out matches Ok((id, read, generation)) && id@ == bytes@ && read == owner && generation == epoch },
    },
))]
pub(super) fn read_tenure(
    fields: Option<(Vec<u8>, Option<u32>, u64)>,
) -> Result<([u8; 16], Option<u32>, u64), TenureFault> {
    let Some((bytes, owner, epoch)) = fields else { return Err(TenureFault::Missing) };
    if epoch == 0 { return Err(TenureFault::Missing); }
    let Some(database) = record_field::fixed::<16>(&bytes) else { return Err(TenureFault::Database) };
    Ok((database, owner, epoch))
}

/// A settlement has no choice of retirement marker. Only the stored field can carry a false one.
pub(super) enum Action<Mark> {
    Retire(Mark),
    Retry { delay_micros: u64, attempt: u32 },
    Park(String),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match action {
        Action::Park(cause) => Action::Park(cause),
        Action::Retry { delay_micros, attempt } => Action::Retry { delay_micros, attempt },
        Action::Retire(()) => Action::Retire(true),
    },
))]
pub(super) fn write_action(action: Action<()>) -> Action<bool> {
    match action {
        Action::Retire(()) => Action::Retire(true),
        Action::Retry { delay_micros, attempt } => Action::Retry { delay_micros, attempt },
        Action::Park(cause) => Action::Park(cause),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match field {
        Some(Action::Retire(true)) => Some(Action::Retire(())),
        Some(Action::Retry { delay_micros, attempt }) => Some(Action::Retry { delay_micros, attempt }),
        Some(Action::Park(cause)) => Some(Action::Park(cause)),
        Some(Action::Retire(false)) | None => None,
    },
))]
pub(super) fn read_action(field: Option<Action<bool>>) -> Option<Action<()>> {
    match field? {
        Action::Retire(mark) => if mark { Some(Action::Retire(())) } else { None },
        Action::Retry { delay_micros, attempt } => Some(Action::Retry { delay_micros, attempt }),
        Action::Park(cause) => Some(Action::Park(cause)),
    }
}

pub(super) enum Edit<A, R, S> {
    Add(A, Vec<R>),
    Settle(S, i64),
}

/// Put an edit in its four protobuf fields, preserving the order and multiplicity of the adds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match decision {
        Edit::Add(actor, adds) => out == (Some(actor), adds, None, None),
        Edit::Settle(settlement, lo) => out.0 is None && out.1@.len() == 0
            && out.2 == Some(settlement) && out.3 == Some(lo),
    },
))]
pub(super) fn write_edit<A, R, S>(decision: Edit<A, R, S>) -> (Option<A>, Vec<R>, Option<S>, Option<i64>) {
    match decision {
        Edit::Add(actor, adds) => (Some(actor), adds, None, None),
        Edit::Settle(settlement, lo) => (None, Vec::new(), Some(settlement), Some(lo)),
    }
}

/// An edit carries either a nonempty batch with its actor or a settlement with its witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match (actor, settlement, witnessed) {
        (Some(a), None, None) => if adds@.len() == 0 { None } else { Some(Edit::Add(a, adds)) },
        (None, Some(s), Some(lo)) => if adds@.len() == 0 { Some(Edit::Settle(s, lo)) } else { None },
        _ => None,
    },
))]
pub(super) fn edit<A, R, S>(actor: Option<A>, adds: Vec<R>, settlement: Option<S>, witnessed: Option<i64>) -> Option<Edit<A, R, S>> {
    match (actor, adds.is_empty(), settlement, witnessed) {
        (Some(a), false, None, None) => Some(Edit::Add(a, adds)),
        (None, true, Some(s), Some(lo)) => Some(Edit::Settle(s, lo)),
        _ => None,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    /// When a counter is due: at once under a new tenure if no attempt settled it yet, else at `due_micros`.
    pub(super) open spec fn due_at_spec(other_tenure: bool, due_micros: i64, tries: u32) -> i64 {
        if other_tenure && tries == 0 { i64::MIN } else { due_micros }
    }
}

#[cfg(test)]
#[test]
fn edits_keep_their_payload_and_refuse_mixed_batches() {
    let (a, rows, s, lo) = write_edit(Edit::<_, _, u8>::Add(7, vec![1, 2, 1]));
    assert!(matches!(edit(a, rows, s, lo), Some(Edit::Add(7, rows)) if rows == [1, 2, 1]));
    let (a, rows, s, lo) = write_edit(Edit::<u8, u8, _>::Settle(9, -1));
    assert!(matches!(edit(a, rows, s, lo), Some(Edit::Settle(9, -1))));
    assert!(edit(None::<u8>, vec![1], Some(9), Some(-1)).is_none());
    assert!(edit(Some(7), vec![1], Some(9), Some(-1)).is_none());
    assert!(edit(Some(7), Vec::<u8>::new(), None::<u8>, None).is_none());
}

/// A total uses all 128 bits of the big-endian word, including its high bit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == signed_bytes::bytes(total as i128),
    out@.len() == 16,
))]
pub(super) fn write_total(total: u128) -> Vec<u8> {
    #[cfg(verus_keep_ghost)]
    proof! { signed_bytes::sixteen_bytes(total as i128); }
    signed_bytes::encode(total as i128)
}

/// Only a positive total can be pending or parked. A retired counter has no amount field.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> data@.len() == 16 && data@ != signed_bytes::bytes(0i128),
    out matches Some(total) ==> total > 0 && data@ == signed_bytes::bytes(total as i128),
))]
pub(super) fn read_total(data: &[u8]) -> Option<u128> {
    let Some(word) = signed_bytes::read(data) else { return None };
    let total = word as u128;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((word as u128) as i128 == word) by (bit_vector);
        if data@ == signed_bytes::bytes(0i128) { signed_bytes::one_number(word, 0i128); }
    }
    if total == 0 { None } else { Some(total) }
}

/// The immutable value held at one revision of a counter.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Image {
    Pending { amount: u128, due_micros: i64, attempt: u32 },
    Parked { amount: u128, cause: String },
    Retired,
}

/// The snapshot stores the total separately from the state.
pub(super) enum Stored {
    Pending(i64, u32),
    Parked(String),
    Retired(bool),
}

pub(super) enum ImageFault {
    State,
    Total,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn image_fields(image: Image) -> (Seq<u8>, Stored) {
        match image {
            Image::Pending { amount, due_micros, attempt } =>
                (signed_bytes::bytes(amount as i128), Stored::Pending(due_micros, attempt)),
            Image::Parked { amount, cause } => (signed_bytes::bytes(amount as i128), Stored::Parked(cause)),
            Image::Retired => (Seq::empty(), Stored::Retired(true)),
        }
    }

    pub(super) open spec fn valid_state(state: Option<Stored>, close_at: i64, limit: usize, bytes: Seq<u8>) -> bool {
        match state {
            Some(Stored::Pending(due, attempt)) => due > 0 && (attempt == 0 ==> due == close_at),
            Some(Stored::Parked(cause)) => 0 < encode_utf8(cause@).len() <= limit,
            Some(Stored::Retired(mark)) => mark && bytes.len() == 0,
            None => false,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out.0@, out.1) == image_fields(*image),
))]
pub(super) fn write_image(image: &Image) -> (Vec<u8>, Stored) {
    match image {
        Image::Pending { amount, due_micros, attempt } => (write_total(*amount), Stored::Pending(*due_micros, *attempt)),
        Image::Parked { amount, cause } => (write_total(*amount), Stored::Parked(cause.clone())),
        Image::Retired => (Vec::new(), Stored::Retired(true)),
    }
}

/// A malformed state takes precedence over a malformed amount, even when both are wrong.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Err(ImageFault::State) <==> !valid_state(state, close_at, limit, bytes@),
    out == Err(ImageFault::Total) <==> valid_state(state, close_at, limit, bytes@)
        && state != Some(Stored::Retired(true)) && (bytes@.len() != 16 || bytes@ == signed_bytes::bytes(0i128)),
    out matches Ok(image) ==> Some(image_fields(image).1) == state && image_fields(image).0 == bytes@,
))]
pub(super) fn read_image(
    bytes: &[u8], state: Option<Stored>, close_at: i64, limit: usize,
) -> Result<Image, ImageFault> {
    match state {
        Some(Stored::Pending(due_micros, attempt)) => {
            if !pending_time(due_micros, attempt, close_at) { return Err(ImageFault::State); }
            let Some(amount) = read_total(bytes) else { return Err(ImageFault::Total) };
            Ok(Image::Pending { amount, due_micros, attempt })
        }
        Some(Stored::Parked(cause)) => {
            let length = cause.as_str().as_bytes().len();
            if length == 0 || length > limit { return Err(ImageFault::State); }
            let Some(amount) = read_total(bytes) else { return Err(ImageFault::Total) };
            Ok(Image::Parked { amount, cause })
        }
        Some(Stored::Retired(mark)) => {
            if !mark || !bytes.is_empty() { return Err(ImageFault::State); }
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@ =~= Seq::<u8>::empty()); }
            Ok(Image::Retired)
        }
        None => Err(ImageFault::State),
    }
}

pub(super) enum HistoryFault {
    Address,
    Empty,
}

/// Every address occurs once in ascending order, closes after its window and has a history.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Err(HistoryFault::Address) <==> (previous is Some && previous != Some(Ordering::Less)) || end >= close,
    out == Err(HistoryFault::Empty) <==> (previous is None || previous == Some(Ordering::Less)) && end < close && images == 0,
    out == Ok(()) <==> (previous is None || previous == Some(Ordering::Less)) && end < close && images > 0,
))]
pub(super) fn snapshot_address(previous: Option<Ordering>, end: i64, close: i64, images: usize) -> Result<(), HistoryFault> {
    if close <= end || !matches!(previous, None | Some(Ordering::Less)) { return Err(HistoryFault::Address); }
    if images == 0 { return Err(HistoryFault::Empty); }
    Ok(())
}

/// Snapshot histories start at a positive revision and never resume after retirement or parking.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (revision > 0 && match previous {
        None => true,
        Some((last, pending)) => pending && last < revision,
    }),
))]
pub(super) fn follows(previous: Option<(u64, bool)>, revision: u64) -> bool {
    if revision == 0 { return false; }
    match previous {
        None => true,
        Some((last, pending)) => pending && revision > last,
    }
}

/// Before the first attempt a counter comes due exactly at its closing time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> due_micros > 0 && (attempt == 0 ==> due_micros == close_at),
))]
pub(super) fn pending_time(due_micros: i64, attempt: u32, close_at: i64) -> bool {
    due_micros > 0 && (attempt != 0 || due_micros == close_at)
}

/// When a counter is due. One that no attempt settled yet is due at once under another tenure than the one that it was opened in,
/// because no add of the old tenure can come any more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    other_tenure && attempt == 0 ==> out == i64::MIN,
    !(other_tenure && attempt == 0) ==> out == due_micros,
))]
pub(super) fn due(other_tenure: bool, due_micros: i64, attempt: u32) -> i64 {
    if other_tenure && attempt == 0 { i64::MIN } else { due_micros }
}

/// From when on a settlement may take a counter. One that `ends` the counter, by a delivery or because the caller parks it, need
/// not wait for a retry of an older tenure: no add can change a counter that was tried, and nobody of that tenure tries it again.
/// A settlement never waits longer than the page, so what a page gives can be settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    other_tenure && (ends || attempt == 0) ==> out == i64::MIN,
    !other_tenure || !(ends || attempt == 0) ==> out == due_micros,
))]
pub(super) fn settles_from(ends: bool, other_tenure: bool, due_micros: i64, attempt: u32) -> i64 {
    if ends && other_tenure { i64::MIN } else { due(other_tenure, due_micros, attempt) }
}

/// Whether a counter that is due at `due` is closed for every reader at `floor`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (due <= floor)))]
pub(super) fn closed(due: i64, floor: i64) -> bool { due <= floor }

/// What a page does with a pending counter.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stand {
    /// It is closed, and the page gives it.
    Closed,
    /// It closes within the asked time, and the page says when.
    Waits,
    /// It closes later than the page asks for.
    Later,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Later <==> due > through,
    out is Closed <==> due <= floor && due <= through,
))]
pub(super) fn stand(due: i64, floor: i64, through: i64) -> Stand {
    if due > through { Stand::Later } else if closed(due, floor) { Stand::Closed } else { Stand::Waits }
}

/// The earlier of the times that a page has seen so far and `due`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= due,
    seen matches Some(first) ==> out <= first,
    out == due || seen == Some(out),
))]
pub(super) fn earliest(seen: Option<i64>, due: i64) -> i64 {
    match seen {
        Some(first) => if first < due { first } else { due },
        None => due,
    }
}

/// Judges one pending counter for a page: returns `true` when it is closed and belongs on this page; otherwise updates
/// `next_due` if it closes within `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(closed_now => ensures
    closed_now <==> due_at_spec(other_tenure, due_micros, tries) <= floor
        && due_at_spec(other_tenure, due_micros, tries) <= through,
    closed_now ==> *final(next_due) == *old(next_due),
    due_at_spec(other_tenure, due_micros, tries) > through ==> *final(next_due) == *old(next_due),
    !closed_now && due_at_spec(other_tenure, due_micros, tries) <= through ==> match *final(next_due) {
        Some(chosen) => chosen <= due_at_spec(other_tenure, due_micros, tries)
            && (match *old(next_due) { Some(first) => chosen <= first, None => true })
            && (chosen == due_at_spec(other_tenure, due_micros, tries) || *old(next_due) == Some(chosen)),
        None => false,
    },
))]
pub(super) fn visit_pending(
    other_tenure: bool, due_micros: i64, tries: u32, floor: i64, through: i64, next_due: &mut Option<i64>,
) -> bool {
    let due_at = due(other_tenure, due_micros, tries);
    match stand(due_at, floor, through) {
        Stand::Closed => true,
        Stand::Waits => {
            *next_due = Some(earliest(*next_due, due_at));
            false
        }
        Stand::Later => false,
    }
}

/// When the retry `next` of a counter with `attempt` attempts is due, asked at `at`. None where it is not the next attempt or its
/// time does not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> next == attempt + 1 && delay <= i64::MAX && at + delay <= i64::MAX,
    out matches Some(due) ==> due == at + delay,
))]
pub(super) fn retried(attempt: u32, next: u32, at: i64, delay: u64) -> Option<i64> {
    if attempt == u32::MAX || next != attempt + 1 { return None; }
    if at >= 0 {
        if delay > (i64::MAX - at) as u64 { return None; }
        return Some(at + delay as i64);
    }
    if delay > i64::MAX as u64 { return None; }
    Some(at + delay as i64)
}

/// The amount that an add to a counter that closes at `close_at` finds. `standing` says when the counter closes that has the
/// address, and what it holds while it is owed. An add changes no counter that was tried, parked or retired, for its receiver
/// can have it already, and none that closes at another time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    standing is None ==> out == Some(0u128),
    standing matches Some((closes, owed)) ==> (out is Some <==> closes == close_at && owed is Some && owed->Some_0.1 == 0),
    standing is Some && out is Some ==> out->Some_0 == standing->Some_0.1->Some_0.0,
))]
pub(super) fn found(standing: Option<(i64, Option<(u128, u32)>)>, close_at: i64) -> Option<u128> {
    let Some((closes, owed)) = standing else { return Some(0) };
    match owed {
        Some((amount, attempt)) => if closes == close_at && attempt == 0 { Some(amount) } else { None },
        None => None,
    }
}

/// A counter that is still owed.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Owed {
    /// It was opened in another tenure than the one that settles.
    pub(super) other_tenure: bool,
    pub(super) revision: u64,
    pub(super) due_micros: i64,
    pub(super) attempt: u32,
}

/// What a settlement does to the counter.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Settled {
    /// It was made for another image of the counter.
    OtherRevision,
    /// The counter is still open, or the retry is not its next one.
    Refused,
    /// The counter is owed no more.
    Ends,
    /// The counter is tried again.
    Waits { due_micros: i64, attempt: u32 },
}

/// Judges a settlement of the image `named` at `at`, under the witness `floor`. `retry` is the attempt and the delay that it asks
/// for, and none ends the counter.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is OtherRevision <==> owed.revision != named,
    // No counter settles while an add can still come.
    out is Ends || out is Waits ==> owed.due_micros <= floor || (owed.other_tenure && (retry is None || owed.attempt == 0)),
    out is Ends ==> retry is None,
    out matches Settled::Waits { due_micros, attempt } ==> retry matches Some(retry)
        && attempt == retry.0 && attempt == owed.attempt + 1 && due_micros == at + retry.1,
    // What a page gives as closed at this floor, a settlement ends.
    owed.revision == named && retry is None
        && (owed.due_micros <= floor || (owed.other_tenure && owed.attempt == 0)) ==> out is Ends,
))]
pub(super) fn settled(owed: Owed, named: u64, retry: Option<(u32, u64)>, floor: i64, at: i64) -> Settled {
    if owed.revision != named { return Settled::OtherRevision; }
    let from = settles_from(retry.is_none(), owed.other_tenure, owed.due_micros, owed.attempt);
    if !closed(from, floor) { return Settled::Refused; }
    match retry {
        None => Settled::Ends,
        Some((next, delay)) => match retried(owed.attempt, next, at, delay) {
            Some(due_micros) => Settled::Waits { due_micros, attempt: next },
            None => Settled::Refused,
        },
    }
}

/// What a settlement asks to do with the counter.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Ask {
    Retire,
    Park,
    Retry { attempt: u32, delay_micros: u64 },
}

/// The next image of a counter after a settlement, or why the settlement is refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum NextImage {
    OtherRevision,
    Refused,
    Retired,
    Parked,
    Pending { due_micros: i64, attempt: u32 },
}

/// Judges a settlement of `owed` when `valid` and `same_owner` hold, and chooses its next image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !(valid && same_owner) ==> out is Refused,
    valid && same_owner ==> (out is OtherRevision <==> owed.revision != named),
    out is Retired ==> valid && same_owner && ask is Retire,
    out is Parked ==> valid && same_owner && ask is Park,
    out matches NextImage::Pending { due_micros, attempt } ==> valid && same_owner
        && match ask {
            Ask::Retry { attempt: next, delay_micros } =>
                attempt == next && attempt == owed.attempt + 1 && due_micros == at + delay_micros,
            _ => false,
        },
    valid && same_owner && owed.revision == named && (ask is Retire || ask is Park)
        && (owed.due_micros <= floor || (owed.other_tenure && owed.attempt == 0))
        ==> (ask is Retire ==> out is Retired) && (ask is Park ==> out is Parked),
))]
pub(super) fn next_image(
    valid: bool, same_owner: bool, owed: Owed, named: u64, ask: Ask, floor: i64, at: i64,
) -> NextImage {
    if !valid || !same_owner { return NextImage::Refused; }
    let retry = match ask {
        Ask::Retry { attempt, delay_micros } => Some((attempt, delay_micros)),
        Ask::Retire | Ask::Park => None,
    };
    match settled(owed, named, retry, floor, at) {
        Settled::OtherRevision => NextImage::OtherRevision,
        Settled::Refused => NextImage::Refused,
        Settled::Ends => match ask {
            Ask::Retire => NextImage::Retired,
            Ask::Park => NextImage::Parked,
            Ask::Retry { .. } => NextImage::Refused,
        },
        Settled::Waits { due_micros, attempt } => NextImage::Pending { due_micros, attempt },
    }
}

/// Whether an actor that holds `held` counters may open `opened` more. Adds to counters that stand are never refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> opened == 0 || held + opened <= most))]
pub(super) fn has_room(held: u64, opened: u64, most: u64) -> bool {
    opened == 0 || (opened <= most && held <= most - opened)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn addresses_increase_and_close_after_the_window() {
        assert!(snapshot_address(None, 1, 2, 1).is_ok());
        assert!(snapshot_address(Some(Ordering::Less), 1, 2, 1).is_ok());
        assert!(matches!(snapshot_address(Some(Ordering::Equal), 1, 2, 1), Err(HistoryFault::Address)));
        assert!(matches!(snapshot_address(Some(Ordering::Greater), 1, 2, 1), Err(HistoryFault::Address)));
        assert!(matches!(snapshot_address(None, 1, 1, 0), Err(HistoryFault::Address)));
        assert!(matches!(snapshot_address(None, 1, 2, 0), Err(HistoryFault::Empty)));
    }

    #[test]
    fn state_and_total_must_describe_the_same_image() {
        let amount = u128::MAX;
        for image in [
            Image::Pending { amount, due_micros: 10, attempt: 0 },
            Image::Pending { amount, due_micros: 15, attempt: 1 },
            Image::Parked { amount, cause: "é".into() },
            Image::Retired,
        ] {
            let (bytes, state) = write_image(&image);
            assert_eq!(read_image(&bytes, Some(state), 10, 2).ok(), Some(image));
        }
        let bytes = write_total(amount);
        assert!(matches!(read_image(&bytes, Some(Stored::Retired(true)), 10, 2), Err(ImageFault::State)));
        assert!(matches!(read_image(&[], Some(Stored::Retired(false)), 10, 2), Err(ImageFault::State)));
        assert!(matches!(read_image(&bytes, Some(Stored::Parked("é".into())), 10, 1), Err(ImageFault::State)));
        assert!(matches!(read_image(&[], Some(Stored::Parked(String::new())), 10, 2), Err(ImageFault::State)));
        assert!(matches!(read_image(&[], Some(Stored::Pending(10, 0)), 10, 2), Err(ImageFault::Total)));
        assert!(matches!(read_image(&bytes, None, 10, 2), Err(ImageFault::State)));
    }

    #[test]
    fn snapshot_totals_preserve_the_high_bit_and_require_a_positive_full_word() {
        for total in [1, u64::MAX as u128, 1u128 << 64, 1u128 << 127, u128::MAX] {
            assert_eq!(write_total(total), total.to_be_bytes());
            assert_eq!(read_total(&total.to_be_bytes()), Some(total));
        }
        assert_eq!([read_total(&[]), read_total(&[1; 15]), read_total(&[0; 16]), read_total(&[1; 17])], [None; 4]);
    }

    #[test]
    fn only_a_pending_snapshot_image_can_have_a_later_revision() {
        assert!(!follows(None, 0) && follows(None, 1));
        assert!(!follows(Some((1, false)), 2) && !follows(Some((1, true)), 1));
        assert!(follows(Some((1, true)), 2));
        assert!(pending_time(5, 0, 5) && !pending_time(6, 0, 5));
        assert!(pending_time(6, 1, 5) && !pending_time(0, 1, 5));
    }

    #[test]
    fn a_counter_of_another_tenure_is_due_at_once_until_it_was_tried() {
        assert_eq!((due(true, 9, 0), due(true, 9, 1), due(false, 9, 0)), (i64::MIN, 9, 9));
        assert_eq!((settles_from(true, true, 9, 1), settles_from(false, true, 9, 1), settles_from(true, false, 9, 1)), (i64::MIN, 9, 9));
        assert_eq!((stand(5, 5, 5), stand(6, 5, 6), stand(6, 6, 5)), (Stand::Closed, Stand::Waits, Stand::Later));
        assert_eq!((earliest(None, 4), earliest(Some(3), 4), earliest(Some(5), 4)), (4, 3, 4));
        let mut next_due = None;
        assert!(visit_pending(false, 5, 0, 5, 10, &mut next_due) && next_due.is_none());
        assert!(!visit_pending(false, 8, 0, 5, 10, &mut next_due) && next_due == Some(8));
        assert!(!visit_pending(false, 12, 0, 5, 10, &mut next_due) && next_due == Some(8));
        assert!(!visit_pending(false, 6, 0, 5, 10, &mut next_due) && next_due == Some(6));
    }

    #[test]
    fn next_image_matches_owner_validity_revision_and_outcome() {
        let owed = Owed { other_tenure: false, revision: 3, due_micros: 10, attempt: 1 };
        assert_eq!(next_image(false, true, owed, 3, Ask::Retire, 10, 10), NextImage::Refused);
        assert_eq!(next_image(true, false, owed, 3, Ask::Retire, 10, 10), NextImage::Refused);
        assert_eq!(next_image(true, true, owed, 4, Ask::Retire, 10, 10), NextImage::OtherRevision);
        assert_eq!(next_image(true, true, owed, 3, Ask::Retire, 10, 10), NextImage::Retired);
        assert_eq!(next_image(true, true, owed, 3, Ask::Park, 10, 10), NextImage::Parked);
        assert_eq!(
            next_image(true, true, owed, 3, Ask::Retry { attempt: 2, delay_micros: 5 }, 10, 20),
            NextImage::Pending { due_micros: 25, attempt: 2 },
        );
    }

    #[test]
    fn a_retry_is_the_next_attempt_at_a_time_that_fits() {
        assert_eq!((retried(1, 2, 10, 5), retried(1, 3, 10, 5), retried(u32::MAX, 0, 10, 5)), (Some(15), None, None));
        assert_eq!((retried(0, 1, i64::MAX, 0), retried(0, 1, i64::MAX, 1), retried(0, 1, -1, u64::MAX)), (Some(i64::MAX), None, None));
        assert!(has_room(3, 0, 2) && has_room(1, 1, 2) && !has_room(2, 1, 2) && !has_room(u64::MAX, 1, 2));
    }
}
