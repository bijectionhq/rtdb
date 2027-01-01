//! Admission budgets, message boundaries and progress across gRPC data frames.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn charged(prior: usize, added: usize) -> int {
    if prior + added > usize::MAX { usize::MAX as int } else { prior + added }
}

pub open spec fn complete(partial: usize, prefix: usize, remaining: usize) -> bool {
    partial >= prefix && remaining == 0
}

pub open spec fn waiting(partial: usize, begun: bool) -> bool {
    partial > 0 || !begun
}

pub open spec fn progress(size: usize, from: usize, quantum: usize) -> bool {
    quantum == 0 || size >= from + quantum
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires small <= usize::MAX / 2,
    ensures out == if limit / 16 > small * 2 { (limit / 16) as int } else { small * 2 },
))]
pub(crate) fn small_budget(limit: usize, small: usize) -> usize {
    let share = limit / 16;
    let floor = small * 2;
    if share > floor { share } else { floor }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if largest * 3 > usize::MAX { usize::MAX as int }
        else if limit / 4 > largest * 3 { (limit / 4) as int } else { largest * 3 },
))]
pub(crate) fn large_budget(limit: usize, largest: usize) -> usize {
    let share = limit / 4;
    let floor = if largest > usize::MAX / 3 { usize::MAX } else { largest * 3 };
    if floor > share { floor } else { share }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    split ==> out == small,
    !split ==> out == usize::MAX,
))]
pub(super) fn small_limit(split: bool, small: usize) -> usize {
    if split { small } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes > small),
))]
pub(crate) fn large_message(bytes: usize, small: usize) -> bool {
    bytes > small
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Charge<T> {
    Release,
    Settle(T),
    Reserve(bool),
}

/// Only an exclusive reservation in the same budget can follow the message as it grows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if bytes == 0 { Charge::Release } else {
        match exclusive {
            Some((was_large, held)) if was_large == (bytes > small) => Charge::Settle(held),
            _ => Charge::Reserve(bytes > small),
        }
    },
))]
pub(super) fn charge_for<T>(bytes: usize, small: usize, exclusive: Option<(bool, T)>) -> Charge<T> {
    if bytes == 0 {
        return Charge::Release;
    }
    let large = large_message(bytes, small);
    match exclusive {
        Some((was_large, held)) if was_large == large => Charge::Settle(held),
        _ => Charge::Reserve(large),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= available,
        out == if partial < prefix {
            if available < prefix - partial { available as int } else { prefix - partial }
        } else if available < remaining { available as int } else { remaining as int },
))]
pub(crate) fn frame_take(partial: usize, prefix: usize, remaining: usize, available: usize) -> usize {
    let wanted = if partial < prefix { prefix - partial } else { remaining };
    if available < wanted { available } else { wanted }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires partial <= prefix, taken <= prefix - partial,
    ensures out <==> (partial + taken == prefix),
))]
pub(crate) fn prefix_ready(partial: usize, taken: usize, prefix: usize) -> bool {
    partial + taken == prefix
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires taken <= remaining,
    ensures out + taken == remaining,
))]
pub(crate) fn body_left(remaining: usize, taken: usize) -> usize {
    remaining - taken
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fragment {
    Prefix { ready: bool },
    Body { left: usize },
}

/// Stop at the next boundary even when the frame already contains the next message.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <= available,
    available > 0 && (partial < prefix || remaining > 0) ==> out.0 > 0,
    partial < prefix ==> (
        partial + out.0 <= prefix && (out.0 == available || partial + out.0 == prefix)
        && out.1 == (Fragment::Prefix { ready: partial + out.0 == prefix })
    ),
    partial >= prefix ==> (
        out.0 <= remaining && (out.0 == available || out.0 == remaining)
        && out.1 == (Fragment::Body { left: (remaining - out.0) as usize })
    ),
))]
pub(super) fn fragment(partial: usize, prefix: usize, remaining: usize, available: usize) -> (usize, Fragment) {
    let count = frame_take(partial, prefix, remaining, available);
    let part = if partial < prefix {
        Fragment::Prefix { ready: prefix_ready(partial, count, prefix) }
    } else {
        Fragment::Body { left: body_left(remaining, count) }
    };
    (count, part)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charged(partial, received),
))]
pub(crate) fn with_frame(partial: usize, received: usize) -> usize {
    if received > usize::MAX - partial { usize::MAX } else { partial + received }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> complete(partial, prefix, remaining),
))]
pub(crate) fn message_complete(partial: usize, prefix: usize, remaining: usize) -> bool {
    partial >= prefix && remaining == 0
}

/// A later partial message in the same frame keeps the earlier completion.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == if partial + taken >= prefix && remaining == 0 { 0int } else { charged(partial, taken) },
    out.1 <==> (completed || (partial + taken >= prefix && remaining == 0)),
))]
pub(super) fn after_fragment(partial: usize, taken: usize, prefix: usize, remaining: usize, completed: bool) -> (usize, bool) {
    let size = with_frame(partial, taken);
    if message_complete(size, prefix, remaining) { (0, true) } else { (size, completed) }
}

/// One compression byte followed by the big-endian payload length.
pub(super) const PREFIX: usize = 5;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Framing {
    pub(super) prefix: [u8; PREFIX],
    /// Bytes of the current message received so far, including its prefix.
    pub(super) partial: usize,
    /// Payload bytes still missing once the prefix has been read.
    pub(super) remaining: usize,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn payload(prefix: Seq<u8>) -> int {
    prefix[1] * 16777216 + prefix[2] * 65536 + prefix[3] * 256 + prefix[4]
}

pub(super) open spec fn filled(prefix: Seq<u8>, partial: int, data: Seq<u8>, at: int, count: int) -> Seq<u8> {
    Seq::new(5, |i: int| if partial <= i < partial + count { data[at + i - partial] } else { prefix[i] })
}

/// Consume up to the next prefix or payload boundary.
/// Crossing a message boundary is remembered even if a later message is incomplete.
#[verifier::opaque]
pub(super) open spec fn scan(
    data: Seq<u8>, at: int, prefix: Seq<u8>, partial: int, remaining: int, completed: bool,
) -> (Seq<u8>, int, int, bool)
    decreases data.len() - at,
{
    let needed = if partial < 5 { 5 - partial } else { remaining };
    if at >= data.len() || needed <= 0 {
        (prefix, partial, remaining, completed)
    } else {
        let count = if needed < data.len() - at { needed } else { data.len() - at };
        let next = if partial < 5 { filled(prefix, partial, data, at, count) } else { prefix };
        let size = partial + count;
        let left = if partial >= 5 { remaining - count } else if size == 5 { payload(next) } else { 0 };
        let done = size >= 5 && left == 0;
        let held = if done { 0int } else if size > usize::MAX { usize::MAX as int } else { size };
        scan(data, at + count, next, held, left, completed || done)
    }
}
}

#[allow(clippy::indexing_slicing, reason = "The four length bytes have fixed offsets in the prefix.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == payload(prefix@)))]
fn payload_length(prefix: [u8; PREFIX]) -> usize {
    let high = prefix[1] as usize * 256 + prefix[2] as usize;
    let low = prefix[3] as usize * 256 + prefix[4] as usize;
    high * 65536 + low
}

#[allow(clippy::indexing_slicing, reason = "The fragment fits the unfilled prefix and the unread frame.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires partial + count <= PREFIX, at + count <= data@.len(),
    ensures out@ == filled(prefix@, partial as int, data@, at as int, count as int),
))]
fn fill_prefix(prefix: [u8; PREFIX], partial: usize, data: &[u8], at: usize, count: usize) -> [u8; PREFIX] {
    let mut next = prefix;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= count, partial + count <= PREFIX, at + count <= data.len(),
            forall|j: int| 0 <= j < PREFIX ==> #[trigger] next@[j] ==
                if partial <= j < partial + i { data@[at + j - partial] } else { prefix@[j] },
        decreases count - i,
    ))]
    while i < count {
        next[partial + i] = data[at + i];
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(next@ =~= filled(prefix@, partial as int, data@, at as int, count as int)); }
    next
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Framing {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.partial == 0, out.remaining == 0,
        forall|i: int| 0 <= i < PREFIX ==> #[trigger] out.prefix@[i] == 0,
    ))]
    pub(super) fn empty() -> Self {
        Self { prefix: [0; PREFIX], partial: 0, remaining: 0 }
    }

    /// Whether at least one message finished in this frame.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires (old(self).partial < PREFIX <==> old(self).remaining == 0),
        ensures
            (final(self).partial < PREFIX <==> final(self).remaining == 0),
            out ==> final(self).partial < data@.len(),
            !out ==> final(self).partial == charged(old(self).partial, data@.len() as usize),
            (final(self).prefix@, final(self).partial as int, final(self).remaining as int, out)
                == scan(data@, 0, old(self).prefix@, old(self).partial as int, old(self).remaining as int, false),
    ))]
    pub(super) fn advance(&mut self, data: &[u8]) -> bool {
        let mut completed = false;
        let mut at = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= data@.len(),
                (self.partial < PREFIX <==> self.remaining == 0),
                completed ==> self.partial < at,
                !completed ==> self.partial == charged(old(self).partial, at),
                scan(data@, at as int, self.prefix@, self.partial as int, self.remaining as int, completed)
                    == scan(data@, 0, old(self).prefix@, old(self).partial as int, old(self).remaining as int, false),
            decreases data@.len() - at,
        ))]
        while at < data.len() {
            #[cfg(verus_keep_ghost)]
            proof! { reveal_with_fuel(scan, 1); }
            let (count, part) = fragment(self.partial, PREFIX, self.remaining, data.len() - at);
            match part {
                Fragment::Prefix { ready } => {
                    self.prefix = fill_prefix(self.prefix, self.partial, data, at, count);
                    if ready {
                        self.remaining = payload_length(self.prefix);
                    }
                }
                Fragment::Body { left } => self.remaining = left,
            }
            let (partial, finished) = after_fragment(self.partial, count, PREFIX, self.remaining, completed);
            self.partial = partial;
            completed = finished;
            at += count;
        }
        #[cfg(verus_keep_ghost)]
        proof! { reveal_with_fuel(scan, 1); }
        completed
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> waiting(size, begun),
))]
pub(crate) fn needs_timer(size: usize, begun: bool) -> bool {
    size != 0 || !begun
}

/// An empty frame cannot start a call or renew its first-message timer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    *final(begun) <==> (*old(begun) || received > 0),
    out <==> (!*old(begun) && *final(begun)),
))]
pub(super) fn first_bytes(begun: &mut bool, received: usize) -> bool {
    let first = !*begun && received != 0;
    if first {
        *begun = true;
    }
    first
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first || completed || match from {
        Some(start) => progress(size, start, quantum),
        None => false,
    }),
))]
pub(crate) fn reset_timer(first: bool, completed: bool, size: usize, from: Option<usize>, quantum: usize) -> bool {
    let grew = match from {
        Some(start) => quantum == 0 || (size >= start && size - start >= quantum),
        None => false,
    };
    first || completed || grew
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_charge_can_only_be_settled_in_its_own_size_class() {
    assert!(matches!(charge_for(0, 8, Some((false, 7))), Charge::Release));
    assert!(matches!(charge_for(8, 8, Some((false, 7))), Charge::Settle(7)));
    assert!(matches!(charge_for(9, 8, Some((false, 7))), Charge::Reserve(true)));
    assert!(matches!(charge_for(8, 8, Some((true, 7))), Charge::Reserve(false)));
    assert!(matches!(charge_for(9, 8, Some((true, 7))), Charge::Settle(7)));
    assert!(matches!(charge_for::<u8>(8, 8, None), Charge::Reserve(false)));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_the_first_nonempty_frame_starts_the_call() {
    let mut begun = false;
    assert!(!first_bytes(&mut begun, 0));
    assert!(!begun);
    assert!(first_bytes(&mut begun, 1));
    assert!(begun);
    assert!(!first_bytes(&mut begun, 0));
    assert!(!first_bytes(&mut begun, 1));
    assert!(begun);
}

/// Trailers carry no data charge. A refused data frame must never reach the decoder.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match charge {
        Some(Err(cause)) => out == Err(cause),
        None | Some(Ok(())) => out == Ok(frame),
    },
))]
pub(super) fn after_charge<T, E>(frame: T, charge: Option<Result<(), E>>) -> Result<T, E> {
    match charge {
        Some(Err(cause)) => Err(cause),
        None | Some(Ok(())) => Ok(frame),
    }
}

#[cfg(test)]
#[test]
fn trailers_pass_but_refused_data_does_not() {
    assert_eq!(after_charge(1, None), Ok::<_, u8>(1));
    assert_eq!(after_charge(2, Some(Ok(()))), Ok::<_, u8>(2));
    assert_eq!(after_charge(3, Some(Err(7))), Err(7));
}
