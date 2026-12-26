//! Pure decisions for the shape of an append: names, digests, events and binding intents.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn within(count: int, limit: int) -> bool { 0 < count && count <= limit }
pub(crate) open spec fn named_event(bytes: Seq<u8>) -> bool {
    bytes.len() == 16 && exists|i: int| 0 <= i < bytes.len() && #[trigger] bytes[i] != 0
}
pub(crate) open spec fn compatible(must_exist: bool, descendant: bool, attach_only: bool) -> bool {
    if attach_only { descendant && !must_exist } else { !(must_exist && descendant) }
}
pub(crate) open spec fn charged(bytes: int) -> int {
    if bytes > usize::MAX { usize::MAX as int } else { bytes }
}
pub(crate) open spec fn framing(wire: int, encoded: int, recipes: int) -> int {
    let total = if wire > encoded { wire } else { encoded };
    if recipes > total { 0 } else { total - recipes }
}
}

/// Only recipe contents can be funded separately from the larger of the received and re-encoded frames.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == framing(wire as int, encoded as int, recipes as int),
))]
pub(super) fn submission_bytes(wire: usize, encoded: usize, recipes: usize) -> usize {
    let total = if wire > encoded { wire } else { encoded };
    total.saturating_sub(recipes)
}

/// Each occurrence must fit its own operation as well as the cumulative append.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (
            charged(operation as int + row as int) <= operation_limit
            && charged(prior as int + row as int) <= append_limit
        ),
        out matches Some(total) ==> total as int == charged(prior as int + row as int),
))]
pub(super) fn charge_row(
    prior: usize, operation: usize, row: usize, operation_limit: u32, append_limit: u32,
) -> Option<usize> {
    if !operation_fits(operation.saturating_add(row), operation_limit as usize) { return None; }
    let total = prior.saturating_add(row);
    if total <= append_limit as usize { Some(total) } else { None }
}

/// A first leased part reserves a replacement digest with its protobuf tag and length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == charged(encoded as int + (if leased && !replaces { 34 } else { 0 })),
))]
pub(super) fn stage_bytes(encoded: usize, leased: bool, replaces: bool) -> usize {
    if leased && !replaces { encoded.saturating_add(34) } else { encoded }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (attached <= reserved),
))]
// lean-link: submit_order = RTDB.Transaction.Submission.leaseCovers
pub(super) fn lease_fits(attached: usize, reserved: usize) -> bool {
    attached <= reserved
}

/// A manifest includes the full lease reservation and eight bytes of framing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> charged(encoded as int + lease as int + 8) <= limit,
        out matches Some(bytes) ==> bytes as int == charged(encoded as int + lease as int + 8),
))]
pub(super) fn publication_bytes(encoded: usize, lease: usize, limit: u32) -> Option<usize> {
    let bytes = encoded.saturating_add(lease).saturating_add(8);
    if bytes <= limit as usize { Some(bytes) } else { None }
}

/// Measure the stable request without this attempt's lease, epoch, basis and blinding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == charged(stable as int + lease as int + 99),
))]
pub(super) fn inline_bytes(stable: usize, lease: usize) -> usize {
    const ATTEMPT_FRAMING: usize = 64;
    const BLINDING: usize = 35;
    stable.saturating_add(lease).saturating_add(ATTEMPT_FRAMING + BLINDING)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> length == 32,
))]
pub(super) fn permit_digest(length: usize) -> bool {
    length == 32
}

/// Whether bytes name an event: sixteen, and not all zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == named_event(bytes@),
))]
pub(super) fn event_named(bytes: &[u8]) -> bool {
    if bytes.len() != 16 {
        return false;
    }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= bytes.len(),
            bytes.len() == 16,
            forall|j: int| 0 <= j < i ==> #[trigger] bytes@[j] == 0,
        decreases bytes.len() - i,
    ))]
    while i < bytes.len() {
        if bytes[i] != 0 {
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length <= limit && valid_role),
))]
pub(super) fn deadline_address(length: usize, limit: usize, valid_role: bool) -> bool {
    length <= limit && valid_role
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left && right),
))]
pub(super) fn both(left: bool, right: bool) -> bool {
    left && right
}

/// Whether an erase names a unit, of any generation or of one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(units == 0 && generation_units == 0),
))]
pub(super) fn names_unit(units: usize, generation_units: usize) -> bool {
    units > 0 || generation_units > 0
}

/// Whether the fields of a binding state one intent. An attach names its descendant, and an existing binding names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == compatible(must_exist, descendant, attach_only),
))]
pub(super) fn intent_compatible(must_exist: bool, descendant: bool, attach_only: bool) -> bool {
    !((must_exist && descendant) || (attach_only && !descendant) || (must_exist && attach_only))
}

/// Whether a list or name holds something and no more than its limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == within(count as int, limit as int),
))]
pub(super) fn counted_within(count: usize, limit: usize) -> bool {
    count > 0 && count <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> units <= limit,
))]
pub(super) fn units_fit(units: usize, limit: usize) -> bool {
    units <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bytes <= limit),
))]
// lean-link: submit_order = RTDB.Transaction.Submission.withinLimit
pub(super) fn operation_fits(bytes: usize, limit: usize) -> bool {
    bytes <= limit
}

/// A request for preparation carries no evidence. A prepared scope names its log, cut and tuples together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        (width == 0 && through == 0 && tuples == 0)
        || (width == 32 && through > 0 && tuples > 0)
    ),
))]
// lean-link: submit_order = RTDB.Transaction.Submission.scopeFrame
pub(super) fn scope_admitted(width: usize, through: u64, tuples: usize) -> bool {
    if tuples == 0 {
        width == 0 && through == 0
    } else {
        width == 32 && through != 0
    }
}
