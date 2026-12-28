//! What the events of a change page may say together, and how its shared images are placed and taken.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: feed_delivery
pub(super) enum EventKey {
    Bare,
    Split,
    Refuse,
}

/// What an event says of its row, as far as the statements beside it depend on that.
#[derive(Clone, Copy)]
pub(super) enum Kind {
    Put,
    Delete,
    ErasedAddress,
    /// A touch, an erase or a change of the schema, which shows no image.
    Imageless,
    Other,
}

/// What an event states of the images that it replaces.
#[derive(Clone, Copy)]
pub(super) enum Statement {
    Silent,
    /// There was no image to show.
    Nothing,
    Shown,
    /// There was an image, and the page does not show it.
    Withheld,
}

/// What one reference takes of a shared image.
#[derive(Clone, Copy)]
pub(super) enum Taken {
    /// Every counted reference has had its image.
    Spent,
    /// The last reference takes the image itself.
    Last,
    /// A copy, with this many references after it.
    Copy(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: feed_delivery = RTDB.Read.FeedPage.eventKey
pub(super) open spec fn event_key_mode_spec(redacted: bool, schema: bool, empty: bool) -> EventKey {
    if redacted && !empty { EventKey::Refuse }
    else if empty && (redacted || schema) { EventKey::Bare }
    else { EventKey::Split }
}

/// How many rows a transition can match: one or none for a put, exactly one for a delete.
pub(super) open spec fn matches_rows(kind: Kind, matched: u32) -> bool {
    match kind {
        Kind::Put => matched == 0 || matched == 1,
        Kind::Delete => matched == 1,
        _ => false,
    }
}

/// Whether a statement agrees with the number of images that the event shows.
pub(super) open spec fn agrees(statement: Statement, shown: int) -> bool {
    match statement {
        Statement::Nothing => shown == 0,
        Statement::Shown => shown > 0,
        Statement::Silent | Statement::Withheld => true,
    }
}

/// How many references are left after one more was served.
pub(super) open spec fn left_after(taken: Taken) -> int {
    match taken {
        Taken::Copy(left) => left as int,
        Taken::Spent | Taken::Last => 0,
    }
}

/// The place of an image in the stream of its table.
pub(super) open spec fn placed(index: int, offset: int) -> int { index + offset }

}

/// Whether a transition can stand on its event. A split group supplies no evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!partial && binding == 32 && receipt && matched == before && matches_rows(kind, matched)),
))]
pub(super) fn transition_stands(partial: bool, binding: usize, receipt: bool, matched: u32, before: usize, kind: Kind) -> bool {
    if partial || binding != 32 || !receipt || matched as usize != before {
        return false;
    }
    match kind {
        Kind::Put => matched <= 1,
        Kind::Delete => matched == 1,
        Kind::ErasedAddress | Kind::Imageless | Kind::Other => false,
    }
}

/// Whether an event may say, or not say, that its rows are named later.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (later && !(kind is ErasedAddress)),
))]
pub(super) fn naming_stands(later: bool, kind: Kind) -> bool {
    match kind {
        Kind::ErasedAddress => true,
        Kind::Put | Kind::Delete | Kind::Imageless | Kind::Other => !later,
    }
}

/// Whether what an event says it replaced agrees with its kind and with the `shown` images.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        statement is Silent ==> out,
        !(statement is Silent) ==> (out <==> kind is Put && agrees(statement, shown as int)),
))]
pub(super) fn statement_stands(statement: Statement, kind: Kind, shown: usize) -> bool {
    let put = matches!(kind, Kind::Put);
    match statement {
        Statement::Silent => true,
        Statement::Nothing => put && shown == 0,
        Statement::Shown => put && shown != 0,
        Statement::Withheld => put,
    }
}

/// Whether an event of this kind may show `before` images of the past.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (kind is Imageless && before > 0),
))]
pub(super) fn images_fit(kind: Kind, before: usize) -> bool {
    match kind {
        Kind::Imageless => before == 0,
        Kind::Put | Kind::Delete | Kind::ErasedAddress | Kind::Other => true,
    }
}

/// Whether an erased address says no more than its table, under the receipt of its writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (receipt && place + id + before == 0),
))]
pub(super) fn address_stands(receipt: bool, place: usize, id: usize, before: usize) -> bool {
    receipt && place == 0 && id == 0 && before == 0
}

/// Whether the edit of a series fits its event. It needs the full images, shows none, names the address of its event and
/// carries no unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!full || !addressed || before > 0 || units > 0),
))]
pub(super) fn series_stands(full: bool, before: usize, addressed: bool, units: usize) -> bool {
    full && before == 0 && addressed && units == 0
}

/// Whether an erased range fits its event. `rises` says whether its end lies above its start, and is `None` where it has no
/// end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (addressed && before == 0 && rises != Some(false)),
))]
pub(super) fn range_stands(addressed: bool, before: usize, rises: Option<bool>) -> bool {
    let bounded = match rises {
        Some(above) => above,
        None => true,
    };
    addressed && before == 0 && bounded
}

/// Whether the receipt of a writer fits its group. `position` is `None` where the receipt names no commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (key == 32 && position == Some(at)),
))]
pub(super) fn receipt_stands(key: usize, position: Option<u64>, at: u64) -> bool {
    match position {
        Some(position) => key == 32 && position == at,
        None => false,
    }
}

/// A present invalidation needs a matching live registration and all its owed rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_database && since <= observed && (observed == 0 || timed) && (!drains || covered)),
))]
// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.admitInvalidation
pub(super) fn notice_admitted(
    same_database: bool, timed: bool, since: u64, observed: u64, drains: bool, covered: bool,
) -> bool {
    if !same_database || observed < since || (observed != 0 && !timed) { return false; }
    !drains || covered
}

/// A redacted address must be bare. Schema events may also have an encoded key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == event_key_mode_spec(redacted, schema, empty),
))]
pub(super) fn event_key_mode(redacted: bool, schema: bool, empty: bool) -> EventKey {
    match (redacted, schema, empty) {
        (true, _, false) => EventKey::Refuse,
        (true, _, true) | (false, true, true) => EventKey::Bare,
        (false, _, _) => EventKey::Split,
    }
}

/// A point erase must identify its row. All events must name a table and carry consistent claims.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (table && (!point_erase || id > 0) && transition && replacement && naming),
))]
// lean-link: feed_delivery = RTDB.Read.FeedPage.eventEvidence
pub(super) fn event_evidence(
    table: bool, point_erase: bool, id: usize, transition: bool, replacement: bool, naming: bool,
) -> bool {
    if !table || (point_erase && id == 0) { return false; }
    transition && replacement && naming
}

/// A range cannot advance past a partial commit or lag the admitted prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (marked == complete)))]
// lean-link: feed_delivery = RTDB.Read.FeedPage.rangeAgrees
pub(super) fn range_agrees(marked: u64, complete: u64) -> bool {
    marked == complete
}

/// A repeated delivery coordinate cannot change any part of the row address.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_interest && same_key ==> same_table && same_primary_key),
))]
pub(super) fn fragment_address(
    same_interest: bool, same_key: bool, same_table: bool, same_primary_key: bool,
) -> bool {
    !same_interest || !same_key || (same_table && same_primary_key)
}

/// Every writer in a group states one time. At the endpoint it is the page time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> observed is Some && (prior is None || prior == observed)
        && (at != through || page == observed),
    out is Some ==> out == observed,
))]
pub(super) fn receipt_time(
    prior: Option<i64>, observed: Option<i64>, at: u64, through: u64, page: Option<i64>,
) -> Option<i64> {
    let Some(time) = observed else { return None; };
    if matches!(prior, Some(first) if first != time) { return None; }
    if at == through {
        let Some(end) = page else { return None; };
        if end != time { return None; }
    }
    Some(time)
}

/// Only a full writer key at the page database and group commit can name a delivery.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> key is Some && same_database && position == Some(at),
    out matches Some(pair) ==> key == Some(pair.0) && pair.1 == interest,
))]
pub(super) fn page_delivery(
    key: Option<[u8; 32]>, same_database: bool, position: Option<u64>, at: u64, interest: u64,
) -> Option<([u8; 32], u64)> {
    match (key, position) {
        (Some(key), Some(commit)) if same_database && commit == at => Some((key, interest)),
        _ => None,
    }
}

/// Whether the group at `at` can be a part of a split one: the first that follows an event of the page before, or the last
/// of a page that ends at an event. A page that does not say where it ends may split any group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((resumes && at == after) || (stops && (through is None || through == Some(at)))),
))]
pub(super) fn may_be_split(at: u64, after: u64, resumes: bool, through: Option<u64>, stops: bool) -> bool {
    if resumes && at == after {
        return true;
    }
    let last = match through {
        Some(through) => through == at,
        None => true,
    };
    stops && last
}

/// Whether a loss ends in the range of its page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> after <= lost && lost <= through,
))]
pub(super) fn loss_in_range(after: u64, lost: u64, through: u64) -> bool {
    after <= lost && lost <= through
}

/// Where the images of a stream end in those of its table. `None` where a reference could not name the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        length + rows <= u32::MAX ==> out == Some((length + rows) as u32),
        length + rows > u32::MAX ==> out is None,
))]
pub(super) fn stream_end(length: u32, rows: usize) -> Option<u32> {
    if rows > (u32::MAX - length) as usize { None } else { Some(length + rows as u32) }
}

/// The place of an image in its table, from its place in its stream.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(at) ==> at == placed(index as int, offset as int),
        out is None <==> placed(index as int, offset as int) > u32::MAX,
))]
pub(super) fn image_place(index: u32, offset: u32) -> Option<u32> {
    if index > u32::MAX - offset { None } else { Some(index + offset) }
}

/// What the next reference takes of an image that `remaining` references still wait for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Spent <==> remaining == 0,
        out is Last <==> remaining == 1,
        remaining > 0 ==> left_after(out) == remaining - 1,
))]
pub(super) fn take_image(remaining: usize) -> Taken {
    if remaining == 0 {
        Taken::Spent
    } else if remaining == 1 {
        Taken::Last
    } else {
        Taken::Copy(remaining - 1)
    }
}

/// Whether the columns of a stream can be those of its table. A full stream has every one of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!projected && declared != sent),
))]
pub(super) fn columns_complete(projected: bool, declared: usize, sent: usize) -> bool {
    projected || declared == sent
}

/// Whether a projected row may lack a column. `nullable` is `None` where no declaration of the column is known.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> nullable == Some(false),
))]
pub(super) fn may_lack(nullable: Option<bool>) -> bool {
    match nullable {
        Some(nullable) => nullable,
        None => true,
    }
}
