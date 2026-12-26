//! What an answer on the wire may carry together, and the bounds of its statistics and ranks.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::manual_range_contains, reason = "Verus reads the two comparisons.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn placed(rank: Option<u32>, window: u32) -> bool {
    rank matches Some(rank) ==> 1 <= rank <= window
}

/// One slot for each component, each filled slot within the window, and at least one filled.
pub open spec fn ranked(ranks: Seq<Option<u32>>, components: nat, window: u32) -> bool {
    &&& ranks.len() == components
    &&& exists|i: int| 0 <= i < ranks.len() && #[trigger] ranks[i] is Some
    &&& forall|i: int| 0 <= i < ranks.len() ==> placed(#[trigger] ranks[i], window)
}
}

/// A Count cursor states both coordinates even for a zero start or delivery count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == key@, out.1 == Some(start), out.2 == Some(delivered),
))]
pub(super) fn contributor_fields(key: &[u8], start: i64, delivered: u64) -> (&[u8], Option<i64>, Option<u64>) {
    (key, Some(start), Some(delivered))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (start is Some && delivered is Some),
        out matches Some(cursor) ==> cursor.0@ == key@ && Some(cursor.1) == start && Some(cursor.2) == delivered,
))]
pub(super) fn contributor_cursor(
    key: &[u8], start: Option<i64>, delivered: Option<u64>,
) -> Option<(&[u8], i64, u64)> {
    Some((key, start?, delivered?))
}

/// Whether the read asked for no witness. `None` where the answer says so and still carries something to present.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        unasked == 0 ==> out == Some(false),
        unasked > 0 && unasked == stated && !recorded ==> out == Some(true),
        unasked > 0 && (unasked != stated || recorded) ==> out is None,
))]
pub(super) fn unwitnessed(unasked: usize, stated: usize, recorded: bool) -> Option<bool> {
    if unasked == 0 {
        Some(false)
    } else if unasked != stated || recorded {
        None
    } else {
        Some(true)
    }
}

/// Whether an empty range states its witness exactly when it reports absence. No row has version zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (match first_occupied {
        Some(version) => version > 0 && !witnessed,
        None => witnessed || unasked,
    }),
))]
pub(super) fn empty_range_sound(first_occupied: Option<u64>, witnessed: bool, unasked: bool) -> bool {
    match first_occupied {
        Some(version) => version > 0 && !witnessed,
        None => witnessed || unasked,
    }
}

/// Whether a part that only some answers have is absent from every other one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (carried && !belongs),
))]
pub(super) fn part_belongs(carried: bool, belongs: bool) -> bool {
    !carried || belongs
}

/// Whether an ordered answer carries no evidence of a ranked or a summary read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (summary || ranked_resume || ranked_meta),
))]
pub(super) fn ordered_only(summary: bool, ranked_resume: bool, ranked_meta: bool) -> bool {
    !summary && !ranked_resume && !ranked_meta
}

/// Whether rows come as a columnar stream or one by one. `None` where an answer has both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (stream > 0 && repeated > 0),
        out == Some(true) <==> (stream > 0 && repeated == 0),
))]
pub(super) fn streamed(stream: usize, repeated: usize) -> Option<bool> {
    if stream == 0 {
        Some(false)
    } else if repeated == 0 {
        Some(true)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (documents < 0 || length < 0),
))]
pub(super) fn corpus_sound(documents: i128, length: i128) -> bool {
    documents >= 0 && length >= 0
}

/// Whether a term is in no more documents than there are.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 <= frequency <= documents),
))]
pub(super) fn frequency_sound(frequency: i128, documents: i128) -> bool {
    0 <= frequency && frequency <= documents
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (terms > most),
))]
pub(super) fn terms_fit(terms: usize, most: usize) -> bool {
    terms <= most
}

/// Whether a fusion has components to fuse, and no more than it may have.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (2 <= components <= most),
))]
pub(super) fn components_sound(components: usize, most: usize) -> bool {
    2 <= components && components <= most
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ranked(ranks@, components as nat, window),
))]
pub(super) fn ranks_sound(ranks: &[Option<u32>], components: usize, window: u32) -> bool {
    if ranks.len() != components {
        return false;
    }
    let mut filled = false;
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= ranks@.len(),
            ranks@.len() == components,
            filled <==> exists|i: int| 0 <= i < next && #[trigger] ranks@[i] is Some,
            forall|i: int| 0 <= i < next ==> placed(#[trigger] ranks@[i], window),
        decreases ranks@.len() - next,
    ))]
    while next < ranks.len() {
        if let Some(rank) = ranks[next] {
            if rank < 1 || rank > window {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!placed(ranks@[next as int], window)); }
                return false;
            }
            filled = true;
        }
        next += 1;
    }
    filled
}

/// Whether a hit that is not committed yet names no database that it came from.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (position == 0 && names_database),
))]
pub(super) fn origin_sound(position: u64, names_database: bool) -> bool {
    position != 0 || !names_database
}

/// Whether each left row of a join page has its right page, and the page ends where the join resumes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!left_resumes && left == right && right <= most),
))]
pub(super) fn join_paired(left_resumes: bool, left: usize, right: usize, most: usize) -> bool {
    !left_resumes && left == right && right <= most
}

/// A description excludes a recorded answer, and a ranked page excludes an ordered resume.
/// Neither can claim a summary footprint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (summary || foreign),
))]
pub(super) fn local_evidence(summary: bool, foreign: bool) -> bool {
    !summary && !foreign
}

/// An aggregate keeps the summary. Rows own the footprint slot even when they have no token.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    rows is None ==> out == summary,
    rows matches Some(local) ==> out == local,
))]
pub(super) fn section_footprint<T>(summary: Option<T>, rows: Option<Option<T>>) -> Option<T> {
    match rows {
        Some(local) => local,
        None => summary,
    }
}

/// A present column has one value per row. An empty column still selects the system-time schema.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    times is None ==> out is Ok,
    times matches Some(column) ==> (out is Ok <==> column@.len() == rows),
    out matches Ok(column) ==> column == times,
))]
pub(super) fn system_column<T>(rows: usize, times: Option<&[T]>) -> Result<Option<&[T]>, ()> {
    match times {
        Some(column) if column.len() != rows => Err(()),
        _ => Ok(times),
    }
}

/// Three aligned columns of component evidence, independent of how many hits the page returned.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Components<'a, F, S> {
    pub footprints: &'a [F],
    pub served: &'a [S],
    pub truncated: &'a [bool],
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (2 <= footprints@.len() <= most
        && footprints@.len() == served@.len() && footprints@.len() == truncated@.len()),
    out matches Some(columns) ==> columns.footprints@ == footprints@
        && columns.served@ == served@ && columns.truncated@ == truncated@,
))]
pub(super) fn fused_columns<'a, F, S>(
    footprints: &'a [F], served: &'a [S], truncated: &'a [bool], most: usize,
) -> Option<Components<'a, F, S>> {
    if components_sound(footprints.len(), most)
        && footprints.len() == served.len() && footprints.len() == truncated.len()
    {
        Some(Components { footprints, served, truncated })
    } else {
        None
    }
}
