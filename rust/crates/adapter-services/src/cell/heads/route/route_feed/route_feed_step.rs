//! Who reads the route journal, where a listing goes on, and what an entry names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum JournalGate<C, W> {
    Unauthorized,
    Unavailable,
    /// The rights of the capability decide.
    Judge(C, W),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SnapshotStart<S> {
    First,
    After(S),
    /// The request states a continuation that opens for no listing of this pool.
    Refused,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Remainder<K> {
    Continues(K),
    Complete,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn gate<C, W>(capability: Option<C>, watch: Option<W>) -> JournalGate<C, W> {
    match capability {
        None => JournalGate::Unauthorized,
        Some(capability) => match watch {
            None => JournalGate::Unavailable,
            Some(watch) => JournalGate::Judge(capability, watch),
        },
    }
}

pub open spec fn start_of<S>(stated: bool, opened: Option<S>) -> SnapshotStart<S> {
    if !stated {
        SnapshotStart::First
    } else {
        match opened { Some(start) => SnapshotStart::After(start), None => SnapshotStart::Refused }
    }
}

pub open spec fn told_generation(routed: Option<u64>) -> u64 {
    match routed { Some(generation) => generation, None => 0u64 }
}

}

/// A caller without a capability learns nothing of the node, not even that it watches no pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == gate(capability, watch),
))]
pub(super) fn journal_gate<C, W>(capability: Option<C>, watch: Option<W>) -> JournalGate<C, W> {
    match capability {
        None => JournalGate::Unauthorized,
        Some(capability) => match watch {
            None => JournalGate::Unavailable,
            Some(watch) => JournalGate::Judge(capability, watch),
        },
    }
}

/// A cursor stands behind a database that the page before it named.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes > 0,
))]
pub(super) fn names_row(bytes: usize) -> bool {
    bytes > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == start_of(stated, opened),
))]
pub(super) fn snapshot_start<S>(stated: bool, opened: Option<S>) -> SnapshotStart<S> {
    if !stated {
        SnapshotStart::First
    } else {
        match opened {
            Some(start) => SnapshotStart::After(start),
            None => SnapshotStart::Refused,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match after { Some(key) => Remainder::Continues(key), None => Remainder::Complete },
))]
pub(super) fn remainder<K>(after: Option<K>) -> Remainder<K> {
    match after {
        Some(key) => Remainder::Continues(key),
        None => Remainder::Complete,
    }
}

/// The snapshot cursor in protobuf field order. The journal tip travels with the last row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (question.0, start.0, start.1, question.1),
))]
pub(super) fn cursor_fields<Q, K>(question: (Q, Q), start: (u64, K)) -> (Q, u64, K, Q) {
    let (cell, pool) = question;
    let (position, after) = start;
    (cell, position, after, pool)
}

/// Recover the question for Cursor::open and the entire position guarded by that question.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((fields.0, fields.3), (fields.1, fields.2)),
))]
pub(super) fn cursor_binding<Q, K>(fields: (Q, u64, K, Q)) -> ((Q, Q), (u64, K)) {
    let (cell, position, after, pool) = fields;
    ((cell, pool), (position, after))
}

/// The generation of the route that an entry changed. An entry of a whole pool has none, which the wire tells as zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == told_generation(routed),
))]
pub(super) fn event_generation(routed: Option<u64>) -> u64 {
    match routed {
        Some(generation) => generation,
        None => 0,
    }
}

/// The database that an entry names. An entry of a whole pool names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        routed matches Some(database) ==> out@ == database@,
        routed is None ==> out@.len() == 0,
))]
pub(super) fn event_database(routed: Option<&[u8; 16]>) -> Vec<u8> {
    let mut named = Vec::new();
    if let Some(database) = routed {
        named.extend_from_slice(database);
        #[cfg(verus_keep_ghost)]
        proof! { assert(named@ =~= database@); }
    }
    named
}

/// Both fields come from the same route, or both carry the markers for a pool-wide event.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        routed matches Some((database, generation)) ==> out.0@ == database@ && out.1 == generation,
        routed is None ==> out.0@.len() == 0 && out.1 == 0,
))]
pub(super) fn event_identity(routed: Option<(&[u8; 16], u64)>) -> (Vec<u8>, u64) {
    match routed {
        Some((database, generation)) => (event_database(Some(database)), event_generation(Some(generation))),
        None => (event_database(None), event_generation(None)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match decoded { Ok(cursor) => out == Some(cursor), Err(_) => out is None },
))]
pub(super) fn decoded_cursor<T, E>(decoded: Result<T, E>) -> Option<T> {
    match decoded { Ok(cursor) => Some(cursor), Err(_) => None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn malformed_cursor_has_no_position() {
    assert_eq!(decoded_cursor::<u8, _>(Err(())), None);
    assert_eq!(decoded_cursor::<_, ()>(Ok(7)), Some(7));
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Phase { Reserved, Admitted, Cancelled, Aborted }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if reserved { Phase::Reserved } else if admitted { Phase::Admitted }
        else if cancelled { Phase::Cancelled } else { Phase::Aborted },
))]
pub(super) fn move_phase(reserved: bool, admitted: bool, cancelled: bool) -> Phase {
    if reserved { Phase::Reserved } else if admitted { Phase::Admitted }
    else if cancelled { Phase::Cancelled } else { Phase::Aborted }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn move_phase_preserves_cancellation_and_abort() {
    assert_eq!(move_phase(true, false, false), Phase::Reserved);
    assert_eq!(move_phase(false, true, false), Phase::Admitted);
    assert_eq!(move_phase(false, false, true), Phase::Cancelled);
    assert_eq!(move_phase(false, false, false), Phase::Aborted);
}
