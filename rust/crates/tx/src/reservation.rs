//! Rebuild and judge the ordering owner's live reservation book.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::history::ReservationRegister;
use rtdb_index::section::{IndexDelta, SectionKey, SignedEntry};
use rtdb_index_witness::{footprint::{Effect, Use}, touch::{Asked, touches}, witness::DerivedFootprint};
use rtdb_schema::model::TableName;
use rtdb_fold_persisted::errors::RESERVATION_INVALID;
use rtdb_tx_contract::reservation::{Footprint, Limits, ticket::{self, AfterConflict}};
use rtdb_read::filter::Predicate;
use rtdb_submit::submit::TableChanges;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use book::{Book, Check, Reservation};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod named;
#[allow(clippy::indexing_slicing, clippy::arithmetic_side_effects, reason = "Verus proves every index in bounds and every sum in range.")]
pub mod book;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod touch;

/// Reconstructs the ordering authority from the journal at the witnessed instant.
pub fn reopen_local_book(register: &ReservationRegister, now: Timestamp, incarnation: u64) -> Result<Book> {
    let mut book = Book::default();
    book.resume_above(register.issued_floor());
    if let Some(fence) = register.reservation_fence() {
        book.fence(fence);
    }
    for (sequence, live) in register.live_turns(now, incarnation) {
        let footprint = Footprint::decode_all(&live.footprint).map_err(|_| {
            Anomaly::from_code(RESERVATION_INVALID, "A live reservation has an invalid footprint")
        })?;
        let turn = Reservation { principal: live.principal, footprint, lapse: Timestamp(live.lapse) };
        if !book.restore(sequence, turn) {
            return Err(Anomaly::from_code(RESERVATION_INVALID, "A live reservation was ended by a restore"));
        }
    }
    Ok(book)
}

/// Keep the authenticated conflict identity when erasure requires a broader guard.
pub fn widen(mut conflict: AfterConflict) -> AfterConflict {
    conflict.footprint = conflict.footprint.map(|footprint| widened(&footprint));
    conflict
}

/// A footprint that every change of `footprint` changes too (`RTDB.Writer.WidenedTurn`), and that names tables and index
/// sections only: no place, key, filter or value. A turn over it yields nothing `footprint` would hold, so its holder loses nothing; other writers of
/// those tables wait for it until it ends or lapses.
fn widened(footprint: &[Footprint]) -> Vec<Footprint> {
    let every = |table: TableName| Predicate {
        table, partition_in: Default::default(), partition_prefixes: Default::default(), valid: rtdb_read::filter::ValidSelect::All, filter: None,
    };
    let held: Vec<_> = footprint.iter().map(|one| named::Held {
        table: &one.predicate().table,
        sections: match one {
            Footprint::Signed { dependency, .. } => dependency.sections()
                .map(|section| (section, TableName::new(&section.table.schema, &section.table.table))).collect(),
            Footprint::Predicate(_) => Vec::new(),
        },
    }).collect();
    let (tables, sections) = named::named(&held);
    let (tables, sections) = (BTreeSet::from_iter(tables), BTreeSet::from_iter(sections));
    let rows = tables.into_iter().map(|table| Footprint::Predicate(every(table.clone())));
    let entries = sections.into_iter().map(|(section, table)| Footprint::Signed {
        predicate: every(table.clone()), dependency: DerivedFootprint::ranges(section.clone(), vec![rtdb_typed_index::seek::whole_range()]),
    });
    rows.chain(entries).collect()
}

fn image_touch(held: &Footprint, change: &TableChanges) -> Option<bool> {
    let Ok(tests) = rtdb_read::filter::SpatialTests::new(held.predicate()) else { return None };
    for (_, row) in &change.images {
        let Ok(selected) = tests.check(row) else { return None };
        if row_touch(held, row, selected) { return Some(true); }
    }
    Some(false)
}

/// Whether an image of `row` changes what `held` reads, where `selected` says that its predicate selects the row.
fn row_touch(held: &Footprint, row: &rtdb_schema::model::Row, selected: bool) -> bool {
    let predicate = held.predicate();
    match held {
        Footprint::Predicate(_) => selected,
        Footprint::Signed { dependency, .. } => touches(&dependency.parts_at(&row.key.prefix), Asked {
            selected, timed: predicate.valid.admits(&row.valid), grows: predicate.grows(),
        }),
    }
}

/// Whether the rows that `changes` has of the table of `held` change what it reads.
fn rows_changed(held: &Footprint, changes: &BTreeMap<TableName, TableChanges>) -> bool {
    let Some(change) = changes.get(&held.predicate().table) else { return false };
    change.wholesale.is_some() || touch::row_conflict(image_touch(held, change))
}

/// Whether `changes` replaces the whole table of one of the `members`.
fn replaces_member<'s>(mut members: impl Iterator<Item = &'s SectionKey>, changes: &BTreeMap<TableName, TableChanges>) -> bool {
    members.any(|section| {
        TableName::new(&section.table.schema, &section.table.table)
            .and_then(|table| changes.get(&table)).is_some_and(|change| change.wholesale.is_some())
    })
}

/// Whether the candidate changes what this guard reads.
fn changed(held: &Footprint, changes: &BTreeMap<TableName, TableChanges>, delta: &IndexDelta) -> bool {
    if rows_changed(held, changes) { return true; }
    let Footprint::Signed { dependency, .. } = held else { return false };
    if replaces_member(dependency.memberships().map(|membership| &membership.section), changes) { return true; }
    let read = |section: &SectionKey, entry: &SignedEntry| {
        let at = dependency.live_at(section);
        let expires = at.and_then(|_| entry.temporal_bounds().map(|(_, expires)| expires));
        touch::posting_read(at.map(|instant| instant.0), expires)
    };
    dependency.matcher(Use::Unchanged).commit(delta, read) == Effect::Recheck
}

impl Check {
    /// Where the decision, whose candidate changes are `changes` and `delta`, yields: the instant of the first rival whose footprint
    /// it would change (or the attempt's own lapse, if earlier). `None` where nothing an earlier turn holds changes.
    pub fn defer(
        &self, changes: &BTreeMap<TableName, TableChanges>, delta: &IndexDelta,
    ) -> Option<Timestamp> {
        self.rivals.iter().find(|rival| rival.footprint.iter().any(|footprint| changed(footprint, changes, delta)))
            .map(|rival| self.lapse.map_or(rival.lapse, |lapse| lapse.min(rival.lapse)))
    }
}


#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::*;
    use rtdb_read::filter::ValidSelect;
    use book::Rival;
    use rtdb_index::section::Sign;
    use rtdb_storage_encoding::{id::TableRef, index_key::prefix_range};
    use rtdb_tx_contract::reservation::{DecidingConflict, MAX_FOOTPRINT_BYTES, ticket::{Refusal, RestoreFence, Succession, Ticket}};
    use rtdb_read::summary_witness::SummaryWitness;
    use rtdb_value::codec::CanonicalCodec;

    fn footprint(place: &[u8]) -> Footprint {
        Footprint::Predicate(Predicate {
            table: TableName::new("app", "items").unwrap(), partition_in: [place.to_vec()].into(), partition_prefixes: Default::default(),
            valid: ValidSelect::All, filter: None,
        })
    }

    #[test]
    fn replay_admits_only_the_issued_ticket_until_the_turn_ends() {
        use rtdb_fold_persisted::history::{DbHead, HostRegisters};
        use rtdb_format_keys::log_record::reservation::{ReservationEvent, ReservationRecord};
        use rtdb_storage_encoding::coord::{Cut, TimedCut};

        let cut = TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(10) };
        let head = DbHead::new(cut, HostRegisters::default()).unwrap();
        let held = head.fold_reservation(&ReservationRecord {
            sequence: 12,
            event: ReservationEvent::Reserved {
                principal: [1; 32], lapse: 90, footprint: Footprint::encode_all(&[footprint(b"a")]).unwrap(),
            },
        }).unwrap();
        let admit = |head: &DbHead, lapse, now| {
            let ticket = Ticket::new([1; 16], 12, Timestamp(lapse));
            reopen_local_book(head.reservation_register(), Timestamp(now), 0).unwrap()
                .admit([1; 16], [1; 32], Some(&ticket), Timestamp(now))
        };
        assert_eq!(admit(&held, 90, 20), Ok(Some(12)));
        assert_eq!(admit(&held, 91, 20), Err(Refusal::InvalidTicket));
        let ended = held.fold_reservation(&ReservationRecord { sequence: 12, event: ReservationEvent::Lapsed }).unwrap();
        assert_eq!(admit(&ended, 90, 90), Err(Refusal::Expired));
        assert_eq!(admit(&ended, 90, 89), Err(Refusal::InvalidTicket));
        let reopened = reopen_local_book(ended.reservation_register(), Timestamp(90), 0).unwrap();
        assert_eq!(reopened.sequence(), 12);
        assert!(reopened.is_empty());
        assert!(reopened.restore_fence().is_none());
        assert!(reopened.succession().is_none());
        let actual = reopened.check(None);
        let expected = Check::default();
        for check in [actual, expected] {
            assert!(check.turn.is_none());
            assert!(check.lapse.is_none());
            assert!(check.rivals.is_empty());
        }
    }

    #[test]
    fn unreadable_geometry_conflicts_even_without_a_signed_posting() {
        use rtdb_read::{filter::Filter, query::SpatialArea};
        use rtdb_schema::model::{F64, Row, ValidTime, Value};

        let mut predicate = footprint(b"a").predicate().clone();
        predicate.filter = Some(Filter::Spatial {
            column: "shape".into(), area: SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(1.0) },
        });
        let row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"a".to_vec(), suffix: vec![1] }, valid: ValidTime::ALWAYS, expires: None, units: Default::default(),
            columns: [("shape".into(), Value::Geometry(vec![0]))].into(),
        };
        let change = TableChanges { images: vec![(rtdb_storage_encoding::coord::Version(1), row)], ..Default::default() };
        let changes = BTreeMap::from([(predicate.table.clone(), change)]);
        for held in [
            Footprint::Predicate(predicate.clone()),
            Footprint::Signed { predicate, dependency: DerivedFootprint::place_selection() },
        ] {
            assert!(changed(&held, &changes, &IndexDelta::default()));
        }
    }

    #[test]
    fn a_sealed_conflict_has_one_form_and_every_other_is_refused() {
        let conflict = DecidingConflict {
            database: [1; 16], principal: [2; 32], scope: [3; 32], incarnation: 4, position: 5, attempt: [6; 32], guard: 7,
        };
        let bytes = conflict.encode(b"held").unwrap();
        assert_eq!(bytes, [
            &[1; 16][..], &[2; 32], &[3; 32], &4_u64.to_be_bytes(), &5_u64.to_be_bytes(), &[6; 32], &7_u32.to_be_bytes(), b"held",
        ].concat());
        assert_eq!(DecidingConflict::decode(&bytes), Ok((conflict.clone(), &b"held"[..])));
        for end in 0..=DecidingConflict::HEADER_BYTES {
            assert_eq!(DecidingConflict::decode(&bytes[..end]), Err(Refusal::InvalidFootprint), "{end}");
        }
        let wide = vec![0; MAX_FOOTPRINT_BYTES as usize + 1];
        assert_eq!(conflict.encode(&wide), Err(Refusal::InvalidFootprint));
        let wide = [&bytes[..DecidingConflict::HEADER_BYTES], &wide].concat();
        assert_eq!(DecidingConflict::decode(&wide), Err(Refusal::InvalidFootprint));
    }

    #[test]
    fn a_reservation_ignores_the_withdrawal_of_a_posting_expired_when_its_guard_read() {
        use rtdb_index::projection::VersionId;
        use rtdb_storage_encoding::index_key::ordered_component;

        let predicate = footprint(b"a").predicate().clone();
        let section = SectionKey { table: predicate.table.table_ref(), identity: [3; 32], generation: 1 };
        let ranges = || DerivedFootprint::ranges(section.clone(), vec![prefix_range(ordered_component(b"a"))]);
        let check = |dependency| Check { rivals: vec![Rival {
            sequence: 1, lapse: Timestamp(10), footprint: vec![Footprint::Signed { predicate: predicate.clone(), dependency }],
        }], ..Check::default() };
        let sweep = |expires: i64| {
            let version = VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 0 };
            let mut key = ordered_component(b"a");
            version.encode(&mut key);
            key.extend(i64::MIN.to_be_bytes());
            key.extend(i64::MAX.to_be_bytes());
            IndexDelta::from([(section.clone(), vec![SignedEntry {
                key, version, at: 2, time: 16, sign: Sign::Minus, payload: expires.to_be_bytes().to_vec(), summary: Default::default(),
            }])])
        };
        let changes = BTreeMap::new();
        assert_eq!(check(ranges()).defer(&changes, &sweep(15)), Some(Timestamp(10)));
        let later = check(ranges().with_live_at(Timestamp(15)));
        assert_eq!(later.defer(&changes, &sweep(15)), None);
        assert_eq!(later.defer(&changes, &sweep(16)), Some(Timestamp(10)));
    }

    /// The widened footprint of a predicate and of a signed range over another table: any row of either table and any entry of
    /// the section changes it, and its bytes hold none of the names the original held.
    #[test]
    fn a_widened_footprint_covers_the_original_and_names_no_key() {
        let away = TableRef::new("app", "away");
        let section = rtdb_index::occupancy::key(away.clone());
        let held = vec![footprint(b"erased-place"), Footprint::Signed {
            predicate: footprint(b"erased-other").predicate().clone(),
            dependency: DerivedFootprint::ranges(section.clone(), vec![prefix_range(b"erased-key".to_vec())]),
        }];
        let wide = widened(&held);
        let bytes = Footprint::encode_all(&wide).unwrap();
        assert!(Footprint::encode_all(&held).unwrap().windows(6).any(|window| window == b"erased"));
        assert!(!bytes.windows(6).any(|window| window == b"erased"));
        assert_eq!(wide.iter().filter(|footprint| footprint.predicate().every_place() && footprint.predicate().filter.is_none()).count(), wide.len());
        let tables: BTreeSet<_> = wide.iter().filter(|footprint| matches!(footprint, Footprint::Predicate(_)))
            .map(|footprint| footprint.predicate().table.table_ref()).collect();
        assert_eq!(tables, BTreeSet::from([TableRef::new("app", "items"), away]));

        let version = rtdb_index::projection::VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 0 };
        let delta = IndexDelta::from([(section, vec![rtdb_index::occupancy::posting(b"another-key", version, 1, i64::MIN, [])])]);
        let any_changed = |footprint: &[Footprint]| footprint.iter().any(|one| changed(one, &BTreeMap::new(), &delta));
        assert!(any_changed(&wide) && !any_changed(&held));
        assert_eq!(Footprint::encode_all(&widened(&wide)).unwrap(), bytes, "widening twice changes nothing");
    }

    /// Each shape a guard can have, with one commit that changes it. The commit changes the widened footprint too, and a
    /// commit to another table does not.
    #[test]
    fn a_commit_that_changes_a_footprint_of_any_shape_changes_it_widened() {
        use rtdb_index::projection::VersionId;
        use rtdb_index_witness::witness::MembershipRange;
        use rtdb_storage_encoding::{coord::Version, index_key::{FieldValue, ordered_field, ordered_component}};

        let items = footprint(b"a").predicate().clone();
        let registry = TableRef::new("app", "registry");
        let own = SectionKey { table: items.table.table_ref(), identity: [3; 32], generation: 1 };
        let members = SectionKey { table: registry.clone(), identity: [4; 32], generation: 1 };
        let entry = |key: Vec<u8>| SignedEntry {
            key, version: VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 0 }, at: 3, time: 7, sign: Sign::Plus,
            payload: Vec::new(), summary: rtdb_index::section::Summary { rows: 1, ..Default::default() },
        };
        let member = || {
            let mut key = ordered_component(b"registry");
            assert!(ordered_field(&FieldValue::Binary(b"team\0ada"), &mut key));
            key
        };
        let range = || vec![prefix_range(ordered_component(b"a"))];
        let membership = || MembershipRange {
            section: members.clone(), range: prefix_range(ordered_component(b"registry")), place: b"registry".to_vec(),
            family: b"team".to_vec(), arity: 1, member_column: 0, valid: None,
        };
        let changed_whole = |table: &TableRef| BTreeMap::from([(TableName::new(&table.schema, &table.table).unwrap(),
            TableChanges { wholesale: Some(Version(9)), ..Default::default() })]);
        let posted = |section: &SectionKey, key| (BTreeMap::new(), IndexDelta::from([(section.clone(), vec![entry(key)])]));
        let registered = || DerivedFootprint::rows(BTreeSet::new(), None).with_membership(membership());
        type Commit = (BTreeMap<TableName, TableChanges>, IndexDelta);
        let shapes: Vec<(&str, DerivedFootprint<SummaryWitness>, Commit)> = vec![
            ("ranges", DerivedFootprint::ranges(own.clone(), range()), posted(&own, ordered_component(b"a"))),
            ("exact vector", DerivedFootprint::exact_vector_ranges(own.clone(), range()), posted(&own, ordered_component(b"a"))),
            ("summary", DerivedFootprint::summary(own.clone(), range(), SummaryWitness::Count { covered: None, count: 0, contributors: Default::default() }),
                posted(&own, ordered_component(b"a"))),
            ("places", DerivedFootprint::new([(own.clone(), [b"a".to_vec()].into())].into(),
                rtdb_index_witness::footprint::Footprint::keys(range())), posted(&own, ordered_component(b"a"))),
            ("registry entry", registered(), posted(&members, member())),
            ("registry table", registered(), (changed_whole(&registry), IndexDelta::new())),
            ("rows", DerivedFootprint::rows([b"a".to_vec()].into(), None), (changed_whole(&own.table), IndexDelta::new())),
        ];
        let away = SectionKey { table: TableRef::new("app", "away"), ..own.clone() };
        let any_changed = |footprint: &[Footprint], (changes, delta): &Commit| {
            footprint.iter().any(|one| changed(one, changes, delta))
        };
        for (shape, dependency, commit) in shapes {
            let held = [Footprint::Signed { predicate: items.clone(), dependency }];
            let wide = widened(&held);
            assert!(any_changed(&held, &commit), "{shape}: the commit changes the original");
            assert!(any_changed(&wide, &commit), "{shape}: the commit changes the widened one");
            assert!(!any_changed(&wide, &posted(&away, ordered_component(b"a"))), "{shape}: another table is free");
        }
    }

    /// SHARD-v2 R40: a footprint a durable record carries decodes to the footprint it encoded, and bytes that are not exactly one
    /// are refused. (Unrun.)
    #[test]
    fn a_footprint_round_trips_its_canonical_bytes_and_a_truncation_is_refused() {
        let held = vec![footprint(b"a"), footprint(b"b")];
        let bytes = Footprint::encode_all(&held).unwrap();
        let decoded = Footprint::decode_all(&bytes).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].predicate(), held[0].predicate());
        assert_eq!(decoded[1].predicate(), held[1].predicate());
        assert_eq!(Footprint::decode_all(&bytes[..bytes.len() - 1]).unwrap_err(), Refusal::InvalidFootprint);
        let mut trailing = bytes;
        trailing.push(0);
        assert_eq!(Footprint::decode_all(&trailing).unwrap_err(), Refusal::InvalidFootprint);
    }

    /// SHARD-v2 R40: a book restored from its records keeps its turns in sequence order, issues above the highest, and a lapse
    /// names the sequences it ended. (Unrun.)
    #[test]
    fn a_restored_book_keeps_its_turns_in_order_and_names_the_sequences_a_lapse_ends() {
        let turn = |lapse| Reservation { principal: [1; 32], footprint: vec![footprint(b"a")], lapse: Timestamp(lapse) };
        let mut book = Book::default();
        assert!(book.restore(5, turn(100)) && book.restore(3, turn(50)));
        assert_eq!(book.live().map(|(&sequence, _)| sequence).collect::<Vec<_>>(), [3, 5]);
        assert_eq!(book.sequence(), 5, "no sequence at or below a restored one is issued");
        assert_eq!(book.lapse(Timestamp(49)), Vec::<u64>::new());
        assert_eq!(book.lapse(Timestamp(50)), [3]);
        assert!(book.get(3).is_none() && book.get(5).is_some());
        assert_eq!(book.lapse(Timestamp(100)), [5]);
        assert!(book.is_empty());
    }

    /// A damaged or older record can name a turn that a restore ended. The book does not hold it again, also under a fence
    /// through the last sequence. (Unrun.)
    #[test]
    fn a_turn_that_a_restore_ended_is_not_held_again() {
        let turn = || Reservation { principal: [1; 32], footprint: vec![footprint(b"a")], lapse: Timestamp(100) };
        let fence = |through| RestoreFence { through, marker: 40, cap: 30, cap_time: None };
        let mut book = Book::default();
        assert!(book.fence(fence(7)).is_empty());
        assert!(!book.restore(7, turn()) && book.is_empty());
        assert!(book.restore(8, turn()) && book.restore(u64::MAX, turn()));
        assert_eq!(book.fence(fence(u64::MAX)), [8, u64::MAX]);
        assert!(book.is_empty());
        assert_eq!(book.reserve([1; 16], 0, conflict(1, 0), Timestamp(10), Timestamp(500), limits()).unwrap_err(),
            Refusal::SequenceExhausted);
    }

    fn limits() -> Limits { Limits { attempt_lease_micros: NonZeroU64::new(1_000).unwrap() } }

    fn conflict(principal: u8, incarnation: u64) -> AfterConflict {
        AfterConflict::new([1; 16], [principal; 32], incarnation, Ok(vec![footprint(b"a")]))
    }

    /// SHARD-v2 R60 §3: a restore fence lapses every live turn in one step, a ticket issued at or below it is refused `Restored`
    /// naming the marker (live, settled or lapsed, before its own lapse is judged), a conflict of the earlier incarnation is refused
    /// the same, a new conflict of the restored incarnation is reserved fresh and sequences resume above the highest ever issued.
    /// (Unrun.)
    #[test]
    fn a_restore_fence_lapses_every_live_turn_and_refuses_each_earlier_ticket_naming_its_marker() {
        let mut book = Book::default();
        let first = book.reserve([1; 16], 0, conflict(1, 0), Timestamp(10), Timestamp(500), limits()).unwrap();
        let second = book.reserve([1; 16], 0, conflict(2, 0), Timestamp(10), Timestamp(500), limits()).unwrap();
        book.finish(Some(first.ticket.sequence()));
        let fence = RestoreFence { through: 7, marker: 40, cap: 30, cap_time: Some(300) };
        assert_eq!(book.fence(fence), [second.ticket.sequence()], "the restore lapses every live turn in the same step");
        assert!(book.is_empty());
        for ticket in [&first.ticket, &second.ticket] {
            assert_eq!(book.admit([1; 16], [1; 32], Some(ticket), Timestamp(20)), Err(Refusal::Restored { database: [1; 16], fence }));
            assert_eq!(book.admit([1; 16], [1; 32], Some(ticket), Timestamp(900)), Err(Refusal::Restored { database: [1; 16], fence }),
                "the restore is named before the ticket's own lapse");
        }
        assert_eq!(book.reserve([1; 16], 40, conflict(3, 0), Timestamp(20), Timestamp(500), limits()).unwrap_err(),
            Refusal::Restored { database: [1; 16], fence }, "a conflict of the ended incarnation is refused naming the marker");
        assert_eq!(book.reserve([1; 16], 40, conflict(3, 41), Timestamp(20), Timestamp(500), limits()).unwrap_err(),
            Refusal::InvalidTicket, "a conflict of no incarnation the book knows is not a restore's");
        let fresh = book.reserve([1; 16], 40, conflict(3, 40), Timestamp(20), Timestamp(500), limits()).unwrap();
        assert_eq!(fresh.ticket.sequence(), 8, "sequences resume above the highest ever issued");
        assert_eq!(book.admit([1; 16], [3; 32], Some(&fresh.ticket), Timestamp(30)), Ok(Some(8)));
        assert!(book.fence(RestoreFence { through: 3, marker: 20, cap: 10, cap_time: None }).is_empty(), "an older fence changes nothing");
        assert_eq!(book.restore_fence(), Some(fence));
    }

    /// SHARD-v2 R60 §3: the book of a successor refuses its predecessor's ticket and conflict `Succeeded`, naming the successor and
    /// the cut, and any other database's `InvalidTicket` as before. (Unrun.)
    #[test]
    fn a_successor_refuses_its_predecessors_ticket_naming_itself_and_the_cut() {
        let succession = Succession { predecessor: [1; 16], successor: [9; 16], cut: 70, cut_time: Some(700) };
        let mut book = Book::default();
        let ticket = Ticket::new([1; 16], 3, Timestamp(900));
        assert_eq!(book.admit([9; 16], [1; 32], Some(&ticket), Timestamp(10)), Err(Refusal::InvalidTicket), "no succession set: today's refusal");
        book.succeed(succession);
        assert_eq!(book.admit([9; 16], [1; 32], Some(&ticket), Timestamp(10)), Err(Refusal::Succeeded(succession)));
        assert_eq!(book.reserve([9; 16], 0, conflict(1, 0), Timestamp(10), Timestamp(500), limits()).unwrap_err(),
            Refusal::Succeeded(succession));
        let stranger = Ticket::new([4; 16], 3, Timestamp(900));
        assert_eq!(book.admit([9; 16], [1; 32], Some(&stranger), Timestamp(10)), Err(Refusal::InvalidTicket));
    }
}
