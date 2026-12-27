//! Compile one typed decision into a stable sequence of staged requests.
//! `Submit` takes every batch within `SUBMIT_BATCH` whole, so only a caller that still stages needs this. It goes with the
//! staging calls.
//! The caller supplies descriptions at one cut and an envelope measurement.
//! Only a measured overflow permits subdivision. All measurement errors stop
//! planning before the caller can send a prefix.

use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}, num::TryFromIntError};
use bytes::Bytes;
use rtdb_typed::{instant, model::{TableDef, TableName}, submit::{
    Alternative, AssertionGroup, BoundedAdd, Condition, FieldDelta, Mutation, RowDeadlineEdit, Submit, SubmitSite,
    SubmittedSlots, UniqueCondition,
}};
use rtdb_value::coord::{DatabaseId, LogId};
use rtdb_typed::submit::order::{self, Lane, Placement};
use rtdb_wire::status::Status;

use super::{invalid, proto, retry_key_to_wire, submit, table_to_wire};
use contribution::{Indexed, shared_guards};
use proto::publication_cell::{Location, Span};
use publication_step::{Address, Choice, Edit, Tables};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod contribution;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stage;

pub use contribution::Ordinals;

type Contribution<'a> = contribution::Contribution<'a, rtdb_typed::submit::Guard, Mutation, Condition>;

pub struct Plan {
    pub parts: Vec<proto::AdmitPublicationPartRequest>,
    pub ordinals: Ordinals,
}

pub enum Refusal {
    SchemaAfterWrite,
    EnvelopeExceeded,
}

fn address(edit: &Mutation) -> Result<Address<Cow<'_, TableName>>, Status> {
    use Mutation::*;
    let input = match edit {
        Define(def) | DefineGoverned { def, .. } | DefineWithCoverage { def, .. } =>
            Edit::Define(Cow::Borrowed(&def.table), def.place_by.is_some()),
        PrepareIndex { def: TableDef { table, .. }, .. } | DropTable { table, .. } => Edit::Schema(Cow::Borrowed(table)),
        Put { table, .. } | PutBound { table, .. } | Delete { table, .. } | Retract { table, .. }
        | InstantSeries(instant::Edit { table, .. }) | Delta(FieldDelta { table, .. }) | Add(BoundedAdd { table, .. })
        | RequireUnique(UniqueCondition { table, .. }) => Edit::Row(Cow::Borrowed(table)),
        RowDeadline(edit) => Edit::Row(Cow::Owned(deadline_table(edit)?)),
        Erase(_) => Edit::Erase,
        Observe(_) => Edit::Observe,
        Reaction(_) => Edit::Reaction,
        SweepExpired(_) | ReclaimBounds(_) | SeedBound(_) | ExpireIndexStage(_) => Edit::Maintenance,
        Fence(_) => Edit::Fence,
        SetGlobal { .. } => Edit::Global,
        AddOwnerCounter(_) | SettleOwnerCounter(_) => Edit::OwnerCounter,
    };
    publication_step::edit_address(input).ok_or_else(|| invalid("operation outside the staged publication contract"))
}

fn deadline_table(edit: &RowDeadlineEdit) -> Result<TableName, Status> {
    let table = &edit.address.key.table;
    TableName::new(&table.schema, &table.table).ok_or_else(|| invalid("invalid deadline table"))
}

fn fallback(submit: &Submit) -> &[Mutation] {
    submit.alternative.as_ref().map_or(&[], |arm| arm.on_false.as_slice())
}

/// Whether each named table is placed, where the request says so.
type Places = BTreeMap<TableName, Option<bool>>;

fn note(tables: &mut Places, table: TableName, stated: Option<bool>) {
    let held = tables.entry(table).or_insert(None);
    *held = publication_step::known_place(stated, *held);
}

/// In-request definitions take precedence. External descriptions are needed
/// only for the remaining tables, including those named solely by a choice.
fn placements(submit: &Submit) -> Result<Places, Status> {
    let mut tables = BTreeMap::new();
    for edit in submit.ops.iter().chain(fallback(submit)) {
        if let Some((table, stated)) = publication_step::mention(address(edit)?) {
            note(&mut tables, table.into_owned(), stated);
        }
    }
    if let Some(arm) = &submit.alternative { note_choice(&mut tables, arm)?; }
    Ok(tables)
}

fn note_choice(tables: &mut Places, arm: &Alternative) -> Result<(), Status> {
    let input = match &arm.condition {
        Condition::AdmittedBoundFit(fit) => Choice::Bounds(fit.groups()),
        Condition::ScopedUnique(check) => Choice::ScopedUnique(check.table()),
        Condition::Guards(_) => Choice::Guards,
        Condition::RequireUniqueAll(_) => Choice::RequireUniqueAll,
        Condition::RequireUnique(_) => Choice::RequireUnique,
        Condition::Adds(_) => Choice::Adds,
    };
    match publication_step::choice_tables(input) {
        Tables::Groups(groups) => for group in groups { note(tables, group.table.clone(), None); },
        Tables::Scope(table) => note(tables, table.clone(), None),
        Tables::NoTables => {}
        Tables::Unsupported => return Err(invalid("unsupported staged choice")),
    }
    Ok(())
}

pub fn descriptions(submit: &Submit) -> Result<Vec<TableName>, Status> {
    Ok(placements(submit)?.into_iter()
        .filter_map(|(table, known)| publication_step::owes_description(known).then_some(table)).collect())
}

struct Arm<'a> {
    home: Vec<Indexed<&'a Mutation>>,
    span: Vec<Indexed<&'a Mutation>>,
    terminal: Vec<Indexed<&'a Mutation>>,
}

/// How an edit is ordered. A row of a placed table joins `written`, which no later definition of that table may follow.
fn placement(address: Address<Cow<'_, TableName>>, placed: &BTreeSet<TableName>, written: &mut BTreeSet<TableName>) -> Placement {
    match address {
        Address::Schema(table, _) => Placement::Schema { after_placed_write: written.contains(table.as_ref()) },
        Address::Row(table) => {
            let placed = placed.contains(table.as_ref());
            if let Some(write) = publication_step::span_write(table, placed) { written.insert(write.into_owned()); }
            Placement::Row { placed }
        }
        Address::Terminal => Placement::Erase,
        Address::Home => Placement::Home,
    }
}

/// The edits of one lane, each with its original slot.
fn in_lane<'a>(edits: &'a [Mutation], lanes: &[Lane], lane: Lane) -> Result<Vec<Indexed<&'a Mutation>>, Status> {
    order::select(lanes, lane).into_iter().map(|i| {
        edits.get(i).map(|op| (i, op)).ok_or_else(|| invalid("absent publication slot"))
    }).collect()
}

fn route<'a>(edits: &'a [Mutation], placed: &BTreeSet<TableName>) -> Result<Option<Arm<'a>>, Status> {
    let mut lanes = Vec::with_capacity(edits.len());
    let mut written = BTreeSet::new();
    for edit in edits {
        let Some(lane) = order::route(placement(address(edit)?, placed, &mut written)) else { return Ok(None); };
        lanes.push(lane);
    }
    Ok(Some(Arm {
        home: in_lane(edits, &lanes, Lane::Home)?,
        span: in_lane(edits, &lanes, Lane::Span)?,
        terminal: in_lane(edits, &lanes, Lane::Terminal)?,
    }))
}

// One Arrow stream per table across both arms, including an independently
// staged fallback whose deciding condition was sent in an earlier part.
fn encode<'a>(
    guards: &[rtdb_typed::submit::Guard], primary: &[Indexed<&'a Mutation>],
    choice: Option<&Condition>, alternative: &[Indexed<&'a Mutation>], claim: Option<&proto::FenceClaim>,
) -> Result<proto::PublicationPart, Status> {
    let (guards, expect_global) = submit::premises_to_wire(guards)?;
    let mut puts = BTreeMap::new();
    let mut edits = |items: &[Indexed<&'a Mutation>]| items.iter()
        .map(|&(_, edit)| submit::mutation_to_wire(edit, &mut puts)).collect::<Result<Vec<_>, _>>();
    let mutations = edits(primary)?;
    let alternative = if publication_step::has_second_arm(choice.is_some(), alternative.len()) {
        Some(proto::Alternative {
            condition: choice.map(submit::condition_to_wire).transpose()?,
            on_false: edits(alternative)?,
        })
    } else { None };
    let rows = puts.into_iter().map(|(table, rows)| Ok::<_, Status>(proto::TableRows {
        table: Some(table_to_wire(table)), arrow_ipc: submit::put_rows_to_wire(table, rows)?,
    })).collect::<Result<_, _>>()?;
    let mut part = proto::PublicationPart {
        guards, mutations, alternative, rows, expect_global,
        fence_claims: claim.into_iter().cloned().collect(), conditions: 0,
    };
    part.conditions = part.held_conditions();
    Ok(part)
}

fn erases(ops: &[Mutation]) -> Result<Vec<Indexed<&Mutation>>, Status> {
    let lanes = ops.iter().map(Mutation::unplaced_lane).collect::<Vec<_>>();
    in_lane(ops, &lanes, Lane::Terminal)
}

/// Rebuild the terminal contribution for a retry without consulting a new head.
pub fn terminal(submit: &Submit) -> Result<Option<proto::PublicationPart>, Status> {
    let primary = erases(&submit.ops)?;
    let alternative = erases(fallback(submit))?;
    if publication_step::has_no_terminal(primary.len(), alternative.len()) { return Ok(None); }
    encode(&[], &primary, None, &alternative, None).map(Some)
}

fn request(
    target: &proto::PublicationTarget, location: &Location, piece: &Contribution<'_>,
    ordinal: usize, claim: Option<&proto::FenceClaim>,
) -> Result<proto::AdmitPublicationPartRequest, Status> {
    let part = match piece {
        Contribution::Guards { items, .. } => encode(items, &[], None, &[], claim)?,
        Contribution::Primary(edits) => encode(&[], edits, None, &[], claim)?,
        Contribution::ConditionGuards(guards) => {
            let group = AssertionGroup::new(guards.to_vec()).ok_or_else(|| invalid("empty staged guard group"))?;
            encode(&[], &[], Some(&Condition::Guards(group)), &[], claim)?
        }
        Contribution::NamedCondition(choice) => encode(&[], &[], *choice, &[], claim)?,
        Contribution::Fallback(edits) => encode(&[], &[], None, edits, claim)?,
    };
    Ok(proto::AdmitPublicationPartRequest {
        target: Some(target.clone()),
        cell: Some(proto::PublicationCell { location: Some(location.clone()) }),
        part_name: Bytes::copy_from_slice(&publication_step::part_number(ordinal).to_be_bytes()),
        replaces: Some(proto::admit_publication_part_request::Replaces::of(None)),
        part: Some(part),
        lease_until_micros: Some(i64::MAX),
    })
}

/// Refuses a target that names another database or key, and a submission that no publication can keep.
fn require_bound(submit: &Submit, target: &proto::PublicationTarget) -> Result<(), Status> {
    let database = DatabaseId(target.database_id.as_ref().try_into().map_err(|_| invalid("invalid publication database"))?);
    if !publication_step::binds_target(
        submit.database_id == LogId::of(database).bytes(),
        target.publication_identity.as_ref() == Some(&retry_key_to_wire(&submit.retry_key)),
        submit.blinding.is_some(),
        submit.fence_lineage.is_some(),
    ) {
        return Err(invalid("publication target does not bind this typed submission"));
    }
    Ok(())
}

fn placed_tables(submit: &Submit, described: &BTreeMap<TableName, bool>) -> Result<BTreeSet<TableName>, Status> {
    let mut placed = BTreeSet::new();
    for (table, known) in placements(submit)? {
        let place = publication_step::known_place(known, described.get(&table).copied());
        if place.ok_or_else(|| invalid("missing publication placement"))? { placed.insert(table); }
    }
    Ok(placed)
}

/// What Home and Span each say of the choice.
fn choice<'a>(condition: Option<&'a Condition>, placed: &BTreeSet<TableName>) -> (Contribution<'a>, Contribution<'a>) {
    let (piece, all_placed) = match condition {
        Some(Condition::Guards(group)) => (Contribution::ConditionGuards(group.guards()), None),
        Some(Condition::AdmittedBoundFit(fit)) => (
            Contribution::NamedCondition(condition), Some(fit.groups().all(|g| placed.contains(&g.table))),
        ),
        Some(Condition::RequireUniqueAll(_) | Condition::ScopedUnique(_) | Condition::RequireUnique(_) | Condition::Adds(_))
        | None => (Contribution::NamedCondition(condition), None),
    };
    publication_step::choice_cells(all_placed, piece, Contribution::NamedCondition(None))
}

type Draft<'c> = stage::Plan<proto::AdmitPublicationPartRequest, &'c proto::FenceClaim>;

/// False when a single slot of `section` exceeds the envelope.
fn stage_section<E: From<Status> + From<TryFromIntError>>(
    draft: &mut Draft<'_>, target: &proto::PublicationTarget, cell: &Location, section: &Contribution<'_>,
    fits: &impl Fn(&proto::AdmitPublicationPartRequest) -> Result<bool, E>,
) -> Result<bool, E> {
    section.stage(draft, &|piece, ordinal, claim| {
        let part = request(target, cell, piece, ordinal, claim)?;
        let ok = fits(&part)?;
        Ok::<_, E>((part, ok))
    })
}

/// A claim that no part took travels alone, as the first part.
fn stage_claim<E: From<Status>>(
    draft: &mut Draft<'_>, target: &proto::PublicationTarget, home: &Location,
    fits: &impl Fn(&proto::AdmitPublicationPartRequest) -> Result<bool, E>,
) -> Result<bool, E> {
    let attempt = draft.claim.take().map(|claim| {
        let part = request(target, home, &Contribution::NamedCondition(None), 0, Some(claim))?;
        let accepted = fits(&part)?;
        Ok::<_, E>((part, accepted))
    });
    stage::finish_claim(&mut draft.parts, attempt)
}

/// The host owns the lease, the transport budget and the eventual send.
/// Size at the maximum lease width so lease renewal cannot widen a part.
pub fn plan<E: From<Status> + From<TryFromIntError>>(
    submit: &Submit, target: &proto::PublicationTarget, claim: Option<&proto::FenceClaim>,
    described: &BTreeMap<TableName, bool>, fits: impl Fn(&proto::AdmitPublicationPartRequest) -> Result<bool, E>,
) -> Result<Result<Plan, Refusal>, E> {
    require_bound(submit, target)?;
    let placed = placed_tables(submit, described)?;
    let (Some(primary), Some(fallback)) = (route(&submit.ops, &placed)?, route(fallback(submit), &placed)?) else {
        return Ok(Err(Refusal::SchemaAfterWrite));
    };
    let choices = choice(submit.alternative.as_ref().map(|branch| &branch.condition), &placed);
    let mut draft = stage::plan(claim);
    let home_cell = Location::Home(proto::Empty {});
    let span_cell = Location::Span(Span { start: Some(0), end: None });
    for (cell, section) in publication_step::sections(
        &home_cell, &span_cell, shared_guards(&submit.guards),
        (Contribution::Primary(&primary.home), Contribution::Primary(&primary.span)),
        choices,
        (Contribution::Fallback(&fallback.home), Contribution::Fallback(&fallback.span)),
    ) {
        if !stage_section(&mut draft, target, cell, &section, &fits)? { return Ok(Err(Refusal::EnvelopeExceeded)); }
    }
    if !stage_claim(&mut draft, target, &home_cell, &fits)? { return Ok(Err(Refusal::EnvelopeExceeded)); }
    Contribution::Primary(&primary.terminal).ordinals(&mut draft.ordinals)?;
    Contribution::Fallback(&fallback.terminal).ordinals(&mut draft.ordinals)?;
    Ok(Ok(Plan { parts: draft.parts, ordinals: draft.ordinals }))
}

/// Puts the original ordinal in the place of each staged one.
fn restore<'r>(
    staged: impl Iterator<Item = &'r mut u32>, original: impl Fn(u32) -> Result<u32, Status>,
) -> Result<(), Status> {
    for ordinal in staged { *ordinal = original(*ordinal)?; }
    Ok(())
}

impl Ordinals {
    pub fn slots(&self) -> SubmittedSlots<'_> {
        SubmittedSlots::staged(&self.primary, &self.alternative)
    }

    pub fn apply(&self, applied: &mut proto::Applied) -> Result<(), Status> {
        let site = publication_step::receipt_site(applied.took_alternative, SubmitSite::Primary, SubmitSite::Alternative);
        let original = |ordinal| self.slots().mutation(site, ordinal).ok_or_else(|| invalid("absent staged ordinal"));
        restore(applied.row_deadlines.iter_mut().map(|receipt| &mut receipt.mutation_ordinal), &original)?;
        restore(applied.cancelled_deadlines.iter_mut().map(|receipt| &mut receipt.mutation_ordinal), &original)?;
        restore(applied.adds.iter_mut().map(|receipt| &mut receipt.mutation_ordinal), &original)?;
        applied.row_deadlines.sort_by_key(|receipt| receipt.mutation_ordinal);
        applied.cancelled_deadlines.sort_by_key(|receipt| receipt.mutation_ordinal);
        applied.adds.sort_by_key(|receipt| receipt.mutation_ordinal);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::submit::{Alternative, EraseUnits, Guard};
    use rtdb_value::retry_identity::RetryIdentity;

    #[derive(Debug)]
    enum Error { Codec, Ordinal, Pressure }
    impl From<Status> for Error { fn from(_: Status) -> Self { Self::Codec } }
    impl From<TryFromIntError> for Error { fn from(_: TryFromIntError) -> Self { Self::Ordinal } }

    fn fixture() -> (Submit, proto::PublicationTarget, BTreeMap<TableName, bool>) {
        let home = TableName::new("app", "home").unwrap();
        let spread = TableName::new("app", "spread").unwrap();
        let delete = |table: &TableName| Mutation::Delete {
            table: table.clone(), place: vec![1], id: vec![1], units: BTreeSet::new(),
        };
        let erase = Mutation::Erase(EraseUnits {
            units: BTreeSet::from([vec![1]]), permit: [1; 32], hold: None, requested_at: None,
        });
        let database = DatabaseId([2; 16]);
        let key = RetryIdentity::perpetual([1; 16]).unwrap();
        let target = proto::PublicationTarget {
            database: "db".into(), database_id: Bytes::copy_from_slice(&database.0),
            publication_identity: Some(retry_key_to_wire(&key)), ..Default::default()
        };
        let guard = Guard::Witnessed { sealed: vec![1; 32] };
        let submit = Submit {
            database_id: LogId::of(database).bytes(), retry_key: key,
            guards: vec![guard.clone(), guard.clone()],
            ops: vec![delete(&spread), erase.clone(), delete(&home), delete(&spread)],
            alternative: Some(Alternative {
                condition: Condition::Guards(AssertionGroup::new(vec![guard]).unwrap()),
                on_false: vec![erase, delete(&home), delete(&spread)],
            }),
            within: None, fence_lineage: None, blinding: None,
        };
        (submit, target, BTreeMap::from([(home, false), (spread, true)]))
    }

    #[test]
    fn a_bound_choice_moves_to_span_only_when_every_group_is_placed() {
        use rtdb_typed::submit::{AdmittedBoundFit, BoundGroup};
        let a = TableName::new("app", "a").unwrap();
        let b = TableName::new("app", "b").unwrap();
        let group = |table| BoundGroup { table, index: "total".into(), scope: Vec::new() };
        let fit = AdmittedBoundFit::new(vec![group(a.clone()), group(b.clone())]).unwrap();
        let condition = Condition::AdmittedBoundFit(fit);
        let mut placed = BTreeSet::from([a]);
        let (home, span) = choice(Some(&condition), &placed);
        assert!(matches!(home, Contribution::NamedCondition(Some(c)) if c == &condition));
        assert!(matches!(span, Contribution::NamedCondition(None)));
        placed.insert(b);
        let (home, span) = choice(Some(&condition), &placed);
        assert!(matches!(home, Contribution::NamedCondition(None)));
        assert!(matches!(span, Contribution::NamedCondition(Some(c)) if c == &condition));
    }

    #[test]
    fn a_fallback_schema_cannot_follow_its_own_span_write_or_borrow_one_from_primary() {
        let (mut submit, target, described) = fixture();
        let fallback = &mut submit.alternative.as_mut().unwrap().on_false;
        let table = TableName::new("app", "spread").unwrap();
        fallback.push(Mutation::DropTable { table, permit: [1; 32] });
        assert!(matches!(plan(&submit, &target, None, &described, |_| Err(Error::Pressure)),
            Ok(Err(Refusal::SchemaAfterWrite))));
        submit.alternative.as_mut().unwrap().on_false.swap(2, 3);
        assert!(matches!(plan(&submit, &target, None, &described, |_| Err(Error::Pressure)), Err(Error::Pressure)));
        submit.ops.push(Mutation::SweepExpired(Vec::new()));
        assert!(descriptions(&submit).is_err());
    }

    #[test]
    fn splits_keep_ordinal_maps_and_attach_the_claim_once() {
        let (submit, target, described) = fixture();
        let claim = proto::FenceClaim::default();
        let result = plan(&submit, &target, Some(&claim), &described, |request| {
            let part = request.part.as_ref().unwrap();
            Ok::<_, Error>(part.guards.len() + part.mutations.len() <= 1)
        });
        let Ok(Ok(plan)) = result else { panic!("failed to plan staged request") };
        assert_eq!(plan.ordinals.primary, [2, 0, 3, 1]);
        assert_eq!(plan.ordinals.alternative, [1, 2, 0]);
        assert_eq!(plan.parts.len(), 8);
        for (i, request) in plan.parts.iter().enumerate() {
            let cell = request.cell.as_ref().unwrap().location.as_ref().unwrap();
            assert_eq!(matches!(cell, Location::Home(_)), i < 5);
            assert_eq!(matches!(cell, Location::Span(_)), i >= 5);
            assert_eq!(request.part_name.as_ref(), &(i as u64).to_be_bytes());
            assert_eq!(request.part.as_ref().unwrap().fence_claims.len(), usize::from(i == 0));
        }
        let terminal = terminal(&submit).unwrap().unwrap();
        assert_eq!(terminal.mutations.len(), 1);
        assert_eq!(terminal.alternative.unwrap().on_false.len(), 1);
    }

    #[test]
    fn a_claim_alone_requires_a_fitting_home_part_and_propagates_measurement_errors() {
        let (mut submit, target, described) = fixture();
        submit.ops.clear();
        submit.guards.clear();
        submit.alternative = None;
        let claim = proto::FenceClaim::default();
        let alone = plan(&submit, &target, Some(&claim), &described, |_| Ok::<_, Error>(true));
        let Ok(Ok(alone)) = alone else { panic!("claim fits") };
        assert_eq!(alone.parts.len(), 1);
        let first = &alone.parts[0];
        assert_eq!(first.part_name.as_ref(), &0u64.to_be_bytes());
        assert!(matches!(first.cell.as_ref().unwrap().location.as_ref(), Some(Location::Home(_))));
        assert_eq!(first.part.as_ref().unwrap().fence_claims.as_slice(), std::slice::from_ref(&claim));
        let too_large = plan(&submit, &target, Some(&claim), &described, |_| Ok::<_, Error>(false));
        assert!(matches!(too_large, Ok(Err(Refusal::EnvelopeExceeded))));
        let failed = plan(&submit, &target, Some(&claim), &described, |_| Err(Error::Pressure));
        assert!(matches!(failed, Err(Error::Pressure)));
        let empty = plan(&submit, &target, None, &described, |_| Err(Error::Pressure));
        assert!(matches!(empty, Ok(Ok(plan)) if plan.parts.is_empty()));
    }

    #[test]
    fn rejected_parent_preserves_claim_and_slot_for_its_first_child() {
        let (submit, _, _) = fixture();
        let edits = [(3, &submit.ops[3]), (0, &submit.ops[0])];
        let mut draft = stage::plan(Some(7));
        let result = Contribution::Fallback(&edits).stage(&mut draft, &|piece, index, claim| {
            Ok::<_, Error>(((index, claim), piece.width() == 1))
        });
        assert!(matches!(result, Ok(true)));
        assert_eq!(draft.parts, [(0, Some(7)), (1, None)]);
        assert_eq!(draft.claim, None);
        assert!(draft.ordinals.primary.is_empty());
        assert_eq!(draft.ordinals.alternative, [3, 0]);
    }

    #[test]
    fn moving_only_an_erase_preserves_both_physical_arms_and_changes_the_inverse_map() {
        let (submit, target, described) = fixture();
        let mut reordered = submit.clone();
        reordered.ops.swap(1, 2);
        reordered.alternative.as_mut().unwrap().on_false.swap(0, 1);
        let prepare = |input: &Submit| {
            let Ok(Ok(planned)) = plan(input, &target, None, &described, |_| Ok::<_, Error>(true)) else {
                panic!("a mixed publication fits")
            };
            planned
        };
        let left = prepare(&submit);
        let right = prepare(&reordered);
        assert_eq!(left.parts, right.parts);
        assert_eq!(terminal(&submit).unwrap(), terminal(&reordered).unwrap());
        assert_eq!(left.ordinals.slots().mutation(SubmitSite::Primary, 0), Some(2));
        assert_eq!(right.ordinals.slots().mutation(SubmitSite::Primary, 0), Some(1));
        assert_eq!(left.ordinals.slots().mutation(SubmitSite::Alternative, 0), Some(1));
        assert_eq!(right.ordinals.slots().mutation(SubmitSite::Alternative, 0), Some(0));
        assert_eq!(left.ordinals.slots().mutation(SubmitSite::Alternative, 3), None);
        assert_eq!(left.ordinals.slots().mutation(SubmitSite::Condition, 0), None);
        let local = submit.prepare_local(false, false).unwrap();
        let resent = reordered.prepare_local(false, true).unwrap();
        assert_eq!(local.request(), resent.request());
    }

    #[test]
    fn envelope_refusal_and_resource_pressure_are_distinct() {
        let (mut submit, target, described) = fixture();
        let calls = std::cell::Cell::new(0);
        let result = plan(&submit, &target, None, &described, |_| {
            calls.set(calls.get() + 1);
            Err(Error::Pressure)
        });
        assert!(matches!(result, Err(Error::Pressure)));
        assert_eq!(calls.get(), 1);
        assert!(matches!(plan(&submit, &target, None, &described, |_| Ok::<_, Error>(false)),
            Ok(Err(Refusal::EnvelopeExceeded))));
        assert!(matches!(plan(&submit, &target, None, &BTreeMap::new(), |_| Ok::<_, Error>(true)),
            Err(Error::Codec)));
        submit.ops.push(Mutation::DropTable {
            table: TableName::new("app", "spread").unwrap(), permit: [0; 32],
        });
        assert!(matches!(plan(&submit, &target, None, &described, |_| Ok::<_, Error>(true)),
            Ok(Err(Refusal::SchemaAfterWrite))));
    }
}
