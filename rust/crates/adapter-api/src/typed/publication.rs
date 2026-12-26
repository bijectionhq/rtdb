//! Compile one typed decision into a stable sequence of staged requests.
//! The caller supplies descriptions at one cut and an envelope measurement.
//! Only a measured overflow permits subdivision. All measurement errors stop
//! planning before the caller can send a prefix.

use std::{collections::{BTreeMap, BTreeSet}, num::TryFromIntError};
use bytes::Bytes;
use rtdb_typed::{model::TableName, submit::{AssertionGroup, Condition, Mutation, Submit, SubmitSite, SubmittedSlots}};
use rtdb_value::coord::{DatabaseId, LogId};
use rtdb_typed::submit::order::{self, Lane, Placement};
use tonic::Status;

use super::{invalid, proto, retry_key_to_wire, submit, table_to_wire};
use contribution::{Contribution, Indexed, shared_guards};
use proto::publication_cell::{Location, Span};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod contribution;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stage;

pub use contribution::Ordinals;

pub struct Plan {
    pub parts: Vec<proto::AdmitPublicationPartRequest>,
    pub ordinals: Ordinals,
}

pub enum Refusal {
    SchemaAfterWrite,
    EnvelopeExceeded,
}

enum Address<'a> {
    Schema(&'a TableName, Option<bool>),
    Row(TableName),
    Home,
    Terminal,
}

fn address(edit: &Mutation) -> Result<Address<'_>, Status> {
    use Mutation::*;
    Ok(match edit {
        Define(def) | DefineGoverned { def, .. } | DefineWithCoverage { def, .. } =>
            Address::Schema(&def.table, Some(def.place_by.is_some())),
        PrepareIndex { def, .. } => Address::Schema(&def.table, None),
        DropTable { table, .. } => Address::Schema(table, None),
        Put { table, .. } | PutBound { table, .. } | Delete { table, .. } | Retract { table, .. } =>
            Address::Row(table.clone()),
        InstantSeries(edit) => Address::Row(edit.table.clone()),
        Delta(edit) => Address::Row(edit.table.clone()),
        Add(edit) => Address::Row(edit.table.clone()),
        RequireUnique(check) => Address::Row(check.table.clone()),
        RowDeadline(edit) => {
            let table = &edit.address.key.table;
            Address::Row(TableName::new(&table.schema, &table.table).ok_or_else(|| invalid("invalid deadline table"))?)
        }
        Erase(_) => Address::Terminal,
        Observe(_) | Reaction(_) => Address::Home,
        SweepExpired(_) | ReclaimBounds(_) | SeedBound(_) | ExpireIndexStage(_) | Fence(_)
        | SetGlobal { .. } | AddOwnerCounter(_) | SettleOwnerCounter(_) =>
            return Err(invalid("operation outside the staged publication contract")),
    })
}

fn fallback(submit: &Submit) -> &[Mutation] {
    submit.alternative.as_ref().map_or(&[], |arm| arm.on_false.as_slice())
}

/// In-request definitions take precedence. External descriptions are needed
/// only for the remaining tables, including those named solely by a choice.
fn placements(submit: &Submit) -> Result<BTreeMap<TableName, Option<bool>>, Status> {
    let mut tables = BTreeMap::new();
    for edit in submit.ops.iter().chain(fallback(submit)) {
        match address(edit)? {
            Address::Schema(table, Some(placed)) => { tables.insert(table.clone(), Some(placed)); }
            Address::Row(table) => { tables.entry(table).or_insert(None); }
            _ => {}
        }
    }
    if let Some(arm) = &submit.alternative {
        match &arm.condition {
            Condition::AdmittedBoundFit(fit) => for group in fit.groups() {
                tables.entry(group.table.clone()).or_insert(None);
            },
            Condition::ScopedUnique(check) => { tables.entry(check.table().clone()).or_insert(None); }
            Condition::Guards(_) | Condition::RequireUniqueAll(_) => {}
            Condition::RequireUnique(_) | Condition::Adds(_) => return Err(invalid("unsupported staged choice")),
        }
    }
    Ok(tables)
}

pub fn descriptions(submit: &Submit) -> Result<Vec<TableName>, Status> {
    Ok(placements(submit)?.into_iter().filter_map(|(table, known)| known.is_none().then_some(table)).collect())
}

struct Arm<'a> {
    home: Vec<Indexed<&'a Mutation>>,
    span: Vec<Indexed<&'a Mutation>>,
    terminal: Vec<Indexed<&'a Mutation>>,
}

fn route<'a>(edits: &'a [Mutation], placed: &BTreeSet<TableName>) -> Result<Option<Arm<'a>>, Status> {
    let mut lanes = Vec::with_capacity(edits.len());
    let mut written = BTreeSet::new();
    for edit in edits {
        let placement = match address(edit)? {
            Address::Schema(table, _) => Placement::Schema { after_placed_write: written.contains(table) },
            Address::Row(table) => {
                let placed = placed.contains(&table);
                if placed { written.insert(table); }
                Placement::Row { placed }
            }
            Address::Terminal => Placement::Erase,
            Address::Home => Placement::Home,
        };
        let Some(lane) = order::route(placement) else { return Ok(None); };
        lanes.push(lane);
    }
    let select = |lane| order::select(&lanes, lane).into_iter().map(|i| {
        edits.get(i).map(|op| (i, op)).ok_or_else(|| invalid("absent publication slot"))
    }).collect::<Result<Vec<_>, _>>();
    Ok(Some(Arm { home: select(Lane::Home)?, span: select(Lane::Span)?, terminal: select(Lane::Terminal)? }))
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
    let alternative = if choice.is_some() || !alternative.is_empty() {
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

/// Rebuild the terminal contribution for a retry without consulting a new head.
pub fn terminal(submit: &Submit) -> Result<Option<proto::PublicationPart>, Status> {
    fn erases(ops: &[Mutation]) -> Result<Vec<Indexed<&Mutation>>, Status> {
        let lanes = ops.iter().map(Mutation::unplaced_lane).collect::<Vec<_>>();
        order::select(&lanes, Lane::Terminal).into_iter().map(|i| {
            ops.get(i).map(|op| (i, op)).ok_or_else(|| invalid("absent terminal slot"))
        }).collect()
    }
    let primary = erases(&submit.ops)?;
    let alternative = erases(fallback(submit))?;
    if primary.is_empty() && alternative.is_empty() { return Ok(None); }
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
        part_name: Bytes::copy_from_slice(&(ordinal as u64).to_be_bytes()),
        replaces: Some(proto::admit_publication_part_request::Replaces::of(None)),
        part: Some(part),
        lease_until_micros: Some(i64::MAX),
    })
}

/// The host owns the lease, the transport budget and the eventual send.
/// Size at the maximum lease width so lease renewal cannot widen a part.
pub fn plan<E: From<Status> + From<TryFromIntError>>(
    submit: &Submit, target: &proto::PublicationTarget, claim: Option<&proto::FenceClaim>,
    described: &BTreeMap<TableName, bool>, fits: impl Fn(&proto::AdmitPublicationPartRequest) -> Result<bool, E>,
) -> Result<Result<Plan, Refusal>, E> {
    let database = DatabaseId(target.database_id.as_ref().try_into().map_err(|_| invalid("invalid publication database"))?);
    if submit.database_id != LogId::of(database).bytes()
        || target.publication_identity.as_ref() != Some(&retry_key_to_wire(&submit.retry_key))
        || submit.blinding.is_some() || submit.fence_lineage.is_some() {
        return Err(invalid("publication target does not bind this typed submission").into());
    }
    let mut placed = BTreeSet::new();
    for (table, known) in placements(submit)? {
        if known.or_else(|| described.get(&table).copied()).ok_or_else(|| invalid("missing publication placement"))? {
            placed.insert(table);
        }
    }
    let (Some(primary), Some(fallback)) = (route(&submit.ops, &placed)?, route(fallback(submit), &placed)?) else {
        return Ok(Err(Refusal::SchemaAfterWrite));
    };
    let condition = submit.alternative.as_ref().map(|branch| &branch.condition);
    let empty = Contribution::NamedCondition(None);
    let named = Contribution::NamedCondition(condition);
    let (home, span) = match condition {
        Some(Condition::Guards(group)) => (Contribution::ConditionGuards(group.guards()), empty),
        Some(Condition::AdmittedBoundFit(fit)) if fit.groups().all(|g| placed.contains(&g.table)) => (empty, named),
        _ => (named, empty),
    };
    let mut plan = stage::plan(claim);
    let home_cell = Location::Home(proto::Empty {});
    let span_cell = Location::Span(Span { start: Some(0), end: None });
    for (cell, section) in [
        (&home_cell, shared_guards(&submit.guards)),
        (&home_cell, Contribution::Primary(&primary.home)),
        (&home_cell, home),
        (&home_cell, Contribution::Fallback(&fallback.home)),
        (&span_cell, Contribution::Primary(&primary.span)),
        (&span_cell, span),
        (&span_cell, Contribution::Fallback(&fallback.span)),
    ] {
        if !section.stage(&mut plan, &|piece, ordinal, claim| {
            let part = request(target, cell, piece, ordinal, claim)?;
            let ok = fits(&part)?;
            Ok::<_, E>((part, ok))
        })? {
            return Ok(Err(Refusal::EnvelopeExceeded));
        }
    }
    if let Some(claim) = plan.claim.take() {
        let part = request(target, &home_cell, &Contribution::NamedCondition(None), 0, Some(claim))?;
        if !fits(&part)? { return Ok(Err(Refusal::EnvelopeExceeded)); }
        plan.parts.push(part);
    }
    Contribution::Primary(&primary.terminal).ordinals(&mut plan.ordinals)?;
    Contribution::Fallback(&fallback.terminal).ordinals(&mut plan.ordinals)?;
    Ok(Ok(Plan { parts: plan.parts, ordinals: plan.ordinals }))
}

impl Ordinals {
    pub fn slots(&self) -> SubmittedSlots<'_> {
        SubmittedSlots::staged(&self.primary, &self.alternative)
    }

    pub fn apply(&self, applied: &mut proto::Applied) -> Result<(), Status> {
        let site = if applied.took_alternative { SubmitSite::Alternative } else { SubmitSite::Primary };
        let original = |ordinal| self.slots().mutation(site, ordinal).ok_or_else(|| invalid("absent staged ordinal"));
        for receipt in &mut applied.row_deadlines {
            receipt.mutation_ordinal = original(receipt.mutation_ordinal)?;
        }
        for receipt in &mut applied.cancelled_deadlines {
            receipt.mutation_ordinal = original(receipt.mutation_ordinal)?;
        }
        for receipt in &mut applied.adds {
            receipt.mutation_ordinal = original(receipt.mutation_ordinal)?;
        }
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
            assert_eq!(request.part_name.as_ref(), &(i as u64).to_be_bytes());
            assert_eq!(request.part.as_ref().unwrap().fence_claims.len(), usize::from(i == 0));
        }
        let terminal = terminal(&submit).unwrap().unwrap();
        assert_eq!(terminal.mutations.len(), 1);
        assert_eq!(terminal.alternative.unwrap().on_false.len(), 1);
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
