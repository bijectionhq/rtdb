use std::collections::BTreeSet;

use logkeeper_contract::Lsn;
use prost::Message;
use rtdb_log::writer_seal::VerifiedSeal;
use tonic::Status;

use crate::protocol::{
    APPEND_ENVELOPE, RefusalEffect, Row, Rows, proto, seal_evidence,
    status::{internal_status, invalid_request_status, limit_exceeded_status},
};

fn require(valid: bool, message: &'static str) -> Result<(), Status> {
    valid
        .then_some(())
        .ok_or_else(|| invalid_request_status(message))
}

fn require_limit(
    valid: bool,
    kind: proto::refusal::LimitKind,
    limit: u64,
    message: &'static str,
) -> Result<(), Status> {
    valid
        .then_some(())
        .ok_or_else(|| limit_exceeded_status(kind, Some(limit), message))
}

fn internal(message: &'static str) -> Status {
    internal_status(message, RefusalEffect::NotApplied)
}

pub(super) fn database(bytes: &[u8]) -> Result<(), Status> {
    require(bytes.len() == 16, "adapter database id must be 16 bytes")
}

/// A database id a lifecycle reply names.
pub(super) fn database_id(bytes: &[u8], context: &'static str) -> Result<(), Status> {
    if bytes.len() != 16 {
        return Err(internal(context));
    }
    Ok(())
}

fn retry_key(key: &[u8]) -> Result<(), Status> {
    require(
        (16..=64).contains(&key.len()),
        "adapter retry key must be 16 to 64 bytes",
    )
}

fn table(table: Option<&proto::Table>) -> Result<(), Status> {
    require(
        table.is_some_and(|table| !table.schema.is_empty() && !table.name.is_empty()),
        "adapter table requires a schema and name",
    )
}

fn range(range: Option<&proto::KeyRange>) -> Result<(), Status> {
    let range = range.ok_or_else(|| invalid_request_status("missing adapter key range"))?;
    table(range.table.as_ref())?;
    byte_range(&range.start, range.end.as_deref())
}

fn byte_range(start: &[u8], end: Option<&[u8]>) -> Result<(), Status> {
    require(
        end.is_none_or(|end| start < end),
        "adapter key range must have increasing endpoints",
    )
}

fn key<'a>(key: Option<&proto::Key>, rows: &'a Rows, put: bool) -> Result<Row<'a>, Status> {
    let key = key.ok_or_else(|| invalid_request_status("missing adapter key"))?;
    table(key.table.as_ref())?;
    let row = rows
        .get(key.row as usize)
        .ok_or_else(|| invalid_request_status("adapter key references a missing Arrow row"))?;
    require(
        row.value.is_some() == put && row.counter.is_none(),
        "adapter operation does not match the referenced Arrow row",
    )?;
    Ok(row)
}

fn add<'a>(add: &proto::BoundedAdd, rows: &'a Rows) -> Result<Row<'a>, Status> {
    let row = key(add.key.as_ref(), rows, false)?;
    require(add.min <= add.max, "adapter counter bounds are reversed")?;
    Ok(row)
}

fn add_group(group: &proto::BoundedAddGroup, rows: &Rows, budget: &mut AppendBudget) -> Result<(), SubmitError> {
    require(
        !group.adds.is_empty(),
        "adapter counter group must be nonempty",
    )?;
    let mut cells = BTreeSet::new();
    for update in &group.adds {
        let row = add(update, rows)?;
        budget.operation(update, Some(row))?;
        let key = update
            .key
            .as_ref()
            .ok_or_else(|| invalid_request_status("missing adapter counter key"))?;
        let table = key
            .table
            .as_ref()
            .ok_or_else(|| invalid_request_status("missing adapter counter table"))?;
        require(
            cells.insert((&table.schema, &table.name, row.key)),
            "adapter counter group contains a duplicate cell",
        )?;
    }
    Ok(())
}

fn guard(guard: &proto::Guard, rows: &Rows, budget: &mut AppendBudget) -> Result<(), SubmitError> {
    use proto::guard::Predicate;
    let row = match &guard.predicate {
        Some(Predicate::Unchanged(unchanged)) => {
            range(unchanged.range.as_ref())?;
            None
        }
        Some(Predicate::Absent(absent)) => Some(key(Some(absent), rows, false)?),
        None => return Err(invalid_request_status("missing adapter guard predicate").into()),
    };
    budget.operation(guard, row)
}

fn assert_all(group: &proto::AssertionGroup, rows: &Rows, budget: &mut AppendBudget) -> Result<(), SubmitError> {
    require(
        !group.guards.is_empty(),
        "adapter assertion group must be nonempty",
    )?;
    group.guards.iter().try_for_each(|check| guard(check, rows, budget))
}

fn permit(digest: &[u8]) -> Result<(), Status> {
    require(digest.len() == 32, "adapter permit digest must be 32 bytes")
}

fn row_deadline(edit: &proto::RowDeadlineEdit) -> Result<(), Status> {
    use proto::row_deadline_edit::Edit;
    use rtdb_log::deadline::{row::valid_time, valid_role};

    let address = edit.address.as_ref().ok_or_else(|| invalid_request_status("missing row deadline address"))?;
    table(address.table.as_ref())?;
    require(address.row_key.len() <= 4096 && valid_role(&address.purpose), "invalid row deadline address")?;
    let event = |bytes: &[u8]| uuid::Uuid::from_slice(bytes).is_ok_and(|event| !event.is_nil());
    let valid = match edit.edit.as_ref() {
        Some(Edit::SetAtMicros(at)) => valid_time(*at),
        Some(Edit::Move(movement)) => valid_time(movement.at_micros) && event(&movement.event_id),
        Some(Edit::Cancel(cancel)) => event(&cancel.event_id),
        None => false,
    };
    require(valid, "invalid row deadline edit")
}

fn mutations(mutations: &[proto::Mutation], rows: &Rows, budget: &mut AppendBudget) -> Result<(), SubmitError> {
    use proto::mutation::Op;
    for mutation in mutations {
        let row = match &mutation.op {
            Some(Op::Put(put)) => Some(key(Some(put), rows, true)?),
            Some(Op::Delete(delete)) => Some(key(Some(delete), rows, false)?),
            Some(Op::Add(update)) => Some(add(update, rows)?),
            Some(Op::SaturatingAdd(update)) => {
                let counter_key = update.key.as_ref().ok_or_else(|| invalid_request_status("missing adapter counter key"))?;
                let counter = key(Some(counter_key), rows, false)?;
                require(update.min <= update.max, "adapter counter bounds are reversed")?;
                let crossing = update.crossing.as_ref().map(|crossing| {
                    let put_key = crossing.put.as_ref().ok_or_else(|| invalid_request_status("missing adapter crossing key"))?;
                    let put = key(Some(put_key), rows, true)?;
                    require(
                        put.key != counter.key || put_key.table != counter_key.table,
                        "adapter crossing names the counter key",
                    )?;
                    Ok::<_, Status>(put)
                }).transpose()?;
                budget.operation(mutation, std::iter::once(counter).chain(crossing))?;
                continue;
            }
            Some(Op::RowDeadline(edit)) => {
                row_deadline(edit)?;
                None
            }
            Some(Op::Floor(floor)) => {
                table(floor.table.as_ref())?;
                permit(&floor.permit_digest)?;
                None
            }
            Some(Op::DropTable(drop)) => {
                table(drop.table.as_ref())?;
                permit(&drop.permit_digest)?;
                None
            }
            None => return Err(invalid_request_status("missing adapter mutation").into()),
        };
        budget.operation(mutation, row)?;
    }
    Ok(())
}

#[derive(Debug)]
pub(super) enum SubmitError {
    Malformed(Status),
    EnvelopeExceeded,
}

impl From<Status> for SubmitError {
    fn from(error: Status) -> Self {
        Self::Malformed(error)
    }
}

struct AppendBudget {
    remaining: usize,
}

impl AppendBudget {
    fn operation<'a>(&mut self, message: &impl Message, rows: impl IntoIterator<Item = Row<'a>>) -> Result<(), SubmitError> {
        let row_bytes: usize = rows.into_iter()
            .map(|row| row.key.len() + row.value.map_or(0, <[u8]>::len))
            .sum();
        if message.encoded_len().saturating_add(row_bytes) > APPEND_ENVELOPE.max_bytes_per_operation as usize {
            return Err(SubmitError::EnvelopeExceeded);
        }
        self.remaining = self.remaining.checked_sub(row_bytes).ok_or(SubmitError::EnvelopeExceeded)?;
        Ok(())
    }
}

pub(super) fn submit(request: &proto::SubmitRequest, rows: &Rows, wire_bytes: usize) -> Result<(), SubmitError> {
    use proto::alternative::Condition;

    database(&request.database_id)?;
    retry_key(&request.retry_key)?;
    if let Some(window) = &request.within {
        if let (Some(not_before), Some(before)) = (window.not_before_micros, window.before_micros) {
            require(
                not_before < before,
                "adapter history window requires not_before_micros < before_micros",
            )?;
        }
    }
    let alternative = request.alternative.as_ref();
    let (condition_guards, condition_mutations) = match alternative.and_then(|alt| alt.condition.as_ref()) {
        Some(Condition::Assert(_)) => (1, 0),
        Some(Condition::AssertAll(group)) => (group.guards.len(), 0),
        Some(Condition::Add(_)) => (0, 1),
        Some(Condition::AddGroup(group)) => (0, group.adds.len()),
        None => (0, 0),
    };
    let guard_count = request.guards.len().saturating_add(condition_guards);
    let mutation_count = request.mutations.len()
        .saturating_add(condition_mutations)
        .saturating_add(alternative.map_or(0, |alt| alt.on_false.len()));
    if guard_count > APPEND_ENVELOPE.max_guards as usize
        || mutation_count > APPEND_ENVELOPE.max_mutations as usize
    {
        return Err(SubmitError::EnvelopeExceeded);
    }
    let max_bytes = APPEND_ENVELOPE.max_bytes as usize;
    if wire_bytes > max_bytes {
        return Err(SubmitError::EnvelopeExceeded);
    }
    let remaining = max_bytes.checked_sub(request.encoded_len()).ok_or(SubmitError::EnvelopeExceeded)?;
    let mut budget = AppendBudget { remaining };
    for predicate in &request.guards {
        guard(predicate, rows, &mut budget)?;
    }
    mutations(&request.mutations, rows, &mut budget)?;
    if let Some(alternative) = alternative {
        match &alternative.condition {
            Some(Condition::Assert(predicate)) => guard(predicate, rows, &mut budget)?,
            Some(Condition::Add(update)) => budget.operation(update, Some(add(update, rows)?))?,
            Some(Condition::AddGroup(group)) => add_group(group, rows, &mut budget)?,
            Some(Condition::AssertAll(group)) => assert_all(group, rows, &mut budget)?,
            None => {
                return Err(invalid_request_status(
                    "missing adapter alternative condition",
                ).into());
            }
        }
        mutations(&alternative.on_false, rows, &mut budget)?;
    }
    Ok(())
}

pub(super) fn outcome_cut(cut: Option<&proto::Cut>, database: &[u8]) -> Result<(), Status> {
    if cut.is_none_or(|cut| cut.database_id.as_ref() != database) {
        return Err(internal(
            "adapter outcome has the wrong database",
        ));
    }
    Ok(())
}

pub(super) fn applied(
    applied: &proto::Applied,
    database: &[u8],
) -> Result<(), Status> {
    let cut = applied.cut.as_ref();
    outcome_cut(cut, database)?;
    if applied.batch_digest.len() != 32
        || cut.is_none_or(|cut| cut.position == 0 || cut.time_micros.is_none())
    {
        return Err(internal(
            "adapter commit has invalid frame identity or time",
        ));
    }
    sealed(applied.sealed.as_ref(), cut.map_or(0, |cut| cut.position))
}

/// Seal evidence a backend returns for a cut at `covers`: a genesis that digests to its segment id, and an exact seal of
/// the batch holding the cut (`previous_last < covers <= last`), or a covering seal of a batch end at or above it, or,
/// while the segment holds no batch, a segment that begins above it.
pub(super) fn sealed(sealed: Option<&proto::SealEvidence>, covers: u64) -> Result<(), Status> {
    let Some(sealed) = sealed else { return Ok(()) };
    let invalid = || internal("adapter seal evidence is malformed or does not cover its cut");
    let (genesis, seal) = crate::protocol::seal_evidence::decode(sealed, None).map_err(|_| invalid())?;
    let exact = sealed.kind() == proto::SealKind::Exact;
    let valid = match seal {
        Some(seal) if !seal.span_valid(genesis.base) => false,
        Some(seal) if exact => seal.holds(logkeeper_contract::Lsn(covers)),
        Some(seal) => seal.last.0 >= covers,
        None => !exact && genesis.predecessor_end().0 >= covers,
    };
    match valid {
        true => Ok(()),
        false => Err(invalid()),
    }
}

/// The seal kind a reply carries is the one asked for: an exact seal is never absent, never covering, and always inlines
/// its genesis, so a receipt verifies with nothing else; a reply asked for a covering seal carries no exact one.
pub(super) fn seal_kind(sealed: Option<&proto::SealEvidence>, asked: proto::SealKind) -> Result<(), Status> {
    let valid = match asked {
        proto::SealKind::Exact => sealed.is_some_and(|sealed| sealed.kind() == proto::SealKind::Exact && !sealed.genesis.is_empty()),
        proto::SealKind::Covering => sealed.is_none_or(|sealed| sealed.kind() == proto::SealKind::Covering),
    };
    match valid {
        true => Ok(()),
        false => Err(internal("adapter seal evidence is not of the kind asked for")),
    }
}

pub(super) fn recorded_refusal(cut: &proto::Cut, database: &[u8]) -> Result<(), Status> {
    outcome_cut(Some(cut), database)?;
    if cut.position == 0 || cut.time_micros.is_none() {
        return Err(internal(
            "adapter refusal is missing its recorded position or time",
        ));
    }
    Ok(())
}

pub(super) fn read(request: &proto::ReadRequest) -> Result<(), Status> {
    match &request.database_id {
        Some(bytes) => database(bytes)?,
        None => require(
            request.at.is_none(),
            "exact adapter reads require a database id",
        )?,
    }
    for read in &request.ranges {
        range(read.range.as_ref())?;
    }
    require(
        request.at.is_some() || request.seal_evidence() == proto::SealKind::Covering || request.require_cut_evidence,
        "an exact adapter seal is asked for with the cut evidence",
    )
}

pub(super) fn changes(request: &proto::ChangesRequest) -> Result<(), Status> {
    database(&request.database_id)?;
    table(request.table.as_ref())?;
    require(
        request
            .through
            .is_none_or(|through| request.after <= through),
        "adapter changes cursor is above the requested cut",
    )?;
    require(
        matches!(
            request.projection(),
            proto::ChangeProjection::Full | proto::ChangeProjection::FirstTouch
        ),
        "missing adapter change projection",
    )?;
    for selected in &request.ranges {
        byte_range(&selected.start, selected.end.as_deref())?;
    }
    require(
        request.seal_evidence() == proto::SealKind::Covering || request.require_seal_evidence,
        "an exact adapter seal is asked for with the seal evidence",
    )
}

pub(super) fn pending_row_dues(request: &proto::PendingRowDuesRequest) -> Result<(), Status> {
    database(&request.database_id)?;
    if let Some(range) = &request.range {
        if range.table.is_some() { table(range.table.as_ref())?; }
        byte_range(&range.start, range.end.as_deref())?;
    }
    require_limit(
        request.limit <= 128,
        proto::refusal::LimitKind::PageSize,
        128,
        "invalid pending row due page size",
    )?;
    require(request.continuation.as_ref().is_none_or(|bytes| !bytes.is_empty() && bytes.len() <= 256),
        "invalid pending row due continuation")
}

pub(super) fn sealed_changes(request: &proto::SealedChangesRequest) -> Result<(), Status> {
    database(&request.database_id)?;
    table(request.table.as_ref())?;
    require(
        request
            .through
            .is_none_or(|through| request.after <= through),
        "adapter sealed changes cursor is above the requested cut",
    )?;
    require(
        matches!(
            request.projection(),
            proto::ChangeProjection::Full | proto::ChangeProjection::FirstTouch
        ),
        "missing adapter change projection",
    )?;
    for selected in &request.ranges {
        byte_range(&selected.start, selected.end.as_deref())?;
    }
    Ok(())
}

pub(super) fn handoff(request: &proto::HandoffRequest) -> Result<(), Status> {
    database(&request.database_id)
}

pub(super) fn handoff_cut(cut: Option<&proto::Cut>, database: &[u8]) -> Result<(), Status> {
    outcome_cut(cut, database)?;
    if !cut.is_some_and(valid_read_cut) {
        return Err(internal("invalid adapter handoff cut"));
    }
    Ok(())
}

pub(super) fn read_page(
    page: &proto::ReadPage,
    rows: &Rows,
    range_count: usize,
    keys_only: bool,
) -> Result<(), Status> {
    let row_count = page.pages.iter().try_fold(0usize, |total, range| {
        total.checked_add(range.rows as usize)
    });
    if page.pages.len() != range_count || row_count != Some(rows.len())
        || page.register_version == 0 || page.register_digest.len() != 32
    {
        return Err(internal("invalid adapter read page"));
    }
    if keys_only && (0..rows.len()).any(|index| !key_only(rows, index)) {
        return Err(internal("adapter keys-only read carries a payload"));
    }
    Ok(())
}

pub(super) fn read_provenance(
    cut: &proto::Cut,
    evidence: Option<&proto::ReadCutEvidence>,
    origins: &[proto::RowOrigin],
    rows: usize,
    require_cut: bool,
    require_rows: bool,
) -> Result<(), Status> {
    use proto::read_cut_evidence::Anchor;

    let invalid = || internal("invalid adapter read provenance");
    if !valid_read_cut(cut) {
        return Err(invalid());
    }
    let valid_anchor = match evidence {
        None => !require_cut,
        Some(evidence) => match &evidence.anchor {
            Some(Anchor::Record(record)) => cut.position != 0 && record.frame_digest.len() == 32,
            Some(Anchor::Genesis(_)) => cut.position == 0,
            None => false,
        },
    };
    if !valid_anchor || (require_rows || !origins.is_empty()) && origins.len() != rows {
        return Err(invalid());
    }
    sealed(evidence.and_then(|evidence| evidence.sealed.as_ref()), cut.position)?;
    if origins.iter().any(|origin| {
        let database = origin.database_id.as_ref().unwrap_or(&cut.database_id);
        database.len() != 16
            || origin.position == 0
            || (database == &cut.database_id && origin.position > cut.position)
    }) {
        return Err(invalid());
    }
    Ok(())
}

/// A read's estimate: on its first chunk exactly when asked for, and on a later chunk absent or unchanged.
pub(super) fn read_preparation(
    preparation: Option<&proto::PhysicalReadEstimate>,
    first: Option<&proto::PhysicalReadEstimate>,
    requested: bool,
) -> Result<(), Status> {
    use proto::physical_read_estimate::{Compared, Estimate};

    let invalid = || internal("invalid adapter read preparation");
    let Some(preparation) = preparation else {
        return match first.is_some() || !requested {
            true => Ok(()),
            false => Err(invalid()),
        };
    };
    if !requested || first.is_some_and(|first| first != preparation) {
        return Err(invalid());
    }
    let work = |work: Option<&proto::PhysicalWork>| {
        work.is_some_and(|work| {
            [
                &work.blocks,
                &work.versions,
                &work.object_requests,
                &work.object_bytes,
                &work.local_bytes,
                &work.peer_bytes,
                &work.decoded_bytes,
                &work.retained_bytes,
            ]
            .into_iter()
            .all(|bound| bound.as_ref().is_some_and(|bound| bound.bound.is_some()))
        })
    };
    let valid = match &preparation.estimate {
        Some(Estimate::Unavailable(_)) => true,
        Some(Estimate::Compared(Compared { scan, ordered, memory_bytes, .. })) => {
            work(scan.as_ref()) && work(ordered.as_ref()) && *memory_bytes > 0
        }
        None => false,
    };
    if !valid {
        return Err(invalid());
    }
    Ok(())
}

fn valid_read_cut(cut: &proto::Cut) -> bool {
    cut.database_id.len() == 16 && (cut.position != 0 || cut.time_micros.is_none())
}

pub(super) fn read_refusal(
    reason: &proto::refusal::Reason,
    database: Option<&[u8]>,
) -> Result<(), Status> {
    use proto::refusal::Reason;

    let invalid = || internal("invalid adapter read surviving cut");
    let cut = match reason {
        Reason::LogRegressed(event) => event.head.as_ref().ok_or_else(invalid)?,
        Reason::HistoryTruncated(cut) => cut,
        Reason::CutRetired(retired) => retired.cut.as_ref().ok_or_else(invalid)?,
        Reason::CutUnsealable(unsealable) => unsealable.cut.as_ref().ok_or_else(invalid)?,
        Reason::Undone(undone) => {
            let marker = undone.restored_marker.as_ref().ok_or_else(invalid)?;
            let cap = undone.cap.as_ref().ok_or_else(invalid)?;
            if !valid_read_cut(marker) || !valid_read_cut(cap)
                || marker.position == 0 || cap.position >= marker.position
                || cap.database_id != marker.database_id
                || marker.time_micros != cap.time_micros
                || database.is_some_and(|expected| expected != marker.database_id.as_ref())
            {
                return Err(invalid());
            }
            return Ok(());
        }
        _ => return Ok(()),
    };
    if !valid_read_cut(cut)
        || database.is_some_and(|expected| expected != cut.database_id.as_ref())
    {
        return Err(invalid());
    }
    Ok(())
}

pub(super) fn change_page(
    page: &proto::ChangePage,
    rows: &Rows,
    request: &proto::ChangesRequest,
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter changes page");
    let cut = page.through.as_ref().ok_or_else(invalid)?;
    let through = cut.position;
    let keys_only = request.projection() == proto::ChangeProjection::FirstTouch;
    if page.after != request.after
        || cut.database_id != request.database_id
        || page.admitted_through > page.seen
        || request
            .through
            .is_some_and(|target| page.admitted_through > target)
        || !(page.after..=page.admitted_through).contains(&through)
        || (keys_only && page.groups.len() > 1)
        || (request.limit_groups != 0 && page.groups.len() > request.limit_groups as usize)
        || (page.sealed.is_some() && !request.require_seal_evidence)
    {
        return Err(invalid());
    }
    sealed(page.sealed.as_ref(), through)?;
    if request.require_seal_evidence {
        seal_kind(page.sealed.as_ref(), request.seal_evidence())?;
    }
    change_page_groups(page, rows, request.table.as_ref(), &request.ranges, keys_only, through)
}

pub(super) fn sealed_change_page(
    page: &proto::ChangePage,
    rows: &Rows,
    request: &proto::SealedChangesRequest,
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter changes page");
    let cut = page.through.as_ref().ok_or_else(invalid)?;
    let through = cut.position;
    let keys_only = request.projection() == proto::ChangeProjection::FirstTouch;
    if page.after != request.after
        || cut.database_id != request.database_id
        || page.admitted_through > page.seen
        || request
            .through
            .is_some_and(|target| page.admitted_through > target)
        || !(page.after..=page.admitted_through).contains(&through)
        || (keys_only && page.groups.len() > 1)
        || (request.limit_groups != 0 && page.groups.len() > request.limit_groups as usize)
    {
        return Err(invalid());
    }
    if through > 0 {
        sealed(page.sealed.as_ref(), through)?;
        seal_kind(page.sealed.as_ref(), proto::SealKind::Exact)?;
    } else if page.sealed.is_some() {
        return Err(invalid());
    }
    change_page_groups(page, rows, request.table.as_ref(), &request.ranges, keys_only, through)
}

fn change_page_groups(
    page: &proto::ChangePage,
    rows: &Rows,
    table: Option<&proto::Table>,
    ranges: &[proto::ByteRange],
    keys_only: bool,
    through: u64,
) -> Result<(), Status> {
    use proto::touch::Target;

    let invalid = || internal("invalid adapter changes page");
    let mut previous = page.after;
    let mut row_index = 0;
    for group in &page.groups {
        if group.at <= previous
            || group.at > through
            || (keys_only && group.at != through)
            || group.touches.is_empty()
            || (!keys_only && !group.matched_ranges.is_empty())
            || group
                .matched_ranges
                .iter()
                .any(|&index| index as usize >= ranges.len())
        {
            return Err(invalid());
        }
        previous = group.at;
        for touch in &group.touches {
            let key = match &touch.target {
                Some(Target::Erase(scope)) if scope.table.as_ref() == table => continue,
                Some(Target::Key(key)) if keys_only => key,
                Some(Target::Put(key) | Target::Delete(key) | Target::Counter(key))
                    if !keys_only =>
                {
                    key
                }
                _ => return Err(invalid()),
            };
            if key.row as usize != row_index
                || row_index >= rows.len()
                || key.table.as_ref() != table
                || (keys_only && !key_only(rows, row_index))
            {
                return Err(invalid());
            }
            row_index += 1;
        }
    }
    if row_index != rows.len() {
        return Err(invalid());
    }
    Ok(())
}

fn key_only(rows: &Rows, index: usize) -> bool {
    rows.get(index)
        .is_some_and(|row| row.value.is_none() && row.counter.is_none())
}

pub(super) fn erase(request: &proto::EraseRequest) -> Result<(), Status> {
    use proto::erase_request::Selector;

    database(&request.database_id)?;
    table(request.table.as_ref())?;
    retry_key(&request.retry_key)?;
    permit(&request.permit_digest)?;
    require(
        proto::EraseReach::try_from(request.scope).is_ok(),
        "unknown adapter erase scope",
    )?;
    if let Some(expected) = &request.expected_head {
        require(
            expected.database_id == request.database_id,
            "adapter erase expected_head must name the same database",
        )?;
    }
    match &request.selector {
        Some(Selector::Keys(keys)) => {
            require(
                !keys.keys.is_empty() || !keys.ids.is_empty(),
                "adapter erase requires at least one key",
            )?;
            require(
                keys.ids.iter().all(erase_id),
                "adapter erase id is empty or malformed",
            )
        }
        Some(Selector::Predicate(_)) => Ok(()),
        None => Err(invalid_request_status("missing adapter erase selector")),
    }
}

/// An erase predicate's ranges are a domain refusal, not a framing error.
pub(super) fn erase_predicate(request: &proto::EraseRequest) -> Result<(), proto::refusal::Reason> {
    use proto::erase_request::Selector;

    match &request.selector {
        Some(Selector::Predicate(predicate))
            if predicate.ranges.is_empty()
                || predicate
                    .ranges
                    .iter()
                    .any(|range| byte_range(&range.start, range.end.as_deref()).is_err()) =>
        {
            Err(proto::refusal::Reason::InvalidPredicate(proto::Empty {}))
        }
        _ => Ok(()),
    }
}

fn erase_id(id: &proto::EraseId) -> bool {
    use proto::erase_id::Id;
    match &id.id {
        Some(Id::Uuid(uuid)) => uuid.len() == 16,
        Some(Id::Integer(_) | Id::String(_) | Id::Keyword(_) | Id::Binary(_)) => true,
        None => false,
    }
}

pub(super) fn erase_recorded(recorded: &proto::EraseRecorded, database: &[u8]) -> Result<(), Status> {
    use proto::read_cut_evidence::Anchor;
    outcome_cut(recorded.cut.as_ref(), database)?;
    let anchor = recorded.evidence.as_ref().and_then(|evidence| evidence.anchor.as_ref());
    let valid = match (recorded.cut.as_ref(), anchor) {
        (Some(cut), Some(Anchor::Genesis(_))) => cut.position == 0 && cut.time_micros.is_none() && recorded.resolved == 0,
        (Some(cut), Some(Anchor::Record(record))) => {
            cut.position > 0
                && record.frame_digest.len() == 32
                && cut.time_micros.is_some_and(|admitted| recorded.erase_by_micros >= admitted)
                && recorded.inflight_micros > 0
        }
        _ => false,
    };
    if !valid {
        return Err(internal("adapter erase has an invalid recorded cut, deadline or frame identity"));
    }
    custody_seal(recorded.evidence.as_ref().and_then(|evidence| evidence.sealed.as_ref()), recorded.cut.as_ref().map_or(0, |cut| cut.position))
}

/// The most databases one heads read names.
pub(crate) const MAX_HEADS: usize = 1024;

fn feed_interval(interval: &proto::FeedKeyInterval) -> bool {
    interval.start.len() <= rtdb_log::feed_key::MAX_FEED_KEY
        && interval.end.as_ref().is_none_or(|end| end.len() <= rtdb_log::feed_key::MAX_FEED_KEY && *end > interval.start)
}

pub(super) fn feed_component(name: &str) -> bool {
    !name.is_empty() && !matches!(name, "." | "..")
        && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

pub(super) fn pool_feed_scope(pool: &str, intervals: &[proto::FeedKeyInterval]) -> Result<(), Status> {
    require(feed_component(pool), "adapter pool feed requires a pool name")?;
    require(!intervals.is_empty(), "invalid adapter pool feed intervals")?;
    require_limit(
        intervals.len() <= rtdb_log::feed_key::MAX_FEED_INTERVALS,
        proto::refusal::LimitKind::FeedIntervals,
        rtdb_log::feed_key::MAX_FEED_INTERVALS as u64,
        "invalid adapter pool feed intervals",
    )?;
    let mut seen = BTreeSet::new();
    for interval in intervals {
        require_limit(
            interval.start.len() <= rtdb_log::feed_key::MAX_FEED_KEY
                && interval.end.as_ref().is_none_or(|end| end.len() <= rtdb_log::feed_key::MAX_FEED_KEY),
            proto::refusal::LimitKind::FeedKeyBytes,
            rtdb_log::feed_key::MAX_FEED_KEY as u64,
            "invalid adapter pool feed intervals",
        )?;
        require(
            feed_interval(interval) && seen.insert((&interval.start, &interval.end)),
            "invalid adapter pool feed intervals",
        )?;
    }
    Ok(())
}

pub(super) fn row_selections(selections: &[proto::RowFeedSelection]) -> Result<(), Status> {
    require_limit(
        selections.len() <= rtdb_log::feed_key::MAX_ROW_SELECTIONS,
        proto::refusal::LimitKind::RowSelections,
        rtdb_log::feed_key::MAX_ROW_SELECTIONS as u64,
        "adapter pool watch exceeds max_row_selections",
    )?;
    let mut seen = BTreeSet::new();
    for selection in selections {
        require(
            selection.key_space == proto::RowKeySpace::Data as i32,
            "adapter row selection requires a supported key space",
        )?;
        require_limit(
            selection.prefix.len() <= rtdb_log::feed_key::MAX_ROW_PREFIX,
            proto::refusal::LimitKind::RowPrefixBytes,
            rtdb_log::feed_key::MAX_ROW_PREFIX as u64,
            "adapter row selection prefix is too long",
        )?;
        if let Some(selected_table) = &selection.table {
            table(Some(selected_table))?;
        }
        let key = (
            selection.key_space,
            selection.table.as_ref().map(|t| (&*t.schema, &*t.name)),
            &selection.prefix[..],
        );
        require(seen.insert(key), "adapter pool watch repeats a row selection")?;
    }
    Ok(())
}

pub(super) fn feed_position(request: &proto::FeedPositionRequest) -> Result<(), Status> {
    row_selections(&request.row_selections)?;
    if let Some(database_id) = &request.database_id {
        database(database_id)?;
        require(
            !request.row_selections.is_empty(),
            "adapter feed_position database filter requires row_selections",
        )?;
        if request.intervals.is_empty() {
            require(feed_component(&request.pool), "adapter pool feed requires a pool name")
        } else {
            pool_feed_scope(&request.pool, &request.intervals)
        }
    } else {
        pool_feed_scope(&request.pool, &request.intervals)
    }
}

pub(super) fn seals_after(request: &proto::SealsAfterRequest) -> Result<(), Status> {
    database(&request.database_id)?;
    let through = request.through.as_ref().ok_or_else(|| invalid_request_status("missing seal history cut"))?;
    require(through.database_id == request.database_id, "seal history cut names another database")?;
    use proto::seals_after_request::Start;
    match request.start.as_ref().ok_or_else(|| invalid_request_status("missing seal history anchor"))? {
        Start::After(after) => require(
            !after.genesis.is_empty() && after.segment_id.len() == 16 && after.seal.len() == logkeeper_contract::BATCH_SEAL_BYTES,
            "seal history requires a batch seal with inline genesis"),
        Start::Genesis(genesis) => require(genesis.segment_id.len() == 16 && genesis.chain_base.len() == 32
            && genesis.position <= through.position, "invalid seal history genesis anchor"),
    }
}

pub(super) fn restore_chain_request(request: &proto::RestoreChainRequest) -> Result<(), Status> {
    database(&request.database_id)?;
    require(request.from_marker != Some(0), "restore chain from_marker must be nonzero")
}

pub(super) fn restore_chain_reply(
    request: &proto::RestoreChainRequest, page: &proto::RestoreChainPage,
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter restore chain page");
    seal_evidence::verify_restore_chain_page(&request.database_id, request.from_marker, page)
        .map_err(|_| invalid())?;
    Ok(())
}

fn feed_covers(outer: &proto::FeedKeyInterval, inner: &proto::FeedKeyInterval) -> bool {
    inner.start >= outer.start
        && outer.end.as_ref().is_none_or(|end| inner.end.as_ref().is_some_and(|inner_end| inner_end <= end))
}

fn keeper_vector(vector: &proto::KeeperSourceVector) -> bool {
    let mut previous = None;
    for position in &vector.positions {
        let address = (&position.keeper_id, &position.generation);
        if position.keeper_id.len() != 16 || position.generation.len() != 16 || position.sequence == 0
            || previous.is_some_and(|previous| previous >= address)
        {
            return false;
        }
        previous = Some(address);
    }
    true
}

pub(crate) fn pool_watch_position(pool: &str, position: &proto::PoolWatchPosition) -> Result<(), Status> {
    require(feed_component(&position.cell) && position.pool == pool, "invalid adapter pool watch position scope")?;
    require((1..=rtdb_log::feed_key::MAX_FEED_INTERVALS).contains(&position.intervals.len())
        && position.intervals.iter().all(feed_interval), "invalid adapter pool watch position intervals")?;
    let mut shards = BTreeSet::new();
    for cursor in &position.head_shards {
        require(rtdb_log::head_feed::valid_cursor(&cursor.shard)
            && cursor.sequence <= cursor.through && shards.insert(cursor.shard.as_str())
            && cursor.replay_base.is_none_or(|base| base <= cursor.sequence && rtdb_log::head_feed::valid_shard(&cursor.shard)),
            "invalid adapter pool watch shard cursor")?;
    }
    let mut streams = BTreeSet::new();
    for cursor in &position.keeper_streams {
        let interval = cursor.interval.as_ref().ok_or_else(|| invalid_request_status("missing keeper feed interval"))?;
        let shard = cursor.shard.as_ref().ok_or_else(|| invalid_request_status("missing owner stream shard"))?;
        let selected = position.intervals.iter().any(|selected| {
            interval.end.as_ref().is_none_or(|end| &selected.start < end)
                && selected.end.as_ref().is_none_or(|end| &interval.start < end)
        });
        require(feed_interval(interval) && feed_interval(shard) && feed_covers(shard, interval)
            && selected && cursor.birth != 0
            && cursor.source_vector.as_ref().is_none_or(keeper_vector)
            && cursor.owner_id.len() == 16 && cursor.generation.len() == 16
            && streams.insert((cursor.birth, &shard.start, &shard.end)),
            "invalid adapter pool watch owner cursor")?;
        require(cursor.successors.len() <= 2 && cursor.successors.iter().all(|start| {
            start.birth > cursor.birth && start.owner_id.len() == 16 && start.generation.len() == 16
                && start.shard.as_ref().is_some_and(feed_interval)
        }), "invalid adapter pool watch successor cursor")?;
        match cursor.successors.as_slice() {
            [] => {}
            [next] => require(feed_covers(next.shard.as_ref().expect("checked range"), shard),
                "invalid adapter pool watch merge successor")?,
            [left, right] => {
                let left_range = left.shard.as_ref().expect("checked range");
                let right_range = right.shard.as_ref().expect("checked range");
                require(left.birth == right.birth && left_range.start == shard.start
                    && left_range.end.as_ref() == Some(&right_range.start) && right_range.end == shard.end,
                    "invalid adapter pool watch split successors")?;
            }
            _ => unreachable!("checked count"),
        }

    }
    Ok(())
}

pub(super) fn pool_head_replay(request: &proto::PoolHeadReplayRequest) -> Result<(), Status> {
    let interval = request.interval.as_ref().ok_or_else(|| invalid_request_status("missing head replay interval"))?;
    pool_feed_scope(&request.pool, std::slice::from_ref(interval))?;
    let through = request.through.as_ref().ok_or_else(|| invalid_request_status("missing head replay horizon"))?;
    for position in request.after.iter().chain(std::iter::once(through)) {
        pool_watch_position(&request.pool, position)?;
        require(position.cell == through.cell && position.intervals.as_slice() == std::slice::from_ref(interval)
            && position.keeper_streams.iter().all(|cursor| cursor.interval.as_ref().is_some_and(|part| feed_covers(interval, part)))
            && position.row_selections.is_empty() && position.database_id.is_none()
            && position.row_databases.is_empty() && position.row_snapshot.is_none(),
            "replay requires positions for the exact pool head interval")?;
    }
    if let Some(floor) = &request.keeper_floor {
        let held = request.after.as_ref().and_then(|after| after.keeper_streams.iter().find(|cursor| {
            cursor.birth == floor.birth && cursor.shard == floor.shard && cursor.interval == floor.interval
        }));
        require(floor.interval.as_ref() == Some(interval)
            && floor.owner_id.len() == 16 && floor.generation.len() == 16
            && floor.seq != 0 && floor.successors.is_empty()
            && floor.source_vector.as_ref().is_some_and(|vector| !vector.positions.is_empty() && keeper_vector(vector))
            && held.is_some_and(|cursor| cursor.source_vector.is_some()
                && (cursor.owner_id != floor.owner_id || cursor.generation != floor.generation || cursor.seq < floor.seq)),
            "keeper repair requires the exclusive floor of one held Logkeeper range")?;
    }
    let summary = rtdb_log::head_feed::summary_cursor(&rtdb_log::feed_key::FeedInterval {
        start: interval.start.to_vec(), end: interval.end.as_ref().map(|end| end.to_vec()),
    });
    require(through.head_shards.iter().any(|cursor| cursor.shard == summary)
        && through.head_shards.iter().all(|cursor| cursor.sequence == cursor.through
            && (cursor.shard == summary || cursor.replay_base.is_some())),
        "head replay through must be a sampled horizon")
}

pub(super) fn pool_watch(request: &proto::PoolWatchRequest) -> Result<(), Status> {
    row_selections(&request.row_selections)?;
    if let Some(database_id) = &request.database_id {
        database(database_id)?;
        require(
            !request.row_selections.is_empty(),
            "adapter pool watch database filter requires row_selections",
        )?;
        if request.intervals.is_empty() {
            require(feed_component(&request.pool), "adapter pool feed requires a pool name")?;
        } else {
            pool_feed_scope(&request.pool, &request.intervals)?;
        }
    } else {
        pool_feed_scope(&request.pool, &request.intervals)?;
    }
    if let Some(position) = &request.position {
        pool_watch_position(&request.pool, position)?;
        require(!request.row_selections.is_empty() || position.keeper_streams.iter().all(|cursor| cursor.source_vector.is_some()),
            "adapter pool watch requires source positions on held keeper ranges")?;
        row_selections(&position.row_selections)?;
        if let Some(database_id) = &position.database_id {
            database(database_id)?;
        }
        require(
            position.row_selections == request.row_selections && position.database_id == request.database_id,
            "adapter pool watch cursor does not bind the requested row selection",
        )?;
        let mut row_dbs = BTreeSet::new();
        for cursor in &position.row_databases {
            database(&cursor.database_id)?;
            require(row_dbs.insert(&cursor.database_id), "adapter pool watch repeats a row database cursor")?;
        }
        if let Some(snapshot) = &position.row_snapshot {
            require(!request.row_selections.is_empty(), "row snapshot cursor requires row_selections")?;
            database(&snapshot.database_id)?;
            table(snapshot.table.as_ref())?;
        }
    }
    let mut ids = BTreeSet::new();
    for cursor in &request.databases {
        database(&cursor.database_id)?;
        require(ids.insert(&cursor.database_id), "adapter pool watch repeats a database cursor")?;
        require(cursor.head.is_some() || cursor.last.is_some(), "adapter pool watch database cursor has no evidence")?;
        if let Some(last) = &cursor.last {
            require(last.segment_id.len() == 16 && !last.genesis.is_empty() && last.seal.len() == logkeeper_contract::BATCH_SEAL_BYTES,
                "adapter pool watch requires the cursor seal and inline genesis")?;
        }
    }
    Ok(())
}

pub(super) fn heads(request: &proto::HeadsRequest) -> Result<(), Status> {
    require_limit(
        request.databases.len() <= MAX_HEADS,
        proto::refusal::LimitKind::BatchSize,
        MAX_HEADS as u64,
        "an adapter heads read names at most 1024 databases",
    )?;
    let mut named = BTreeSet::new();
    for query in &request.databases {
        database(&query.database_id)?;
        require(named.insert(query.database_id.as_ref()), "an adapter heads read names each database once")?;
    }
    Ok(())
}

pub(super) fn logical_census_request(request: &proto::LogicalCensusRequest) -> Result<(), Status> {
    require(!request.databases.is_empty(), "a logical census names 1 to 1024 databases")?;
    require_limit(
        request.databases.len() <= MAX_HEADS,
        proto::refusal::LimitKind::BatchSize,
        MAX_HEADS as u64,
        "a logical census names 1 to 1024 databases",
    )?;
    let mut ids = BTreeSet::new();
    for query in &request.databases {
        database(&query.database_id)?;
        require(query.expected_head_version != 0, "a logical census names a positive head version")?;
        require(ids.insert(query.database_id.as_ref()), "a logical census names each database once")?;
    }
    Ok(())
}

pub(super) fn logical_census_batch_reply(
    request: &proto::LogicalCensusRequest, entries: &[proto::LogicalCensusEntry],
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter logical census batch");
    if entries.len() != request.databases.len() { return Err(invalid()); }
    for (query, entry) in request.databases.iter().zip(entries) {
        if entry.database_id != query.database_id { return Err(invalid()); }
        logical_census_reply(query, entry.outcome.as_ref().ok_or_else(invalid)?)?;
    }
    Ok(())
}

pub(super) fn logical_census_reply(
    request: &proto::LogicalCensusQuery, outcome: &proto::logical_census_entry::Outcome,
) -> Result<(), Status> {
    use proto::{logical_census::Contents, logical_census_entry::Outcome};
    let invalid = || internal("invalid adapter logical census");
    let identity = |version, digest: &[u8]| version != 0 && digest.len() == 32;
    let valid_totals = |totals: &proto::CensusTotals| {
        totals.live_keys_moment.len() == 16
            && totals.logical_key_bytes_moment.len() == 16
            && totals.logical_value_bytes_moment.len() == 16
            && totals.index_bytes_moment.len() == 16
    };
    match outcome {
        Outcome::HeadChanged(changed) if changed.current_head_version > 0
            && changed.current_head_version != request.expected_head_version
            && identity(changed.register_version, &changed.register_digest) => {
            outcome_cut(changed.current_cut.as_ref(), &request.database_id)?;
            if !changed.current_cut.as_ref().is_some_and(valid_read_cut) { return Err(invalid()); }
            if let Some(held) = &changed.held {
                let scope = serving_scope_reply(held.scope.as_ref(), &request.database_id)?;
                if scope.writer_epoch == 0 || retry_key(&held.retry_key).is_err() { return Err(invalid()); }
            }
            Ok(())
        }
        Outcome::Census(census) if census.head_version == request.expected_head_version
            && identity(census.register_version, &census.register_digest) => {
            outcome_cut(census.cut.as_ref(), &request.database_id)?;
            if !census.cut.as_ref().is_some_and(valid_read_cut) { return Err(invalid()); }
            match census.contents.as_ref() {
                Some(Contents::Unknown(reason)) if *reason == i32::from(proto::CensusUnknown::WriterQuarantined) => Ok(()),
                Some(Contents::Groups(groups)) if groups.ungrouped.as_ref().is_some_and(valid_totals)
                    && groups.groups.len() + groups.counters.len() <= rtdb_format::census::MAX_CENSUS_ENTRIES
                    && groups.groups.iter().all(|group| !group.name.is_empty() && group.totals.as_ref().is_some_and(valid_totals))
                    && groups.groups.windows(2).all(|pair| pair[0].name < pair[1].name)
                    && groups.counters.iter().all(|counter| !counter.name.is_empty()
                        && counter.moment.len() == 16
                        && groups.groups.binary_search_by(|group| group.name.cmp(&counter.name)).is_err())
                    && groups.counters.windows(2).all(|pair| pair[0].name < pair[1].name) => Ok(()),
                _ => Err(invalid()),
            }
        }
        Outcome::Refusal(refusal)
            if refusal.reason.is_some()
                && refusal.recorded_cut.is_none()
                && refusal.effect() != proto::refusal::Effect::Unspecified => Ok(()),
        _ => Err(invalid()),
    }
}

pub(super) fn footprint_request(request: &proto::RetainedFootprintRequest) -> Result<(), Status> {
    require_limit(
        request.databases.len() <= MAX_HEADS,
        proto::refusal::LimitKind::BatchSize,
        MAX_HEADS as u64,
        "a retained footprint read names at most 1024 databases",
    )?;
    let mut ids = BTreeSet::new();
    for query in &request.databases {
        require(ids.insert(query.database_id.as_ref()), "a retained footprint read names each database once")?;
    }
    Ok(())
}

pub(super) fn footprint_reply(
    request: &proto::RetainedFootprintRequest, databases: &[proto::RetainedFootprintEntry],
) -> Result<(), Status> {
    use proto::{retained_footprint::BoundReason, retained_footprint_entry::Outcome, work_bound::Bound};

    let invalid = || internal("invalid adapter retained footprint");
    if databases.len() != request.databases.len() { return Err(invalid()); }
    for (query, entry) in request.databases.iter().zip(databases) {
        if query.database_id != entry.database_id { return Err(invalid()); }
        match entry.outcome.as_ref() {
            Some(Outcome::Refusal(refusal))
                if refusal.reason.is_some()
                    && refusal.recorded_cut.is_none()
                    && refusal.effect() != proto::refusal::Effect::Unspecified => {}
            Some(Outcome::Footprint(footprint)) => {
                let cut = |cut: Option<&proto::Cut>| cut.is_some_and(|cut| cut.database_id == entry.database_id);
                let bound = footprint.retained_bytes.as_ref().and_then(|bound| bound.bound.as_ref()).ok_or_else(invalid)?;
                let reason = BoundReason::try_from(footprint.bound_reason).map_err(|_| invalid())?;
                if entry.database_id.len() != 16 || footprint.head_version == 0
                    || !cut(footprint.cut.as_ref()) || !cut(footprint.restorable_floor.as_ref())
                    || matches!(bound, Bound::Exact(_)) != (reason == BoundReason::Unspecified)
                {
                    return Err(invalid());
                }
            }
            _ => return Err(invalid()),
        }
    }
    Ok(())
}

pub(super) fn head_evidence(request: &proto::HeadsRequest, heads: &[proto::HeadEvidence]) -> Result<(), Status> {
    use proto::head_evidence::Head;
    use crate::protocol::seal_evidence::{decode, parked_fence, verify_parked_exact};

    let invalid = || internal("invalid adapter head evidence");
    if heads.len() != request.databases.len() { return Err(invalid()); }
    for (query, evidence) in request.databases.iter().zip(heads) {
        if evidence.database_id != query.database_id { return Err(invalid()); }
        if let Some(Head::Refusal(refused)) = &evidence.head {
            if evidence.version != 0 || evidence.scope.is_some() || evidence.cut.is_some() || evidence.frame_digest.is_some()
                || evidence.restorable_floor.is_some() || evidence.birth.is_some() || evidence.last_restore.is_some()
                || refused.reason.is_none()
                || refused.effect() == proto::refusal::Effect::Unspecified
            { return Err(invalid()); }
            continue;
        }
        let cut = evidence.cut.as_ref().filter(|cut| cut.database_id == query.database_id).ok_or_else(invalid)?;
        let floor = evidence.restorable_floor.as_ref().ok_or_else(invalid)?;
        let scope = serving_scope_reply(evidence.scope.as_ref(), &query.database_id)?;
        let placed = evidence.scope.as_ref().expect("validated scope");
        if scope.writer_epoch == 0 || scope.writer_epoch > evidence.version
            || evidence.frame_digest.as_ref().is_some_and(|digest| digest.len() != 32 || cut.position == 0)
        { return Err(invalid()); }
        if let Some(birth) = &evidence.birth {
            head_birth(&query.database_id, placed, evidence.version, floor, birth)?;
        }
        match &evidence.head {
            Some(Head::Awake(awake)) => {
                let (genesis, seal) = awake.sealed.as_ref().and_then(|sealed| decode(sealed, None).ok()).ok_or_else(invalid)?;
                if seal.is_some() || genesis.predecessor_end().0 != cut.position
                    || genesis.db.db.0.to_be_bytes().as_slice() != query.database_id.as_ref()
                { return Err(invalid()); }
                restorable_floor(cut, floor, Some(&genesis))?;
                if let Some(last_restore) = &evidence.last_restore {
                    head_last_restore(&query.database_id, placed, cut, last_restore, Some(&genesis))?;
                }
            }
            Some(Head::Parked(parked)) => {
                if parked.chain.len() != 32 || parked.through != cut.position {
                    return Err(invalid());
                }
                restorable_floor(cut, floor, None)?;
                if let Some(last_restore) = &evidence.last_restore {
                    head_last_restore(&query.database_id, placed, cut, last_restore, None)?;
                }
                match &parked.evidence {
                    Some(proto::parked_head::Evidence::Exact(_)) => { verify_parked_exact(evidence).map_err(|_| invalid())?; }
                    Some(proto::parked_head::Evidence::FenceBacked(_)) => { parked_fence(evidence).map_err(|_| invalid())?; }
                    None => {}
                }
            }
            _ => return Err(invalid()),
        }
    }
    Ok(())
}

fn head_birth(
    database_id: &[u8], scope: &proto::ServingScope, version: u64, floor: &proto::RestorableFloor, birth: &proto::BirthEvidence,
) -> Result<(), Status> {
    use proto::restorable_floor::Evidence;
    let invalid = || internal("invalid adapter head birth evidence");
    let (header, genesis) = seal_evidence::verify_birth(birth).map_err(|_| invalid())?;
    if header.database().as_bytes().as_slice() != database_id || genesis.db.cell.as_str() != scope.cell.as_str() {
        return Err(invalid());
    }
    match header {
        rtdb_log::frame_header::FrameBirth::Created(created) => {
            if created.writer_epoch > version || matches!(floor.evidence, Some(Evidence::ForkBirth(_))) {
                return Err(invalid());
            }
            if let Some(Evidence::Genesis(start)) = &floor.evidence
                && !start.segment_id.is_empty()
                && start.segment_id.as_ref() != genesis.id().0.to_be_bytes().as_slice()
            {
                return Err(invalid());
            }
        }
        rtdb_log::frame_header::FrameBirth::Forked(fork) => {
            if matches!(floor.evidence, Some(Evidence::Genesis(_))) {
                return Err(invalid());
            }
            if let Some(Evidence::ForkBirth(floor_fork)) = &floor.evidence {
                let floor_birth = seal_evidence::verify_fork_birth(floor_fork).map_err(|_| invalid())?;
                if floor_birth != fork {
                    return Err(invalid());
                }
            }
        }
    }
    Ok(())
}

fn head_last_restore(
    database_id: &[u8], scope: &proto::ServingScope, cut: &proto::Cut,
    last_restore: &proto::LastRestoreEvidence, awake: Option<&logkeeper_contract::SegmentGenesis>,
) -> Result<(), Status> {
    let invalid = || internal("invalid adapter head last_restore evidence");
    let marker = last_restore.marker.as_ref()
        .filter(|marker| marker.database_id.as_ref() == database_id && marker.position > 0)
        .ok_or_else(invalid)?;
    let cap = last_restore.cap.as_ref()
        .filter(|cap| cap.database_id.as_ref() == database_id && cap.position < marker.position)
        .ok_or_else(invalid)?;
    if (cap.position == 0 && cap.time_micros.is_some()) || marker.time_micros != cap.time_micros {
        return Err(invalid());
    }
    let exact = last_restore.sealed.as_ref().ok_or_else(invalid)?;
    let frame = last_restore.frame.as_ref().ok_or_else(invalid)?;
    let opening = last_restore.opening.as_ref().ok_or_else(invalid)?;
    let (fields, genesis) = seal_evidence::verify_restored_opening(database_id, exact, frame, opening)
        .map_err(|_| invalid())?;
    if fields.marker_position != marker.position
        || fields.cap_position != cap.position
        || fields.cap_time_micros != cap.time_micros
        || genesis.db.cell.as_str() != scope.cell.as_str()
        || (marker.position > cut.position && awake != Some(&genesis))
    {
        return Err(invalid());
    }
    Ok(())
}

fn restorable_floor(
    cut: &proto::Cut, floor: &proto::RestorableFloor, awake: Option<&logkeeper_contract::SegmentGenesis>,
) -> Result<(), Status> {
    use crate::protocol::seal_evidence::decode;
    let invalid = || internal("invalid adapter restorable floor");
    let start = floor.cut.as_ref().filter(|start| start.database_id == cut.database_id)
        .ok_or_else(invalid)?;
    use proto::restorable_floor::Evidence;
    match &floor.evidence {
        Some(Evidence::Exact(exact)) if start.position > 0 && exact.kind == proto::SealKind::Exact as i32 => {
            let (genesis, batch) = decode(exact, None).map_err(|_| invalid())?;
            let batch = batch.as_ref().and_then(|batch| VerifiedSeal::verify(&genesis, batch).ok()).ok_or_else(invalid)?;
            if genesis.db.db.0.to_be_bytes().as_slice() != cut.database_id.as_ref()
                || !batch.holds(logkeeper_contract::Lsn(start.position))
                || (start.position > cut.position && awake != Some(&genesis))
            { return Err(invalid()); }
        }
        Some(Evidence::Genesis(genesis)) if start.position == 0 && start.time_micros.is_none() && genesis.position == 0 => {
            match <[u8; 16]>::try_from(genesis.segment_id.as_ref()) {
                Ok(id) if genesis.chain_base.as_ref() == logkeeper_contract::chain_base(
                    logkeeper_contract::SegmentId(u128::from_be_bytes(id))).as_slice() => {}
                Err(_) if awake.is_none() && cut.position == 0 && genesis.segment_id.is_empty() && genesis.chain_base.is_empty() => {}
                _ => return Err(invalid()),
            }
        }
        Some(Evidence::ForkBirth(proof)) => {
            if !fork_birth_proves(start, proof) || start.position > cut.position {
                return Err(invalid());
            }
        }
        Some(Evidence::DeclaredLoss(loss)) => {
            if !declared_loss_proves(start, loss) || start.position > cut.position {
                return Err(invalid());
            }
        }
        _ => return Err(invalid()),
    }
    Ok(())
}

fn fork_birth_proves(cut: &proto::Cut, proof: &proto::ForkBirthEvidence) -> bool {
    crate::protocol::seal_evidence::verify_fork_birth(proof).is_ok_and(|birth| {
        let birth = birth.cut;
        birth.child.as_bytes().as_slice() == cut.database_id.as_ref() && birth.parent != birth.child
            && birth.position == cut.position && birth.time_micros == cut.time_micros
    })
}

fn declared_loss_proves(cut: &proto::Cut, proof: &proto::DeclaredLossFloor) -> bool {
    let Some(prefix) = &proof.surviving_prefix else { return false };
    let Ok(predecessor) = prefix.database_id.as_ref().try_into() else { return false };
    let proof = rtdb_log::applied_cut::DeclaredLossBasis { predecessor, basis: proof.basis.to_vec() };
    prefix.database_id != cut.database_id && prefix.position == cut.position
        && prefix.time_micros == cut.time_micros && proof.covers(cut.position)
}

pub(super) fn create(request: &proto::CreateRequest) -> Result<(), Status> {
    reserved_uuid(&request.database_id)?;
    require_limit(
        request.feed_key.len() <= rtdb_log::feed_key::MAX_FEED_KEY,
        proto::refusal::LimitKind::FeedKeyBytes,
        rtdb_log::feed_key::MAX_FEED_KEY as u64,
        "adapter feed key is too long",
    )?;
    reserved_uuid(&request.history_id)?;
    crate::lifecycle::census_register(request.census_register.as_ref())
        .map_err(|error| invalid_request_status(error.to_string()))?;
    require(!request.name.is_empty(), "adapter create requires a name")?;
    require(
        request.source.as_ref().is_none_or(|source| !source.kind.is_empty() && !source.credential.is_empty()),
        "adapter create's source names a kind and its credential",
    )?;
    retry_key(&request.retry_key)
}

pub(super) fn created(created: &proto::Created, request: &proto::CreateRequest) -> Result<(), Status> {
    if created.database_id != request.database_id || created.history_id != request.history_id {
        return Err(internal("adapter create answered another database or history"));
    }
    let scope_ref = serving_scope_reply(created.scope.as_ref(), &request.database_id)?;
    let scope = created.scope.as_ref().expect("validated scope");
    let Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(evidence)) }) = &created.birth else {
        return Err(internal("adapter create omitted the sealed birth evidence"));
    };
    let (birth, genesis) = seal_evidence::verify_created_birth(evidence)
        .map_err(|_| internal("adapter create has invalid birth evidence"))?;
    let expected_feed_key = rtdb_log::feed_key::at_birth(&request.feed_key, birth.database);
    if birth.database.as_bytes().as_slice() != request.database_id.as_ref()
        || birth.history.as_bytes().as_slice() != request.history_id.as_ref()
        || birth.writer_epoch == 0
        || birth.writer_epoch > scope_ref.writer_epoch
        || genesis.db.cell.as_str() != scope.cell.as_str()
        || genesis.db.pool.as_str() != scope.pool.as_str()
        || genesis.feed_key.as_bytes() != expected_feed_key.as_slice()
    {
        return Err(internal("adapter create birth evidence names another decision"));
    }
    Ok(())
}

pub(super) fn drop_database(request: &proto::DropRequest) -> Result<(), Status> {
    scope(request.scope.as_ref())?;
    require_limit(
        request.caller_label.len() <= rtdb_store::directory::registers::dropped::MAX_DROP_CALLER_LABEL_BYTES,
        proto::refusal::LimitKind::CallerLabelBytes,
        rtdb_store::directory::registers::dropped::MAX_DROP_CALLER_LABEL_BYTES as u64,
        "drop caller label exceeds 256 bytes",
    )?;
    retry_key(&request.retry_key)
}

#[cfg(test)]
#[test]
fn legacy_drop_without_a_scope_is_refused() {
    use prost::Message as _;

    let mut legacy = vec![0x0a, 16];
    legacy.extend_from_slice(&[1; 16]);
    legacy.extend_from_slice(&[0x12, 16]);
    legacy.extend_from_slice(&[2; 16]);
    let request = proto::DropRequest::decode(legacy.as_slice()).unwrap();
    assert_eq!(drop_database(&request).unwrap_err().code(), tonic::Code::InvalidArgument);
}

pub(super) fn seal_terminal(request: &proto::SealTerminalRequest) -> Result<(), Status> {
    use proto::seal_terminal_request::Cause;
    database(&request.database_id)?;
    retry_key(&request.retry_key)?;
    require(request.capture_digest.len() == 32, "adapter seal_terminal requires a 32-byte capture digest")?;
    require(request.retain_for.is_some(), "adapter seal_terminal requires a retention duration in seconds")?;
    let cut = request.expected_head.as_ref().filter(|cut| cut.database_id == request.database_id)
        .ok_or_else(|| invalid_request_status("adapter seal_terminal requires the expected head of the same database"))?;
    match &request.cause {
        Some(Cause::SuccessorDatabaseId(successor)) => {
            database(successor)?;
            require(&request.database_id != successor, "adapter seal_terminal names the database as its own successor")
        }
        Some(Cause::Split(split)) => {
            require(cut.position > 0 && cut.time_micros.is_some(), "adapter split requires a positive cut and its recorded time")?;
            if let Some(source) = &split.source {
                reserved_uuid(&source.database_id)?;
                require(source.position > 0 && source.time_micros.is_some(), "adapter split source requires a positive cut and its recorded time")?;
            }
            let min_children = if split.source.is_some() { 1 } else { 2 };
            require(split.children.len() >= min_children, "adapter split has an invalid number of children")?;
            require_limit(
                split.children.len() <= logkeeper_contract::MAX_SPLIT_SUCCESSORS,
                proto::refusal::LimitKind::SplitChildren,
                logkeeper_contract::MAX_SPLIT_SUCCESSORS as u64,
                "adapter split has an invalid number of children",
            )?;
            let mut ids = std::collections::BTreeSet::new();
            for child in &split.children {
                reserved_uuid(&child.database_id)?;
                require(child.database_id != request.database_id && ids.insert(&child.database_id),
                    "adapter split requires distinct child databases")?;
                require(child.filter_digest.len() == 32, "adapter split child requires a 32-byte filter digest")?;
            }
            Ok(())
        }
        None => Err(invalid_request_status("adapter seal_terminal requires a cause")),
    }
}

/// A seal answers the decision asked for, with Exact or FenceBacked evidence at a positive cut.
pub(super) fn terminal_sealed(sealed: &proto::TerminalSealed, asked: &proto::SealTerminalRequest) -> Result<(), Status> {
    if sealed.database_id != asked.database_id || sealed.cause != asked.cause.as_ref().map(proto::terminal_sealed::Cause::from)
        || sealed.capture_digest != asked.capture_digest || sealed.r#final != asked.expected_head
        || sealed.retain_for.is_none() || sealed.retain_for != asked.retain_for
    {
        return Err(internal("adapter seal_terminal answered another decision"));
    }
    use proto::terminal_sealed::Evidence;
    let at = sealed.r#final.as_ref().ok_or_else(|| internal("adapter terminal decision has no cut"))?.position;
    let fence_context = sealed.writer_epoch.is_some() || !sealed.fenced_chain.is_empty();
    match &sealed.evidence {
        Some(Evidence::Exact(evidence)) if !fence_context => {
            if matches!(asked.cause, Some(proto::seal_terminal_request::Cause::Split(_))) {
                let (genesis, _) = crate::protocol::seal_evidence::decode(evidence, None)
                    .map_err(|_| internal("adapter split receipt has invalid Exact evidence"))?;
                if sealed.database_id.as_ref() != genesis.db.db.0.to_be_bytes() {
                    return Err(internal("adapter split receipt carries evidence of another database"));
                }
            }
            custody_seal(Some(evidence), at)
        }
        Some(Evidence::FenceBacked(_)) => crate::protocol::seal_evidence::terminal_fence(sealed).map(|_| ())
            .map_err(|_| internal("adapter terminal decision has mismatched fence evidence")),
        None if at == 0 && !fence_context => Ok(()),
        _ => Err(internal("adapter terminal decision has inconsistent cut evidence")),
    }
}

fn custody_seal(sealed: Option<&proto::SealEvidence>, at: u64) -> Result<(), Status> {
    let Some(sealed) = sealed else { return Ok(()) };
    seal_kind(Some(sealed), proto::SealKind::Exact)?;
    let invalid = || internal("adapter receipt seal is not an exact seal of its cut");
    let (genesis, seal) = crate::protocol::seal_evidence::decode(sealed, None).map_err(|_| invalid())?;
    let seal = seal.ok_or_else(invalid)?;
    let verified = VerifiedSeal::verify(&genesis, &seal).map_err(|_| invalid())?;
    if !verified.holds(Lsn(at)) {
        return Err(invalid());
    }
    Ok(())
}

fn reserved_uuid(bytes: &[u8]) -> Result<(), Status> {
    database(bytes)?;
    require(bytes.iter().any(|byte| *byte != 0), "adapter provisioning requires nonzero UUIDs")
}

pub(super) fn fork(request: &proto::ForkRequest) -> Result<(), Status> {
    reserved_uuid(&request.child_database_id)?;
    require_limit(
        request.feed_key.len() <= rtdb_log::feed_key::MAX_FEED_KEY,
        proto::refusal::LimitKind::FeedKeyBytes,
        rtdb_log::feed_key::MAX_FEED_KEY as u64,
        "adapter feed key is too long",
    )?;
    retry_key(&request.retry_key)?;
    let cut = request.parent_cut.as_ref().ok_or_else(|| invalid_request_status("adapter fork requires a parent cut"))?;
    database(&cut.database_id)?;
    require(cut.database_id != request.child_database_id, "adapter fork requires a distinct child")?;
    require(request.parent_seal.is_some() && cut.time_micros.is_some(), "adapter fork requires an exact cut and its writer seal")?;
    if !request.key_ranges.is_empty() {
        let ranges = request.key_ranges.iter().map(|range| rtdb_value::lineage::ForkKeyRange {
            start: range.start.to_vec(),
            end: range.end.as_ref().map(|end| end.to_vec()),
        }).collect();
        rtdb_value::lineage::ForkFilter::new(ranges)
            .map_err(|error| invalid_request_status(error.message.unwrap_or_default()))?;
    }
    custody_seal(request.parent_seal.as_ref(), cut.position)
        .map_err(|_| invalid_request_status("adapter fork requires an Exact seal with inline genesis"))
}

pub(super) fn forked(forked: &proto::Forked, request: &proto::ForkRequest) -> Result<(), Status> {
    serving_scope_reply(forked.scope.as_ref(), &request.child_database_id)?;
    if forked.database_id != request.child_database_id || forked.at != request.parent_cut || forked.sealed.is_none()
    {
        return Err(internal("adapter fork answered another decision or omitted its seal"));
    }
    let cut = request.parent_cut.as_ref().ok_or_else(|| internal("adapter fork omitted the parent cut"))?;
    custody_seal(forked.sealed.as_ref(), cut.position)?;
    let evidence = forked.birth.as_ref().ok_or_else(|| internal("adapter fork omitted the sealed child birth"))?;
    let birth = seal_evidence::verify_fork_birth(evidence).map_err(|_| internal("adapter fork has invalid birth evidence"))?;
    if birth.cut.child.as_bytes().as_slice() != request.child_database_id.as_ref()
        || birth.cut.parent.as_bytes().as_slice() != cut.database_id.as_ref() || birth.cut.position != cut.position
        || birth.cut.time_micros != cut.time_micros || birth.filter_digest.is_some() != !request.key_ranges.is_empty()
    {
        return Err(internal("adapter fork birth evidence names another decision"));
    }
    Ok(())
}

pub(super) fn attach(request: &proto::AttachRequest) -> Result<(), Status> {
    reserved_uuid(&request.child_database_id)?;
    retry_key(&request.fork_retry_key)?;
    require(!request.name.is_empty(), "adapter attach requires a route name")
}

pub(super) fn attached(attached: &proto::Created, request: &proto::AttachRequest) -> Result<(), Status> {
    if attached.database_id != request.child_database_id {
        return Err(internal("adapter attach answered another child"));
    }
    serving_scope_reply(attached.scope.as_ref(), &request.child_database_id)?;
    let scope = attached.scope.as_ref().expect("validated scope");
    let Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Forked(evidence)) }) = &attached.birth else {
        return Err(internal("adapter attach omitted the sealed child birth"));
    };
    let (birth, genesis) = seal_evidence::verify_fork_birth_with_genesis(evidence)
        .map_err(|_| internal("adapter attach has invalid birth evidence"))?;
    if birth.cut.child.as_bytes().as_slice() != request.child_database_id.as_ref()
        || genesis.db.cell.as_str() != scope.cell.as_str()
    {
        return Err(internal("adapter attach birth evidence names another decision"));
    }
    Ok(())
}

pub(super) fn serving_scope_request(request: &proto::ServingScopeRequest) -> Result<(), Status> {
    database(&request.database_id)
}

pub(super) fn serving_scope_reply<'a>(scope: Option<&'a proto::ServingScope>, database: &[u8]) -> Result<&'a proto::ScopeRef, Status> {
    scope.filter(|scope| !scope.pool.is_empty() && !scope.cell.is_empty())
        .and_then(|scope| scope.r#ref.as_ref())
        .filter(|reference| reference.database_id.as_ref() == database)
        .ok_or_else(|| internal("adapter reply omitted the database's serving scope"))
}

pub(super) fn matching_scope(answer: Option<&proto::ServingScope>, asked: Option<&proto::ScopeRef>) -> Result<(), Status> {
    let asked = asked.ok_or_else(|| internal("adapter request omitted its scope reference"))?;
    let actual = serving_scope_reply(answer, &asked.database_id)?;
    if actual != asked { return Err(internal("adapter reply names another scope reference")); }
    Ok(())
}

pub(super) fn restore(request: &proto::RestoreRequest) -> Result<(), Status> {
    let scope = scope(request.scope.as_ref())?;
    let cut = request.to.as_ref().ok_or_else(|| invalid_request_status("adapter restore requires an exact cut"))?;
    require(cut.database_id == scope.database_id, "adapter restore's cut must name the scoped database")?;
    retry_key(&request.retry_key)?;
    require(
        request.keep_undone.as_ref().is_none_or(|keep| !keep.keep_as.is_empty()),
        "adapter restore keeps the undone head under a name",
    )
}

fn scope(scope: Option<&proto::ScopeRef>) -> Result<&proto::ScopeRef, Status> {
    let scope = scope.ok_or_else(|| invalid_request_status("adapter request must name its serving scope"))?;
    database(&scope.database_id)?;
    require(scope.writer_epoch > 0, "adapter scope reference requires an installed writer epoch")?;
    Ok(scope)
}

pub(super) fn suspend(request: &proto::SuspendRequest) -> Result<(), Status> {
    scope(request.scope.as_ref())?;
    retry_key(&request.retry_key)
}

pub(super) fn read_suspension(request: &proto::ReadSuspensionRequest) -> Result<(), Status> {
    scope(request.scope.as_ref()).map(drop)
}

pub(super) fn resume(request: &proto::ResumeRequest) -> Result<(), Status> {
    let scope = scope(request.scope.as_ref())?;
    retry_key(&request.retry_key)?;
    require(
        request.expected_head.as_ref().is_some_and(|cut| cut.database_id == scope.database_id),
        "adapter resume requires the expected head of the same database",
    )
}

/// A receipt answers the scope asked, under the retry key asked when one was, and fixes its fence cut in the scope's
/// database with an exact seal that verifies with nothing else: its genesis inlined, signed under that genesis's segment
/// key, of the batch holding the cut. Only a fence at position zero, which no batch holds, carries none.
pub(super) fn suspension_receipt(
    receipt: &proto::SuspensionReceipt, asked: Option<&proto::ScopeRef>, retry_key: Option<&[u8]>,
) -> Result<(), Status> {
    matching_scope(receipt.scope.as_ref(), asked)?;
    if retry_key.is_some_and(|key| key != &receipt.retry_key[..]) {
        return Err(internal("adapter suspend answered another scope or retry key"));
    }
    let database: &[u8] = asked.map_or(&[], |scope| &scope.database_id[..]);
    outcome_cut(receipt.fence_cut.as_ref(), database)?;
    if receipt.fence_head_version == 0 || asked.is_some_and(|scope| receipt.fence_head_version < scope.writer_epoch) {
        return Err(internal("adapter suspension receipt has no matching fence head version"));
    }
    let fence = receipt.fence_cut.as_ref().map_or(0, |cut| cut.position);
    standalone_seal(receipt.sealed.as_ref(), fence)
}

/// A resumption answers the suspension of the scope asked, under the retry key asked, with a successor epoch above the
/// suspended one at a head at or after the fence cut, sealed exactly as the fence is.
pub(super) fn resumption_receipt(receipt: &proto::ResumptionReceipt, asked: &proto::ResumeRequest) -> Result<(), Status> {
    let suspension = receipt.suspension.as_ref().ok_or_else(|| internal("adapter resume names no suspension"))?;
    suspension_receipt(suspension, asked.scope.as_ref(), None)?;
    let scope = scope(asked.scope.as_ref())?;
    let successor = serving_scope_reply(receipt.successor.as_ref(), &scope.database_id)?;
    let fence = suspension.fence_cut.as_ref().map_or(0, |cut| cut.position);
    let expected = asked.expected_head.as_ref().ok_or_else(|| internal("adapter resume names no expected head"))?;
    if receipt.retry_key != asked.retry_key || successor.writer_epoch <= scope.writer_epoch
        || receipt.resumed_cut.as_ref().is_none_or(|cut| cut.position < fence || cut != expected)
    {
        return Err(internal("adapter resume answered another scope, key or cut"));
    }
    outcome_cut(receipt.resumed_cut.as_ref(), &scope.database_id)?;
    standalone_seal(receipt.sealed.as_ref(), receipt.resumed_cut.as_ref().map_or(0, |cut| cut.position))
}

/// An exact seal of the batch holding `at` that verifies on its own: present above position zero, its genesis inlined,
/// its signature checked under that genesis.
fn standalone_seal(sealed: Option<&proto::SealEvidence>, at: u64) -> Result<(), Status> {
    if at != 0 && sealed.is_none() {
        return Err(internal("adapter receipt seal is not an exact seal of its cut"));
    }
    custody_seal(sealed, at)
}

pub(super) fn bind_source(request: &proto::BindSourceRequest) -> Result<(), Status> {
    database(&request.database_id)?;
    retry_key(&request.retry_key)?;
    require(
        request.source.as_ref().is_some_and(|source| !source.kind.is_empty() && !source.credential.is_empty()),
        "adapter bind_source names a source kind and its credential",
    )?;
    require(
        request.cursor.as_ref().is_none_or(|cursor| cursor.position.is_some()),
        "adapter bind_source cursor names a position",
    )
}

pub(super) fn edit_deadline(request: &proto::EditDeadlineRequest) -> Result<(), Status> {
    use proto::edit_deadline_request::Edit;
    require(request.database_id.len() == 16, "adapter edit_deadline names a database")?;
    retry_key(&request.retry_key)?;
    require(rtdb_log::deadline::valid_role(&request.role), "adapter edit_deadline names a valid role")?;
    require(match &request.edit {
        Some(Edit::SetAtMicros(at) | Edit::MoveAtMicros(at)) => *at >= 0,
        Some(Edit::Cancel(_)) => true,
        None => false,
    }, "adapter edit_deadline specifies an action")
}

pub(super) fn unbind_source(request: &proto::UnbindSourceRequest) -> Result<(), Status> {
    database(&request.database_id)?;
    retry_key(&request.retry_key)
}

pub(super) fn restore_done(done: &proto::RestoreDone, scope: &proto::ScopeRef, to: &proto::Cut, keeps: bool) -> Result<(), Status> {
    let database_id = scope.database_id.as_ref();
    let predecessor = serving_scope_reply(done.predecessor.as_ref(), database_id)?;
    let successor = serving_scope_reply(done.successor.as_ref(), database_id)?;
    let placement = done.predecessor.as_ref().zip(done.successor.as_ref())
        .is_some_and(|(predecessor, successor)| predecessor.pool == successor.pool && predecessor.cell == successor.cell);
    let marked = match (&done.restored, &done.cut_evidence, &done.marker_evidence) {
        (None, None, None) => predecessor == successor,
        (Some(marker), Some(evidence), Some(marker_evidence)) => {
            outcome_cut(evidence.surviving_cut.as_ref(), database_id)?;
            let cut = evidence.surviving_cut.as_ref().ok_or_else(|| internal("adapter restore omitted its surviving cut"))?;
            use proto::restore_cut_evidence::Proof;
            match evidence.proof.as_ref() {
                Some(Proof::Exact(exact)) => {
                    read_provenance(cut, Some(exact), &[], 0, true, false)?;
                    standalone_seal(exact.sealed.as_ref(), cut.position)?;
                    if let Some(sealed) = &exact.sealed {
                        let (genesis, _) = crate::protocol::seal_evidence::decode(sealed, None)
                            .map_err(|_| internal("adapter restore's Exact seal is invalid"))?;
                        if rtdb_log::log_address::database(&genesis.db).as_bytes() != database_id {
                            return Err(internal("adapter restore's Exact seal names another database"));
                        }
                    }
                }
                Some(Proof::ForkBirth(birth)) if fork_birth_proves(cut, birth) => {}
                Some(Proof::DeclaredLoss(loss)) if declared_loss_proves(cut, loss) => {}
                _ => return Err(internal("adapter restore omitted valid evidence for its surviving cut")),
            }
            let invalid = || internal("adapter restore's marker evidence is invalid");
            let marker_cut = marker_evidence.cut.as_ref().ok_or_else(invalid)?;
            outcome_cut(Some(marker_cut), database_id)?;
            read_provenance(marker_cut, marker_evidence.exact.as_ref(), &[], 0, true, false)?;
            let marker_seal = marker_evidence.exact.as_ref().and_then(|exact| exact.sealed.as_ref()).ok_or_else(invalid)?;
            standalone_seal(Some(marker_seal), marker_cut.position)?;
            let (genesis, batch) = crate::protocol::seal_evidence::decode(marker_seal, None).map_err(|_| invalid())?;
            if genesis.base.0 != marker_cut.position || rtdb_log::log_address::database(&genesis.db).as_bytes() != database_id
                || !done.successor.as_ref().is_some_and(|scope| scope.pool == genesis.db.pool.as_str() && scope.cell == genesis.db.cell.as_str())
                || !batch.is_some_and(|batch| batch.last == genesis.base && batch.previous_last.0.checked_add(1) == Some(batch.last.0))
            {
                return Err(invalid());
            }
            predecessor.writer_epoch < successor.writer_epoch
                && cut.position == to.position && to.time_micros.is_none_or(|time| cut.time_micros == Some(time))
                && marker.cap == Some(cut.position) && marker.cap_time_micros == cut.time_micros
                && marker.at == Some(marker_cut.position) && marker_cut.time_micros == cut.time_micros
                && evidence.source_through.checked_add(1) == marker.at
                && evidence.source_through >= cut.position && evidence.source_root.len() == 32
        }
        _ => false,
    };
    let kept = match (keeps, &done.kept_database_id) {
        (true, Some(kept)) => kept.len() == 16 && kept.as_ref() != database_id,
        (false, None) => true,
        _ => false,
    };
    if predecessor == scope && placement && marked && kept {
        Ok(())
    } else {
        Err(internal("adapter restore returned invalid scopes or cut evidence"))
    }
}

#[cfg(test)]
mod restore_tests {
    use super::*;

    #[test]
    fn legacy_restore_by_time_without_a_scope_is_refused() {
        use prost::Message as _;

        let mut legacy = vec![0x0a, 16];
        legacy.extend_from_slice(&[1; 16]);
        legacy.extend_from_slice(&[0x12, 16]);
        legacy.extend_from_slice(&[2; 16]);
        legacy.extend_from_slice(&[0x18, 20]);
        let request = proto::RestoreRequest::decode(legacy.as_slice()).unwrap();
        assert_eq!(restore(&request).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn a_rewind_advances_the_epoch_and_proves_the_requested_cut() {
        let database_id: bytes::Bytes = vec![1; 16].into();
        let reference = proto::ScopeRef { database_id: database_id.clone(), writer_epoch: 7 };
        let to = proto::Cut { database_id, position: 0, time_micros: None };
        let scope = proto::ServingScope::placed(reference.clone(), "p", "c");
        let mut done = proto::RestoreDone { predecessor: Some(scope.clone()), successor: Some(scope), ..Default::default() };
        assert!(restore_done(&done, &reference, &to, false).is_ok());
        assert!(restore_done(&done, &reference, &to, true).is_err());
        done.successor.as_mut().unwrap().r#ref.as_mut().unwrap().writer_epoch += 1;
        assert!(restore_done(&done, &reference, &to, false).is_err());
        done.restored = Some(proto::ChangesRestored { cap: Some(0), at: Some(9), cap_time_micros: None });
        done.cut_evidence = Some(proto::RestoreCutEvidence {
            surviving_cut: Some(to.clone()), source_through: 8, source_root: vec![2; 32].into(), proof: None,
        });
        assert!(restore_done(&done, &reference, &to, false).is_err());
        done.cut_evidence.as_mut().unwrap().proof = Some(proto::restore_cut_evidence::Proof::Exact(proto::ReadCutEvidence {
            anchor: Some(proto::read_cut_evidence::Anchor::Genesis(proto::Empty {})), sealed: None,
        }));
        assert!(restore_done(&done, &reference, &to, false).is_err());
        use crate::protocol::seal_evidence::{seal_evidence, tests::{genesis, seal}};
        use logkeeper_contract::{CellId, DbId, Lsn, PoolId, Predecessor, Signer, chain_base, chain_link};
        let signer = Signer::generate();
        let mut segment = genesis(&signer, 9, Predecessor::Empty);
        segment.db.db = DbId(u128::from_be_bytes([1; 16]));
        segment.db.pool = PoolId::new("p").unwrap();
        segment.db.cell = CellId::new("c").unwrap();
        let previous = chain_base(segment.id());
        let signed = seal(&signer, &segment, 8, 9, previous, chain_link(&previous, &[3; 32]), 8);
        assert_eq!(signed.last, Lsn(9));
        done.marker_evidence = Some(proto::RestoreMarkerEvidence {
            cut: Some(proto::Cut { position: 9, ..to.clone() }),
            exact: Some(proto::ReadCutEvidence {
                anchor: Some(proto::read_cut_evidence::Anchor::Record(proto::read_cut_evidence::Record { frame_digest: vec![3; 32].into() })),
                sealed: Some(seal_evidence(&segment, Some(&signed), proto::SealKind::Exact)),
            }),
        });
        assert!(restore_done(&done, &reference, &to, false).is_ok());
        let other_cut = proto::Cut { position: 1, ..to.clone() };
        assert!(restore_done(&done, &reference, &other_cut, false).is_err());
        let other_epoch = proto::ScopeRef { writer_epoch: 6, ..reference.clone() };
        assert!(restore_done(&done, &other_epoch, &to, false).is_err());
        done.cut_evidence.as_mut().unwrap().source_through = 9;
        assert!(restore_done(&done, &reference, &to, false).is_err());
    }
}

#[cfg(test)]
mod seal_terminal_tests {
    use super::*;
    use proto::terminal_sealed::Evidence;

    fn request() -> proto::SealTerminalRequest {
        proto::SealTerminalRequest {
            database_id: vec![1; 16].into(),
            cause: Some(proto::seal_terminal_request::Cause::SuccessorDatabaseId(vec![2; 16].into())),
            expected_head: Some(proto::Cut { database_id: vec![1; 16].into(), position: 4, time_micros: Some(40) }),
            capture_digest: vec![7; 32].into(),
            retry_key: vec![9; 16].into(),
            mode: proto::LifecycleMode::Order as i32,
            retain_for: Some(0),
        }
    }

    #[test]
    fn a_seal_terminal_names_two_databases_a_digest_and_the_head_it_expects() {
        assert!(seal_terminal(&request()).is_ok());
        assert!(seal_terminal(&proto::SealTerminalRequest { capture_digest: vec![7; 31].into(), ..request() }).is_err());
        assert!(seal_terminal(&proto::SealTerminalRequest { expected_head: None, ..request() }).is_err());
        assert!(seal_terminal(&proto::SealTerminalRequest { cause: Some(proto::seal_terminal_request::Cause::SuccessorDatabaseId(vec![1; 16].into())), ..request() }).is_err());
        assert!(seal_terminal(&proto::SealTerminalRequest { retry_key: vec![9; 8].into(), ..request() }).is_err());
    }

    #[test]
    fn a_single_split_child_requires_a_positive_timed_source() {
        let ask = |source| proto::SealTerminalRequest {
            cause: Some(proto::seal_terminal_request::Cause::Split(proto::TerminalSplit {
                children: vec![proto::SplitChild { database_id: vec![2; 16].into(), filter_digest: vec![8; 32].into() }],
                source,
            })),
            ..request()
        };
        let source = proto::Cut { database_id: vec![3; 16].into(), position: 2, time_micros: Some(20) };
        assert!(seal_terminal(&ask(Some(source.clone()))).is_ok());
        assert!(seal_terminal(&ask(None)).is_err());
        for invalid in [
            proto::Cut { position: 0, ..source.clone() },
            proto::Cut { time_micros: None, ..source.clone() },
            proto::Cut { database_id: vec![0; 16].into(), ..source },
        ] {
            assert!(seal_terminal(&ask(Some(invalid))).is_err());
        }
    }

    #[test]
    fn a_terminal_wire_message_requires_explicit_retention() {
        let legacy = proto::SealTerminalRequest { retain_for: None, ..request() };
        let decoded = proto::SealTerminalRequest::decode(legacy.encode_to_vec().as_slice()).unwrap();
        assert_eq!(seal_terminal(&decoded).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn a_seal_answers_only_the_decision_asked_for() {
        let mut asked = request();
        asked.expected_head.as_mut().unwrap().position = 0;
        let sealed = proto::TerminalSealed {
            database_id: asked.database_id.clone(),
            cause: asked.cause.as_ref().map(proto::terminal_sealed::Cause::from),
            r#final: asked.expected_head.clone(),
            capture_digest: asked.capture_digest.clone(),
            retain_for: asked.retain_for,
            ..Default::default()
        };
        assert!(terminal_sealed(&sealed, &asked).is_ok());
        assert!(terminal_sealed(&proto::TerminalSealed { retain_for: None, ..sealed.clone() }, &asked).is_err());
        assert!(terminal_sealed(&proto::TerminalSealed { retain_for: Some(1), ..sealed.clone() }, &asked).is_err());
        assert!(terminal_sealed(&proto::TerminalSealed { cause: Some(proto::terminal_sealed::Cause::SuccessorDatabaseId(vec![3; 16].into())), ..sealed.clone() }, &asked).is_err());
        let moved = Some(proto::Cut { position: 5, ..asked.expected_head.clone().unwrap() });
        assert!(terminal_sealed(&proto::TerminalSealed { r#final: moved, ..sealed }, &asked).is_err());
    }

    #[test]
    fn a_terminal_seal_and_a_fork_carry_an_exact_seal_of_the_batch_holding_their_cut_that_verifies_alone() {
        use crate::protocol::seal_evidence::{self, tests::{genesis, seal}};
        use logkeeper_contract::{Predecessor, Signer, chain_base, chain_link};

        let writer = Signer::generate();
        let segment = genesis(&writer, 1, Predecessor::Empty);
        let two = chain_link(&chain_base(segment.id()), &[2; 32]);
        let five = chain_link(&two, &[5; 32]);
        let batch = seal(&writer, &segment, 2, 5, two, five, 5);
        let exact = seal_evidence::seal_evidence(&segment, Some(&batch), proto::SealKind::Exact);

        let asked = request();
        let sealed = proto::TerminalSealed {
            database_id: asked.database_id.clone(),
            cause: asked.cause.as_ref().map(proto::terminal_sealed::Cause::from),
            r#final: asked.expected_head.clone(),
            capture_digest: asked.capture_digest.clone(),
            evidence: Some(Evidence::Exact(exact.clone())),
            retain_for: asked.retain_for,
            ..Default::default()
        };
        assert!(terminal_sealed(&sealed, &asked).is_ok(), "the head at 4 lies inside the batch (2, 5]");
        let (held, alone) = seal_evidence::decode(&exact, None).unwrap();
        let verified = VerifiedSeal::verify(&held, &alone.unwrap()).unwrap();
        assert!(verified.holds(Lsn(4)) && !verified.holds(Lsn(2)), "the receipt alone proves which batch held the cut");
        let covering = seal_evidence::seal_evidence(&segment, Some(&batch), proto::SealKind::Covering);
        assert!(terminal_sealed(&proto::TerminalSealed { evidence: Some(Evidence::Exact(covering)), ..sealed.clone() }, &asked).is_err());
        let mut stripped = exact.clone();
        stripped.genesis = Default::default();
        assert!(terminal_sealed(&proto::TerminalSealed { evidence: Some(Evidence::Exact(stripped)), ..sealed.clone() }, &asked).is_err());
        let earlier = seal(&writer, &segment, 0, 2, chain_base(segment.id()), two, 2);
        let other_batch = seal_evidence::seal_evidence(&segment, Some(&earlier), proto::SealKind::Exact);
        assert!(terminal_sealed(&proto::TerminalSealed { evidence: Some(Evidence::Exact(other_batch.clone())), ..sealed }, &asked).is_err());

        let fork = |position| proto::ForkRequest {
            child_database_id: vec![3; 16].into(),
            parent_cut: Some(proto::Cut { database_id: asked.database_id.clone(), position, time_micros: None }),
            key_ranges: vec![proto::ByteRange { start: vec![0, 0xff].into(), end: None }],
            ..Default::default()
        };
        let reply = |fork: &proto::ForkRequest, sealed| proto::Forked {
            database_id: fork.child_database_id.clone(),
            at: fork.parent_cut.clone(),
            sealed: Some(sealed),
            scope: Some(proto::ServingScope::placed(proto::ScopeRef { database_id: fork.child_database_id.clone(), writer_epoch: 1 }, "p", "c")),
            birth: Some(seal_evidence::tests::birth_evidence(
                [3; 16], fork.parent_cut.as_ref().unwrap().database_id.as_ref().try_into().unwrap(),
                fork.parent_cut.as_ref().unwrap().position, None,
                Some(rtdb_value::lineage::ForkFilter::range(vec![0, 255], None).unwrap()),
            )),
        };
        let requested = fork(3);
        let receipt = reply(&requested, exact.clone());
        assert!(forked(&receipt, &requested).is_ok());
        assert!(forked(&receipt, &proto::ForkRequest { key_ranges: Vec::new(), ..requested.clone() }).is_err());
        assert!(forked(&reply(&requested, other_batch), &requested).is_err(), "the seal is of the batch holding the fork's cut");
        let requested = fork(5);
        assert!(forked(&reply(&requested, exact), &requested).is_ok(), "a cut at the batch's end is held by it");
    }

    #[test]
    fn a_terminal_receipt_refuses_a_bad_seal_signature() {
        use crate::protocol::seal_evidence::{self, tests::{genesis, seal}};
        use logkeeper_contract::{Predecessor, Signer, chain_base, chain_link};

        let writer = Signer::generate();
        let segment = genesis(&writer, 1, Predecessor::Empty);
        let previous = chain_base(segment.id());
        let mut batch = seal(&writer, &segment, 0, 4, previous, chain_link(&previous, &[4; 32]), 4);
        let asked = request();
        let reply = |batch: &logkeeper_contract::BatchSeal| proto::TerminalSealed {
            database_id: asked.database_id.clone(),
            cause: asked.cause.as_ref().map(proto::terminal_sealed::Cause::from),
            r#final: asked.expected_head.clone(),
            capture_digest: asked.capture_digest.clone(),
            evidence: Some(Evidence::Exact(seal_evidence::seal_evidence(&segment, Some(batch), proto::SealKind::Exact))),
            retain_for: asked.retain_for,
            ..Default::default()
        };
        assert!(terminal_sealed(&reply(&batch), &asked).is_ok());
        batch.signature.0[0] ^= 1;
        assert!(terminal_sealed(&reply(&batch), &asked).is_err());
    }

    #[test]
    fn a_terminal_fence_receipt_verifies_offline_and_cannot_anchor_an_erase() {
        use crate::protocol::seal_evidence::{self, tests::genesis};
        use logkeeper_contract::{
            Checkpoint, CheckpointEvidence, ED25519, FenceCertificate, IdentitySignature, IdentityVerifier,
            KeeperId, Predecessor, SignKind, Signature, SignedFenced, Signer, chain_base, verify_signature,
        };
        use prost::Message as _;

        struct TrustedKeepers([[u8; 32]; 2]);

        impl IdentityVerifier for TrustedKeepers {
            fn verify_identity(&self, keeper: KeeperId, _: u64, kind: SignKind, message: &[u8], signature: &IdentitySignature) -> bool {
                let key = match keeper.0 {
                    1 => &self.0[0],
                    2 => &self.0[1],
                    _ => return false,
                };
                let Ok(bytes) = signature.signature.as_slice().try_into() else { return false };
                signature.scheme == ED25519 && verify_signature(key, kind, message, &Signature(bytes))
            }
        }

        let first = Signer::generate();
        let second = Signer::generate();
        let verifier = TrustedKeepers([first.public_key(), second.public_key()]);
        let mut asked = request();
        let mut segment = genesis(&Signer::generate(), 5, Predecessor::Empty);
        segment.db.db = logkeeper_contract::DbId(u128::from_be_bytes(asked.database_id.as_ref().try_into().unwrap()));
        let at = Lsn(4);
        let chain = chain_base(segment.id());
        let reply = |keeper, signer: &Signer| SignedFenced {
            keeper, accepted: at, chain, at_ms: 100,
            signature: IdentitySignature {
                chain: vec![signer.public_key().to_vec()], scheme: ED25519,
                signature: signer.sign(SignKind::Fenced, &SignedFenced::message(segment.id(), keeper, at, &chain, 100)).0.to_vec(),
            },
        };
        let checkpoint = Checkpoint {
            db: segment.db.clone(), through: at, chain, root: [0; 32], last_masking: Lsn(0),
            evidence: CheckpointEvidence::Sealed {
                genesis: segment.header(), fence_certificate: FenceCertificate { replies: vec![reply(KeeperId(1), &first), reply(KeeperId(2), &second)] },
            },
        };
        let fence = |checkpoint: &Checkpoint| proto::FenceBacked { writer_epoch: 7, checkpoint: checkpoint.bytes().into() };
        let receipt = proto::TerminalSealed {
            database_id: asked.database_id.clone(), cause: asked.cause.as_ref().map(proto::terminal_sealed::Cause::from),
            r#final: asked.expected_head.clone(), capture_digest: asked.capture_digest.clone(),
            evidence: Some(Evidence::FenceBacked(fence(&checkpoint))), writer_epoch: Some(7), fenced_chain: chain.to_vec().into(),
            retain_for: asked.retain_for,
        };
        let receipt = proto::TerminalSealed::decode(receipt.encode_to_vec().as_slice()).unwrap();
        assert!(terminal_sealed(&receipt, &asked).is_ok());
        assert_eq!(seal_evidence::verify_terminal_fence(&receipt, &verifier), Ok(checkpoint.clone()));
        assert!(seal_evidence::verify_terminal_fence(&proto::TerminalSealed { writer_epoch: Some(8), ..receipt.clone() }, &verifier).is_err());
        assert!(terminal_sealed(&proto::TerminalSealed { evidence: None, ..receipt.clone() }, &asked).is_err());
        let mut damaged = checkpoint.clone();
        let CheckpointEvidence::Sealed { fence_certificate, .. } = &mut damaged.evidence else { unreachable!() };
        fence_certificate.replies[0].signature.signature[0] ^= 1;
        assert!(seal_evidence::verify_terminal_fence(&proto::TerminalSealed {
            evidence: Some(Evidence::FenceBacked(fence(&damaged))), ..receipt.clone()
        }, &verifier).is_err());

        asked.expected_head.as_mut().unwrap().time_micros = Some(10);
        let erase = |sealed| proto::EraseRecorded {
            cut: asked.expected_head.clone(), erase_by_micros: 11, inflight_micros: 1,
            evidence: Some(proto::ReadCutEvidence {
                anchor: Some(proto::read_cut_evidence::Anchor::Record(proto::read_cut_evidence::Record { frame_digest: vec![1; 32].into() })),
                sealed,
            }),
            ..Default::default()
        };
        assert!(erase_recorded(&erase(None), &asked.database_id).is_ok());
        let disguised = proto::SealEvidence {
            kind: proto::SealKind::Exact.into(), segment_id: segment.id().0.to_be_bytes().to_vec().into(),
            genesis: segment.bytes().into(), seal: fence(&checkpoint).encode_to_vec().into(),
        };
        assert!(erase_recorded(&erase(Some(disguised)), &asked.database_id).is_err());
    }
}

#[cfg(test)]
mod suspension_tests {
    use logkeeper_contract::{Predecessor, Signer, chain_base, chain_link};

    use super::*;
    use crate::protocol::seal_evidence::{seal_evidence, tests::{genesis, seal}};

    const DATABASE: [u8; 16] = [1; 16];

    fn scope(writer_epoch: u64) -> proto::ScopeRef {
        proto::ScopeRef { database_id: DATABASE.to_vec().into(), writer_epoch }
    }

    fn placed(writer_epoch: u64) -> proto::ServingScope {
        proto::ServingScope::placed(scope(writer_epoch), "p", "c")
    }

    fn cut(position: u64) -> proto::Cut {
        proto::Cut { database_id: DATABASE.to_vec().into(), position, time_micros: (position > 0).then_some(position as i64 * 100) }
    }

    /// The exact seal a park's committed checkpoint carries: the batch `(previous_last, last]`, genesis inlined.
    fn exact(writer: &Signer, previous_last: u64, last: u64) -> proto::SealEvidence {
        let segment = genesis(writer, 1, Predecessor::Empty);
        let start = chain_base(segment.id());
        let before = (1..=previous_last).fold(start, |chain, leaf| chain_link(&chain, &[leaf as u8; 32]));
        let after = (previous_last + 1..=last).fold(before, |chain, leaf| chain_link(&chain, &[leaf as u8; 32]));
        seal_evidence(&segment, Some(&seal(writer, &segment, previous_last, last, before, after, last)), proto::SealKind::Exact)
    }

    fn receipt(fence: u64, sealed: Option<proto::SealEvidence>) -> proto::SuspensionReceipt {
        proto::SuspensionReceipt {
            scope: Some(placed(4)), retry_key: vec![9; 16].into(), fence_cut: Some(cut(fence)), cut_evidence: None, sealed,
            fence_head_version: 6,
        }
    }

    #[test]
    fn a_suspension_receipts_exact_seal_verifies_standalone() {
        let writer = Signer::generate();
        let key = vec![9; 16];
        assert!(suspension_receipt(&receipt(7, Some(exact(&writer, 3, 7))), Some(&scope(4)), Some(key.as_slice())).is_ok());
        assert!(suspension_receipt(&receipt(5, Some(exact(&writer, 3, 7))), Some(&scope(4)), Some(key.as_slice())).is_ok(),
            "a fence inside the batch is held by its seal");
        assert!(suspension_receipt(&receipt(8, Some(exact(&writer, 3, 7))), Some(&scope(4)), Some(key.as_slice())).is_err(),
            "a seal of a batch below the fence does not fix it");
        let mut forged = exact(&writer, 3, 7);
        forged.genesis = seal_evidence(&genesis(&Signer::generate(), 1, Predecessor::Empty), None, proto::SealKind::Exact).genesis;
        assert!(suspension_receipt(&receipt(7, Some(forged)), Some(&scope(4)), Some(key.as_slice())).is_err(),
            "a seal under another segment key does not verify");
        let mut covering = exact(&writer, 3, 7);
        covering.kind = proto::SealKind::Covering as i32;
        assert!(suspension_receipt(&receipt(7, Some(covering)), Some(&scope(4)), Some(key.as_slice())).is_err());
        let mut bare = exact(&writer, 3, 7);
        bare.genesis = bytes::Bytes::new();
        assert!(suspension_receipt(&receipt(7, Some(bare)), Some(&scope(4)), Some(key.as_slice())).is_err(), "an exact seal inlines its genesis");
        assert!(suspension_receipt(&receipt(7, None), Some(&scope(4)), Some(key.as_slice())).is_err(), "a fence above zero is sealed");
        assert!(suspension_receipt(&receipt(0, None), Some(&scope(4)), Some(key.as_slice())).is_ok(), "no batch holds position zero");
        assert!(suspension_receipt(&receipt(7, Some(exact(&writer, 3, 7))), Some(&scope(5)), Some(key.as_slice())).is_err());
        assert!(suspension_receipt(&receipt(7, Some(exact(&writer, 3, 7))), Some(&scope(4)), Some([8; 16].as_slice())).is_err());
    }

    #[test]
    fn a_resumption_names_a_later_epoch_at_or_past_the_fence_with_its_own_exact_seal() {
        let writer = Signer::generate();
        let asked_at = |at: u64| proto::ResumeRequest {
            scope: Some(scope(4)), retry_key: vec![8; 16].into(), expected_head: Some(cut(at)),
        };
        let asked = asked_at(7);
        let resumed = |successor: u64, at: u64, sealed| proto::ResumptionReceipt {
            suspension: Some(receipt(7, Some(exact(&writer, 3, 7)))),
            successor: Some(placed(successor)), retry_key: asked.retry_key.clone(), resumed_cut: Some(cut(at)), sealed,
        };
        assert!(resumption_receipt(&resumed(6, 7, Some(exact(&writer, 3, 7))), &asked).is_ok());
        assert!(resumption_receipt(&resumed(6, 9, Some(exact(&writer, 7, 9))), &asked_at(9)).is_ok(), "erases moved the head past the fence");
        assert!(resumption_receipt(&resumed(6, 9, Some(exact(&writer, 7, 9))), &asked).is_err(), "resumed cut must match expected_head");
        assert!(resumption_receipt(&resumed(4, 7, Some(exact(&writer, 3, 7))), &asked).is_err(), "the suspended epoch is retired");
        assert!(resumption_receipt(&resumed(6, 6, Some(exact(&writer, 3, 7))), &asked).is_err(), "a head below the fence");
        assert!(resumption_receipt(&resumed(6, 9, None), &asked_at(9)).is_err(), "the resumed head is sealed exactly");
        assert!(resumption_receipt(&resumed(6, 9, Some(exact(&writer, 3, 7))), &asked_at(9)).is_err(), "a seal of the fence is not one of the resumed head");
    }

    #[test]
    fn suspension_requests_name_a_scope_and_a_retry_key() {
        assert!(suspend(&proto::SuspendRequest { scope: Some(scope(4)), retry_key: vec![9; 16].into() }).is_ok());
        assert!(suspend(&proto::SuspendRequest { scope: None, retry_key: vec![9; 16].into() }).is_err());
        assert!(suspend(&proto::SuspendRequest { scope: Some(scope(4)), retry_key: vec![9; 4].into() }).is_err());
        assert!(read_suspension(&proto::ReadSuspensionRequest { scope: Some(proto::ScopeRef { database_id: vec![1; 3].into(), writer_epoch: 4 }) }).is_err());
        assert!(resume(&proto::ResumeRequest { scope: Some(scope(4)), retry_key: vec![9; 16].into(), expected_head: Some(cut(7)) }).is_ok());
        assert!(resume(&proto::ResumeRequest { scope: Some(scope(4)), retry_key: vec![9; 16].into(), expected_head: None }).is_err());
        assert!(resume(&proto::ResumeRequest {
            scope: Some(scope(4)), retry_key: vec![9; 16].into(),
            expected_head: Some(proto::Cut { database_id: vec![9; 16].into(), position: 7, time_micros: Some(700) }),
        }).is_err());
    }

    #[test]
    fn suspension_matching_uses_the_reference_and_requires_placement_in_replies() {
        let reference = scope(4);
        let placed_elsewhere = proto::ServingScope::placed(reference.clone(), "other-pool", "other-cell");
        assert!(matching_scope(Some(&placed_elsewhere), Some(&reference)).is_ok());
        assert!(matching_scope(Some(&placed_elsewhere), Some(&scope(5))).is_err());
        let empty = proto::ServingScope::placed(reference.clone(), "", "");
        assert!(matching_scope(Some(&empty), Some(&reference)).is_err());
    }

    #[test]
    fn fork_request_validation_enforces_sorted_disjoint_non_adjacent_key_ranges() {
        let writer = Signer::generate();
        let parent_seal = exact(&writer, 0, 4);
        let base = |key_ranges| proto::ForkRequest {
            retry_key: vec![0, 0, 0, 0, 0, 0, 0, 1, 9, 9, 9, 9, 9, 9, 9, 9].into(),
            mode: proto::LifecycleMode::Order.into(),
            parent_cut: Some(proto::Cut {
                database_id: 1_u128.to_be_bytes().to_vec().into(),
                position: 3,
                time_micros: Some(10),
            }),
            parent_seal: Some(parent_seal.clone()),
            child_database_id: vec![3; 16].into(),
            feed_key: Default::default(),
            key_ranges,
        };
        let range = |start: &[u8], end: Option<&[u8]>| proto::ByteRange {
            start: start.to_vec().into(),
            end: end.map(|bytes| bytes.to_vec().into()),
        };

        assert!(fork(&base(Vec::new())).is_ok(), "empty key_ranges selects the whole database");
        assert!(fork(&base(vec![range(b"a", Some(b"b")), range(b"c", None)])).is_ok());

        let max_ranges: Vec<_> = (0..rtdb_value::lineage::MAX_FORK_FILTER_RANGES)
            .map(|i| proto::ByteRange { start: vec![(i * 2) as u8].into(), end: Some(vec![(i * 2 + 1) as u8].into()) })
            .collect();
        assert!(fork(&base(max_ranges.clone())).is_ok());
        let mut too_many = max_ranges;
        too_many.push(proto::ByteRange { start: vec![(rtdb_value::lineage::MAX_FORK_FILTER_RANGES * 2) as u8].into(), end: None });
        assert!(fork(&base(too_many)).is_err());

        for invalid in [
            vec![range(b"b", Some(b"b"))],
            vec![range(b"c", Some(b"b"))],
            vec![range(b"c", Some(b"d")), range(b"a", Some(b"b"))],
            vec![range(b"a", Some(b"c")), range(b"b", Some(b"d"))],
            vec![range(b"a", Some(b"b")), range(b"b", Some(b"c"))],
            vec![range(b"a", None), range(b"z", None)],
        ] {
            assert_eq!(fork(&base(invalid)).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
    }
}

#[cfg(test)]
mod owner_cursor_tests {
    use super::*;
    use prost::Message as _;

    #[test]
    fn keeper_replay_refuses_a_format_193_floor_without_source_positions() {
        let selection = proto::FeedKeyInterval { start: bytes::Bytes::from_static(b"a"), end: Some(bytes::Bytes::from_static(b"b")) };
        let held = proto::KeeperFeedCursor {
            owner_id: vec![1; 16].into(), generation: vec![2; 16].into(), seq: 1,
            shard: Some(selection.clone()), interval: Some(selection.clone()), birth: 1, successors: Vec::new(),
            source_vector: Some(proto::KeeperSourceVector { positions: vec![proto::KeeperSourcePosition {
                keeper_id: vec![3; 16].into(), generation: vec![4; 16].into(), sequence: 1,
            }] }),
        };
        let position = proto::PoolWatchPosition {
            cell: "cell".into(), pool: "pool".into(), intervals: vec![selection.clone()],
            head_shards: vec![proto::HeadFeedCursor {
                shard: rtdb_log::head_feed::summary_cursor(&rtdb_log::feed_key::FeedInterval {
                    start: b"a".to_vec(), end: Some(b"b".to_vec()),
                }),
                sequence: 0, through: 0, replay_base: None,
            }],
            keeper_streams: vec![held.clone()], ..Default::default()
        };
        let old_floor = proto::KeeperFeedCursor { seq: 2, source_vector: None, ..held.clone() };
        let old_floor = proto::KeeperFeedCursor::decode(old_floor.encode_to_vec().as_slice()).unwrap();
        let mut request = proto::PoolHeadReplayRequest {
            pool: "pool".into(), interval: Some(selection), after: Some(position.clone()), through: Some(position),
            keeper_floor: Some(old_floor), continuation: None,
        };
        assert!(pool_head_replay(&request).is_err());
        let floor = request.keeper_floor.as_mut().unwrap();
        floor.source_vector = held.source_vector;
        floor.source_vector.as_mut().unwrap().positions[0].sequence = 2;
        assert!(pool_head_replay(&request).is_ok());
    }

    #[test]
    fn retired_keeper_cursor_bytes_are_refused() {
        let selection = proto::FeedKeyInterval { start: bytes::Bytes::from_static(b"a"), end: Some(bytes::Bytes::from_static(b"b")) };
        let mut bytes = vec![0x0a, 16];
        bytes.extend([1; 16]);
        bytes.extend([0x12, 16]);
        bytes.extend([2; 16]);
        bytes.extend([0x18, 17, 0x22, selection.encoded_len() as u8]);
        selection.encode(&mut bytes).unwrap();
        let retired = proto::KeeperFeedCursor::decode(bytes.as_slice()).unwrap();
        let mut position = proto::PoolWatchPosition {
            cell: "cell".into(), pool: "pool".into(), intervals: vec![selection.clone()],
            keeper_streams: vec![retired], ..Default::default()
        };
        assert!(pool_watch_position("pool", &position).is_err());
        position.keeper_streams = vec![proto::KeeperFeedCursor {
            owner_id: bytes::Bytes::from_static(&[1; 16]), generation: bytes::Bytes::from_static(&[2; 16]), seq: 17,
            shard: Some(selection.clone()), interval: Some(selection), birth: 1, successors: Vec::new(), source_vector: None,
        }];
        assert!(pool_watch_position("pool", &position).is_ok());
        position.keeper_streams[0].birth = 0;
        assert!(pool_watch_position("pool", &position).is_err());
    }
}
