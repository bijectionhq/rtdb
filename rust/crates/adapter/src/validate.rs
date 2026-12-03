use std::collections::BTreeSet;

use tonic::Status;

use crate::{Rows, proto};

fn require(valid: bool, message: &'static str) -> Result<(), Status> {
    valid
        .then_some(())
        .ok_or_else(|| Status::invalid_argument(message))
}

fn incarnation(bytes: &[u8]) -> Result<(), Status> {
    require(bytes.len() == 32, "adapter incarnation must be 32 bytes")
}

fn table(table: Option<&proto::Table>) -> Result<(), Status> {
    require(
        table.is_some_and(|table| !table.schema.is_empty() && !table.name.is_empty()),
        "adapter table requires a schema and name",
    )
}

fn range(range: Option<&proto::KeyRange>) -> Result<(), Status> {
    let range = range.ok_or_else(|| Status::invalid_argument("missing adapter key range"))?;
    table(range.table.as_ref())?;
    byte_range(&range.start, range.end.as_deref())
}

fn byte_range(start: &[u8], end: Option<&[u8]>) -> Result<(), Status> {
    require(
        end.is_none_or(|end| start < end),
        "adapter key range must have increasing endpoints",
    )
}

fn key(key: Option<&proto::Key>, rows: &Rows, put: bool) -> Result<(), Status> {
    let key = key.ok_or_else(|| Status::invalid_argument("missing adapter key"))?;
    table(key.table.as_ref())?;
    let row = rows
        .get(key.row as usize)
        .ok_or_else(|| Status::invalid_argument("adapter key references a missing Arrow row"))?;
    require(
        row.value.is_some() == put && row.counter.is_none(),
        "adapter operation does not match the referenced Arrow row",
    )
}

fn add(add: &proto::BoundedAdd, rows: &Rows) -> Result<(), Status> {
    key(add.key.as_ref(), rows, false)?;
    require(add.min <= add.max, "adapter counter bounds are reversed")
}

fn add_group(group: &proto::BoundedAddGroup, rows: &Rows) -> Result<(), Status> {
    require(
        !group.adds.is_empty(),
        "adapter counter group must be nonempty",
    )?;
    let mut cells = BTreeSet::new();
    for update in &group.adds {
        add(update, rows)?;
        let key = update
            .key
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing adapter counter key"))?;
        let table = key
            .table
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing adapter counter table"))?;
        let row = rows
            .get(key.row as usize)
            .ok_or_else(|| Status::invalid_argument("missing adapter counter row"))?;
        require(
            cells.insert((&table.schema, &table.name, row.key)),
            "adapter counter group contains a duplicate cell",
        )?;
    }
    Ok(())
}

fn guard(guard: &proto::Guard, rows: &Rows) -> Result<(), Status> {
    use proto::guard::Predicate;
    match &guard.predicate {
        Some(Predicate::Unchanged(unchanged)) => range(unchanged.range.as_ref()),
        Some(Predicate::Absent(absent)) => key(Some(absent), rows, false),
        None => Err(Status::invalid_argument("missing adapter guard predicate")),
    }
}

fn assert_all(group: &proto::AssertionGroup, rows: &Rows) -> Result<(), Status> {
    require(
        !group.guards.is_empty(),
        "adapter assertion group must be nonempty",
    )?;
    group.guards.iter().try_for_each(|check| guard(check, rows))
}

fn permit(digest: &[u8]) -> Result<(), Status> {
    require(digest.len() == 32, "adapter permit digest must be 32 bytes")
}

fn mutations(mutations: &[proto::Mutation], rows: &Rows) -> Result<(), Status> {
    use proto::mutation::Op;
    for mutation in mutations {
        match &mutation.op {
            Some(Op::Put(put)) => key(Some(put), rows, true)?,
            Some(Op::Delete(delete)) => key(Some(delete), rows, false)?,
            Some(Op::Add(update)) => add(update, rows)?,
            Some(Op::Erase(erase)) => {
                let scope = erase
                    .scope
                    .as_ref()
                    .filter(|scope| !scope.ranges.is_empty())
                    .ok_or_else(|| Status::invalid_argument("missing adapter erase scope"))?;
                table(scope.table.as_ref())?;
                for selected in &scope.ranges {
                    byte_range(&selected.start, selected.end.as_deref())?;
                }
                permit(&erase.permit_digest)?;
            }
            Some(Op::Floor(floor)) => {
                table(floor.table.as_ref())?;
                permit(&floor.permit_digest)?;
            }
            Some(Op::DropTable(drop)) => {
                table(drop.table.as_ref())?;
                permit(&drop.permit_digest)?;
            }
            None => return Err(Status::invalid_argument("missing adapter mutation")),
        }
    }
    Ok(())
}

pub(super) fn submit(request: &proto::SubmitRequest, rows: &Rows) -> Result<(), Status> {
    incarnation(&request.incarnation)?;
    require(
        (16..=64).contains(&request.retry_key.len()),
        "adapter retry key must be 16 to 64 bytes",
    )?;
    require(
        request.requested_micros.is_some(),
        "missing explicit adapter system time",
    )?;
    for predicate in &request.guards {
        guard(predicate, rows)?;
    }
    mutations(&request.mutations, rows)?;
    if let Some(alternative) = &request.alternative {
        use proto::alternative::Condition;
        match &alternative.condition {
            Some(Condition::Assert(predicate)) => guard(predicate, rows)?,
            Some(Condition::Add(update)) => add(update, rows)?,
            Some(Condition::AddGroup(group)) => add_group(group, rows)?,
            Some(Condition::AssertAll(group)) => assert_all(group, rows)?,
            None => {
                return Err(Status::invalid_argument(
                    "missing adapter alternative condition",
                ));
            }
        }
        mutations(&alternative.on_false, rows)?;
    }
    Ok(())
}

pub(super) fn outcome_cut(cut: Option<&proto::Cut>, incarnation: &[u8]) -> Result<(), Status> {
    if cut.is_none_or(|cut| cut.incarnation.as_ref() != incarnation) {
        return Err(Status::internal(
            "adapter outcome has the wrong incarnation",
        ));
    }
    Ok(())
}

pub(super) fn applied(
    applied: &proto::Applied,
    incarnation: &[u8],
    requested: Option<i64>,
) -> Result<(), Status> {
    let cut = applied.cut.as_ref();
    outcome_cut(cut, incarnation)?;
    if applied.batch_digest.len() != 32
        || cut.is_none_or(|cut| cut.position == 0 || cut.time_micros != requested)
    {
        return Err(Status::internal(
            "adapter commit has invalid frame identity or time",
        ));
    }
    Ok(())
}

pub(super) fn recorded_refusal(cut: &proto::Cut, incarnation: &[u8]) -> Result<(), Status> {
    outcome_cut(Some(cut), incarnation)?;
    if cut.position == 0 || cut.time_micros.is_none() {
        return Err(Status::internal(
            "adapter refusal is missing its recorded position or time",
        ));
    }
    Ok(())
}

pub(super) fn read(request: &proto::ReadRequest) -> Result<(), Status> {
    match &request.incarnation {
        Some(bytes) => incarnation(bytes)?,
        None => require(
            request.at.is_none(),
            "exact adapter reads require an incarnation",
        )?,
    }
    for read in &request.ranges {
        range(read.range.as_ref())?;
    }
    Ok(())
}

pub(super) fn changes(request: &proto::ChangesRequest) -> Result<(), Status> {
    incarnation(&request.incarnation)?;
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
    Ok(())
}

pub(super) fn hold(request: &proto::HoldRequest) -> Result<(), Status> {
    incarnation(&request.incarnation)?;
    require(
        request.until_micros.is_some(),
        "missing adapter hold expiry",
    )
}

pub(super) fn handoff(request: &proto::HandoffRequest) -> Result<(), Status> {
    incarnation(&request.incarnation)
}

pub(super) fn handoff_cut(cut: Option<&proto::Cut>, incarnation: &[u8]) -> Result<(), Status> {
    outcome_cut(cut, incarnation)?;
    if !cut.is_some_and(valid_read_cut) {
        return Err(Status::internal("invalid adapter handoff cut"));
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
    if page.pages.len() != range_count || row_count != Some(rows.len()) {
        return Err(Status::internal("invalid adapter read page"));
    }
    if keys_only && (0..rows.len()).any(|index| !key_only(rows, index)) {
        return Err(Status::internal("adapter keys-only read carries a payload"));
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

    let invalid = || Status::internal("invalid adapter read provenance");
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
    if origins.iter().any(|origin| {
        let incarnation = origin.incarnation.as_ref().unwrap_or(&cut.incarnation);
        incarnation.len() != 32
            || origin.position == 0
            || (incarnation == &cut.incarnation && origin.position > cut.position)
    }) {
        return Err(invalid());
    }
    Ok(())
}

fn valid_read_cut(cut: &proto::Cut) -> bool {
    cut.incarnation.len() == 32 && (cut.position != 0 || cut.time_micros.is_none())
}

pub(super) fn read_refusal(
    reason: &proto::refusal::Reason,
    incarnation: Option<&[u8]>,
) -> Result<(), Status> {
    use proto::refusal::Reason;

    let invalid = || Status::internal("invalid adapter read surviving cut");
    let cut = match reason {
        Reason::JournalRegressed(event) => event.head.as_ref().ok_or_else(invalid)?,
        Reason::HistoryTruncated(cut) => cut,
        _ => return Ok(()),
    };
    if !valid_read_cut(cut)
        || incarnation.is_some_and(|expected| expected != cut.incarnation.as_ref())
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
    use proto::touch::Target;

    let invalid = || Status::internal("invalid adapter changes page");
    let cut = page.through.as_ref().ok_or_else(invalid)?;
    let through = cut.position;
    let keys_only = request.projection() == proto::ChangeProjection::FirstTouch;
    if page.after != request.after
        || cut.incarnation != request.incarnation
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
                .any(|&index| index as usize >= request.ranges.len())
        {
            return Err(invalid());
        }
        previous = group.at;
        for touch in &group.touches {
            let key = match &touch.target {
                Some(Target::Erase(scope)) if scope.table == request.table => continue,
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
                || key.table != request.table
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
