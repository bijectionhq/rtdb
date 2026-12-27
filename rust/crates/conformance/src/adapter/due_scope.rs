use bytes::Bytes;
use rtdb_typed::{
    model::{ColumnDef, ColumnType, TableDef, TableName, Value},
    submit::{Key, Mutation, PutRow, RowDeadlineAddress, RowDeadlineEdit, Term},
};
use rtdb_history::row_deadline::Edit;
use rtdb_value::place::{place_key_range, row_key};
use uuid::Uuid;

use super::{Adapter, Result, typed, wire};
use crate::{Batch, Decision};

impl Adapter {
    /// R78 due scope and the owner and lineage of each due, which only a placed serving path addresses.
    /// A database of one shard holds every due at owner 0 and every row at coordinate 0.
    pub(super) async fn due_scope(&mut self) -> Result<()> {
        let table = TableName::new("app", &format!("due_scope_{}", self.scope.simple())).ok_or("an invalid due scope table name")?;
        let def = TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
            indexes: vec![],
            valid_mode: false.into(),
            expires: false,
            place_by: None,
        };
        let place = b"tenant\0scope".to_vec();
        let (start, end) = place_key_range(&place).ok_or("an invalid due scope place")?;
        let deadline = |edit| Mutation::RowDeadline(RowDeadlineEdit {
            address: RowDeadlineAddress {
                key: Key { table: table.table_ref(), bytes: row_key(&place, &[1]).into() }, role: "run".into(),
            },
            edit,
        });
        let mut unit = rtdb_value::key_id::HOME_UNIT_PREFIX.to_be_bytes().to_vec();
        unit.extend_from_slice(table.name.as_bytes());
        let row = PutRow {
            id: vec![1], place: place.clone(), units: [unit].into(), valid_from: None, valid_to: None, expires: None,
            columns: [("body".into(), Term::Value(Value::Utf8("run".into())))].into(), bound_debits: Default::default(),
        };
        let batch = |retry, ops| Batch {
            at: super::now(), retry, guards: Vec::new(), ops, alternative: None, within: None, generation_lease: None,
        };
        for (retry, ops) in [
            (1, vec![Mutation::Define(def.clone())]),
            (2, vec![Mutation::Put { table: table.clone(), row }, deadline(Edit::Set { at_micros: super::now().0 })]),
        ] {
            let decision = self.submit_batch(&batch(retry, ops)).await?;
            if !matches!(decision, Decision::Applied(_)) {
                return Err(format!("the due scope setup was not applied: {decision:?}").into());
            }
        }
        let fired = self.pending_dues(&table, start.clone(), end.clone(), super::now()).await?;
        let [due] = fired.as_slice() else { return Err(format!("expected one fired deadline, received {fired:?}").into()) };
        if due.owner != Some(0) || due.lineage_id.as_deref() != Some(self.target.id.as_slice()) {
            return Err(format!("the home due names owner {:?} and lineage {:?}", due.owner, due.lineage_id).into());
        }
        let scoped = |place_hash: Option<(u32, u64)>, owner: Option<u32>| wire::PendingRowDuesRequest {
            database_id: Bytes::copy_from_slice(&self.target.id),
            range: Some(wire::KeyRange {
                table: Some(typed::table_to_wire(&table)), start: start.clone().into(), end: end.clone().map(Into::into),
            }),
            limit: 32,
            writer_epoch: self.target.writer_epoch,
            place_hash: place_hash.map(|(start, end)| wire::PlaceHashRange { start: Some(start), end }),
            owner,
            ..Default::default()
        };
        for (request, expected) in [
            (scoped(Some((0, 1)), None), 1),
            (scoped(Some((1, 1 << 32)), None), 0),
            (scoped(None, Some(0)), 1),
            (scoped(None, Some(1)), 0),
        ] {
            use wire::pending_row_dues_reply::Outcome;
            let reply = self.data.pending_row_dues(self.request(request)).await?.into_inner();
            let Some(Outcome::Page(page)) = reply.outcome else { return Err(format!("unexpected scoped due reply {reply:?}").into()) };
            if page.dues.len() != expected || page.dues.iter().any(|scoped| scoped.event_id != due.event_id) {
                return Err(format!("a scoped due page held {:?}, expected {expected} of the fired due", page.dues).into());
            }
        }
        let event_id = Uuid::from_slice(&due.event_id)?;
        let cancelled = self.submit_batch(&batch(3, vec![deadline(Edit::Cancel { event_id })])).await?;
        if !matches!(cancelled, Decision::Applied(_)) {
            return Err(format!("the due scope deadline was not cancelled: {cancelled:?}").into());
        }
        Ok(())
    }
}
