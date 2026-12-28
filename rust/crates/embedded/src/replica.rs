//! Where a replica stands in the database that it copies.
//!
//! The applied cut and the scoped cursor are one row of the data database, and the decision that puts the rows of a page
//! writes that row too. So they are durable together or not at all, and a replica never asks a second store how far it is.
//! After an unknown outcome the next opening reads the row, which says whether the page is there.
//!
//! Both are the bytes that the source gave. Neither has an erasure epoch: what an erase removes, it removes from the rows.
use std::{collections::BTreeMap, fmt};

use rtdb_typed_model::{
    filter::{Predicate, ValidSelect}, model::{ColumnDef, ColumnType, TableDef, TableName, Value},
    query::{Answer, Projection, Query, Shape}, submit::{GlobalRef, Mutation, PutRow, Submit, Term},
};
use rtdb_typed_memory::memory::MemoryDatabase;
use {rtdb_storage_encoding::hash::Digest, rtdb_value::error::Anomaly, rtdb_domain::scope::{DecisionScope, ScopeFilter}};

use crate::{Decided, EmbeddedDatabase, Standalone, session::undelivered};
use rtdb_client_api::{Database, Decision, SubmitError, require_log};

mod replica_step;
use replica_step::{Admission, Turn};

const ROW: &[u8] = b"position";
const CUT: &str = "cut";
const CURSOR: &str = "cursor";

/// How far a replica is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Position {
    /// The cut of the source whose rows are all here.
    pub cut: Vec<u8>,
    /// Where the source goes on, for the scope that this replica has.
    pub cursor: Vec<u8>,
}

/// One page of the source.
pub struct Page {
    /// The position that the page goes on from. `None` for the first page.
    pub after: Option<Position>,
    pub position: Position,
    /// The rows of the page. A page without changes has no operations.
    pub rows: Submit,
}

#[derive(Debug)]
pub enum InstallError {
    /// The replica is elsewhere. Nothing was written.
    Elsewhere { position: Option<Position> },
    /// The stored position is not a row with two binary columns.
    Malformed,
    Read(Anomaly),
    Submit(SubmitError),
}

impl fmt::Display for InstallError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Elsewhere { .. } => formatter.write_str("the page does not go on from the position of the replica"),
            Self::Malformed => formatter.write_str("the stored position of the replica is malformed"),
            Self::Read(error) => fmt::Display::fmt(error, formatter),
            Self::Submit(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for InstallError {}

fn table() -> TableName { TableName { schema: "sys".to_owned(), name: "replica_position".to_owned() } }

pub(crate) fn admit_rows(request: &Submit) -> Result<(), crate::SubmitError> {
    match replica_step::admission(request.tables().contains(&table())) {
        Admission::Open => Ok(()),
        Admission::Reserved => Err(crate::SubmitError::Reserved),
    }
}

fn definition() -> Mutation {
    let column = |name: &str| ColumnDef { name: name.to_owned(), ty: ColumnType::Binary, nullable: false, backfill: None };
    Mutation::Define(TableDef {
        table: table(), columns: vec![column(CUT), column(CURSOR)], indexes: Vec::new(), valid_mode: false.into(),
        expires: false, primary_key: vec!["_id".into()], partition_by: None,
    })
}

fn put(position: &Position) -> Mutation {
    let value = |bytes: &[u8]| Term::Value(Value::Binary(bytes.to_vec()));
    Mutation::Put {
        table: table(),
        row: PutRow {
            key: rtdb_typed_model::model::PrimaryKey { prefix: ROW.to_vec(), suffix: ROW.to_vec() }, units: Default::default(), valid_from: None, valid_to: None, expires: None,
            columns: BTreeMap::from([(CUT.to_owned(), value(&position.cut)), (CURSOR.to_owned(), value(&position.cursor))]),

        },
    }
}

/// `None` where no page was ever installed, and the inner `None` where the table has no row.
async fn stored(database: &MemoryDatabase) -> Result<Option<Option<Position>>, InstallError> {
    let cut = database.cut();
    let definition = GlobalRef::Definition(table());
    let known = database.global_generations_at(cut.basis, std::slice::from_ref(&definition), &ScopeFilter::Database)
        .map_err(InstallError::Read)?;
    if !replica_step::has_definition(&known.entries) { return Ok(None); }
    let query = Query {
        predicate: Predicate {
            table: table(), partition_in: [ROW.to_vec()].into(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
        },
        shape: Shape::Rows { project: Projection::All, order: Vec::new(), limit: 1, after: None },
        staged: Default::default(), section_after: None,
    };
    let read = database.read(
        &[query], Some(cut.basis.position()), &ScopeFilter::Database, usize::MAX, cut.system_time, None,
    ).await.map_err(|refusal| InstallError::Read(refusal.reason))?;
    let Some(Answer::Rows { rows, .. }) = read.result.answers.into_iter().next().map(|answer| answer.answer) else {
        return Err(InstallError::Malformed);
    };
    let Some((mut row, _)) = rows.into_iter().next() else { return Ok(Some(None)) };
    replica_step::both(bytes(row.columns.remove(CUT)), bytes(row.columns.remove(CURSOR)))
        .map(|(cut, cursor)| Some(Some(Position { cut, cursor }))).ok_or(InstallError::Malformed)
}

fn bytes(value: Option<Value>) -> Option<Vec<u8>> {
    match value {
        Some(Value::Binary(bytes)) => Some(bytes),
        _ => None,
    }
}

fn storage(error: std::io::Error) -> InstallError { InstallError::Submit(undelivered(crate::SubmitError::Storage(error))) }

impl Standalone {
    /// How far this replica is. `None` for a database that never installed a page.
    pub async fn position(&self) -> Result<Option<Position>, InstallError> {
        let position = stored(&self.snapshot().map_err(storage)?).await;
        let _delivery = self.guard_cut().map_err(storage)?;
        position.map(replica_step::position_of)
    }

    /// Writes the rows of a page and the position behind it in one decision.
    ///
    /// The position moves exactly if the page is applied ([`Decided::applied`]). A page that the judge refuses moves nothing.
    pub async fn install_page(&mut self, page: Page, principal: Digest) -> Result<Decided, InstallError> {
        let Page { after, position, mut rows } = page;
        admit_rows(&rows).map_err(undelivered).map_err(InstallError::Submit)?;
        let stored = stored(&self.snapshot().map_err(storage)?).await;
        let defines = {
            let _delivery = self.guard_cut().map_err(storage)?;
            let stored = stored?;
            let defined = replica_step::is_defined(&stored);
            let current = replica_step::position_of(stored);
            match replica_step::turn(current == after, defined) {
                Turn::Elsewhere => return Err(InstallError::Elsewhere { position: current }),
                Turn::Define => true,
                Turn::GoOn => false,
            }
        };
        // Behind the rows, so that a refusal counts the operations as the page has them.
        if defines { rows.ops.push(definition()); }
        rows.ops.push(put(&position));
        self.decide(&rows, principal, &DecisionScope::unrestricted()).map_err(undelivered).map_err(InstallError::Submit)
    }
}

impl EmbeddedDatabase {
    fn require_replica_owner(&self) -> Result<(), InstallError> {
        if *self.scope() != ScopeFilter::Database {
            return Err(InstallError::Read(Anomaly::from_code(
                rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
                "Replication requires the whole database",
            )));
        }
        Ok(())
    }

    pub fn position(&self) -> Result<Option<Position>, InstallError> {
        self.require_replica_owner()?;
        self.held(|db| crate::run_inline(db.position()).map_err(std::io::Error::other)).map_err(storage)?
    }

    pub fn install_page(&self, page: Page) -> Result<Decision, InstallError> {
        self.require_replica_owner()?;
        require_log(self.id(), &page.rows).map_err(InstallError::Submit)?;
        self.turn(|db| {
            db.resume().map_err(storage)?;
            let decided = crate::run_inline(db.install_page(page, self.principal()))
                .map_err(|why| storage(std::io::Error::other(why)))??;
            Decision::of(decided.outcome).map_err(InstallError::Submit)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::replica_step::has_definition;

    #[test]
    fn a_missing_generation_cannot_hide_a_later_definition() {
        assert!(!has_definition::<u8, u64>(&[]));
        assert!(!has_definition::<u8, u64>(&[(1, None), (2, None)]));
        assert!(has_definition(&[(1, None), (2, Some(0u64))]));
        assert!(has_definition(&[(1, Some(1u64)), (2, None)]));
    }
}
