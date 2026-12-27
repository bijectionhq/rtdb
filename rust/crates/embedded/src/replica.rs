//! Where a replica stands in the database that it copies.
//!
//! The applied cut and the scoped cursor are one row of the data database, and the decision that puts the rows of a page
//! writes that row too. So they are durable together or not at all, and a replica never asks a second store how far it is.
//! After an unknown outcome the next opening reads the row, which says whether the page is there.
//!
//! Both are the bytes that the source gave. Neither has an erasure epoch: what an erase removes, it removes from the rows.
use std::{collections::BTreeMap, fmt};

use rtdb_typed::{
    filter::{Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, TableDef, TableName, Value},
    query::{Answer, Projection, Query, Shape},
    submit::{GlobalRef, Mutation, PutRow, Submit, Term},
};
use rtdb_typed_memory::memory::MemoryDatabase;
use rtdb_value::{error::Anomaly, hash::Digest, scope::{DecisionScope, ScopeFilter}};

use crate::{Decided, EmbeddedDatabase, SubmitError};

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
    /// A page has one outcome, so it cannot have a condition with a second arm.
    Conditional,
    /// The stored position is not one.
    Malformed,
    Read(Anomaly),
    Submit(SubmitError),
}

impl fmt::Display for InstallError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Elsewhere { .. } => formatter.write_str("the page does not go on from the position of the replica"),
            Self::Conditional => formatter.write_str("a page of a replica has no second arm"),
            Self::Malformed => formatter.write_str("the stored position of the replica is malformed"),
            Self::Read(error) => fmt::Display::fmt(error, formatter),
            Self::Submit(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for InstallError {}

fn table() -> TableName { TableName { schema: "sys".to_owned(), name: "replica_position".to_owned() } }

pub(crate) fn is_named(request: &Submit) -> bool { request.tables().contains(&table()) }

fn definition() -> Mutation {
    let column = |name: &str| ColumnDef { name: name.to_owned(), ty: ColumnType::Binary, nullable: false, backfill: None };
    Mutation::Define(TableDef {
        table: table(), columns: vec![column(CUT), column(CURSOR)], indexes: Vec::new(), valid_mode: false.into(),
        expires: false, place_by: None, domain: None, rewind_exempt: false,
    })
}

fn put(position: &Position) -> Mutation {
    let value = |bytes: &[u8]| Term::Value(Value::Binary(bytes.to_vec()));
    Mutation::Put {
        table: table(),
        row: PutRow {
            id: ROW.to_vec(), place: ROW.to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
            columns: BTreeMap::from([(CUT.to_owned(), value(&position.cut)), (CURSOR.to_owned(), value(&position.cursor))]),
            bound_debits: Default::default(),
        },
    }
}

/// `None` where no page was ever installed, and the inner `None` where the table has no row.
async fn stored(database: &MemoryDatabase) -> Result<Option<Option<Position>>, InstallError> {
    let cut = database.cut();
    let definition = GlobalRef::Definition(table());
    let known = database.global_generations_at(cut.basis, std::slice::from_ref(&definition), &ScopeFilter::Unrestricted)
        .map_err(InstallError::Read)?;
    if known.entries.iter().all(|(_, version)| version.is_none()) { return Ok(None); }
    let query = Query {
        predicate: Predicate {
            table: table(), places: [ROW.to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
        },
        shape: Shape::Rows { project: Projection::All, order: Vec::new(), limit: 1, after: None },
        staged: Default::default(), section_after: None,
    };
    let read = database.read(
        &[query], Some(cut.basis.position()), &ScopeFilter::Unrestricted, usize::MAX, cut.system_time, None,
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

fn storage(error: std::io::Error) -> InstallError { InstallError::Submit(SubmitError::Storage(error)) }

impl EmbeddedDatabase {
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
        match replica_step::admission(rows.alternative.is_some(), is_named(&rows)) {
            Admission::Open => {}
            Admission::Conditional => return Err(InstallError::Conditional),
            Admission::Reserved => return Err(InstallError::Submit(SubmitError::Reserved)),
        }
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
        self.decide(&rows, principal, &DecisionScope::unrestricted()).map_err(InstallError::Submit)
    }
}
