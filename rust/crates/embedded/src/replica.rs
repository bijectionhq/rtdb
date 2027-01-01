//! Where a replica stands in the database that it copies.
//!
//! The applied cut and the scoped cursor are one row of the data database, and the decision that puts the rows of a page
//! writes that row too. So they are durable together or not at all, and a replica never asks a second store how far it is.
//! After an unknown outcome the next opening reads the row, which says whether the page is there.
//!
//! Both are the bytes that the source gave. Neither has an erasure epoch: what an erase removes, it removes from the rows.
use std::{collections::BTreeMap, fmt};

use rtdb_read::{filter::{Predicate, ValidSelect}, query::{Answer, Projection, Query, Shape}};
use rtdb_submit::submit::{Mutation, PutRow, Submit, Term};
use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, TableName, Value};
use crate::{engine::Engine, local::SubmitError as LocalSubmitError};
use rtdb_domain::scope::ScopeFilter;
use rtdb_value::error::Anomaly;

use rtdb_client_api::SubmitError;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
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

pub(crate) fn admit_rows(request: &Submit) -> Result<(), LocalSubmitError> {
    match replica_step::admission(request.tables().contains(&table())) {
        Admission::Open => Ok(()),
        Admission::Reserved => Err(LocalSubmitError::Reserved),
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
            key: rtdb_schema::model::PrimaryKey { prefix: ROW.to_vec(), suffix: ROW.to_vec() }, units: Default::default(), valid_from: None, valid_to: None, expires: None,
            columns: BTreeMap::from([(CUT.to_owned(), value(&position.cut)), (CURSOR.to_owned(), value(&position.cursor))]),

        },
    }
}

fn has_position_table(database: &Engine) -> bool {
    let name = table().table_ref();
    let definition = database.head().meta.definition_at_version(&name, database.cut().basis.version()).map(|entry| entry.dropped);
    replica_step::has_definition(definition)
}

fn position_query() -> Query {
    Query {
        predicate: Predicate {
            table: table(), partition_in: [ROW.to_vec()].into(), partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
        },
        shape: Shape::Rows { project: Projection::All, order: Vec::new(), limit: 1, after: None },
        staged: Default::default(), section_after: None,
    }
}

/// `None` where no page was ever installed, and the inner `None` where the table has no row.
pub(crate) async fn stored(database: &Engine) -> Result<Option<Option<Position>>, InstallError> {
    if !has_position_table(database) { return Ok(None); }
    read_position(database).await.map(Some)
}

async fn read_position(database: &Engine) -> Result<Option<Position>, InstallError> {
    let cut = database.cut();
    let query = position_query();
    let read = database.read(
        &[query], Some(cut.basis.position()), &ScopeFilter::Database, usize::MAX, cut.system_time, None,
    ).await.map_err(|refusal| InstallError::Read(refusal.reason))?;
    let Some(Answer::Rows { rows, .. }) = read.result.answers.into_iter().next().map(|answer| answer.answer) else {
        return Err(InstallError::Malformed);
    };
    let Some((mut row, _)) = rows.into_iter().next() else { return Ok(None) };
    replica_step::both(bytes(row.columns.remove(CUT)), bytes(row.columns.remove(CURSOR)))
        .map(|(cut, cursor)| Some(Position { cut, cursor })).ok_or(InstallError::Malformed)
}

fn bytes(value: Option<Value>) -> Option<Vec<u8>> {
    match value {
        Some(Value::Binary(bytes)) => Some(bytes),
        _ => None,
    }
}

pub(crate) fn position_of(stored: Option<Option<Position>>) -> Option<Position> {
    replica_step::position_of(stored)
}

/// A page checked against the guarded position, ready to build its submission.
pub(crate) struct AdmittedPage {
    position: Position,
    rows: Submit,
    defines: bool,
}

impl Page {
    pub(crate) fn admit(self, stored: Option<Option<Position>>) -> Result<AdmittedPage, InstallError> {
        let Page { after, position, rows } = self;
        let (defined, current) = replica_step::page_basis(stored);
        let defines = match replica_step::turn(current == after, defined) {
            Turn::Elsewhere => return Err(InstallError::Elsewhere { position: current }),
            Turn::Define => true,
            Turn::GoOn => false,
        };
        Ok(AdmittedPage { position, rows, defines })
    }
}

impl AdmittedPage {
    pub(crate) fn into_submission(mut self) -> Submit {
        // Behind the rows, so that a refusal counts the operations as the page has them.
        self.rows.ops = replica_step::append_position(self.rows.ops, self.defines.then(definition), put(&self.position));
        self.rows
    }
}

#[cfg(test)]
mod tests {
    use super::replica_step::{append_position, has_definition, page_basis};

    #[test]
    fn only_a_missing_table_needs_a_definition_even_without_a_position() {
        assert_eq!(page_basis::<u8>(None), (false, None));
        assert_eq!(page_basis::<u8>(Some(None)), (true, None));
        assert_eq!(page_basis(Some(Some(7))), (true, Some(7)));
    }

    #[test]
    fn position_follows_the_original_operations_and_any_definition() {
        assert_eq!(append_position(vec![1, 2], Some(3), 4), vec![1, 2, 3, 4]);
        assert_eq!(append_position(vec![1, 2], None, 4), vec![1, 2, 4]);
        assert_eq!(append_position(vec![], None, 4), vec![4]);
    }

    #[test]
    fn only_a_live_definition_requires_a_position_read() {
        assert!(!has_definition(None));
        assert!(!has_definition(Some(true)));
        assert!(has_definition(Some(false)));
    }
}
