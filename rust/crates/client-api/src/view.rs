//! A maintained view of one scope, read over [`Database::read`], so that every database answers it alike.
use rtdb_read::{filter::Predicate, query::{Answer, Query, Shape}, read::AdapterRow, view::{ViewContent, ViewDef, ViewKind}};
use rtdb_schema::model::Value;
use {rtdb_value::error::{Anomaly, FaultKind, Kind}, rtdb_domain::table_versions::{ObservedVersions, VersionExpectation}};

use crate::{Answered, Ask, Continuation, Database, ReadAt, ReadRequest, VerifiedCut, Verify, invalid};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod view_step;

/// One scope of one view.
#[derive(Clone, Debug, PartialEq)]
pub struct ViewRequest {
    pub at: ReadAt,
    pub view: ViewDef,
    /// The table, the places and the valid time. Its filter stays empty.
    pub selected: Predicate,
    /// A value for each column of the view's scope, in their order.
    pub scope: Vec<Value>,
    /// As [`ReadRequest::expect_versions`].
    pub expect_versions: Option<VersionExpectation>,
    /// As [`ReadRequest::verify`].
    pub verify: Verify,
}

impl ViewRequest {
    /// Select any edit that can change the view, including edits that remove a row from its scope.
    pub fn selection(&self) -> Result<crate::interest::Selection, Anomaly> {
        let query = self.view.query(self.selected.clone(), &self.scope)?;
        Ok(crate::interest::Selection::of(query.predicate, crate::interest::ChangeProjection::Ids))
    }

    fn asking(&self, at: ReadAt, ask: Ask) -> ReadRequest {
        ReadRequest { at, asks: vec![ask], expect_versions: self.expect_versions.clone(), verify: self.verify, ..Default::default() }
    }
}

type Told = Answer<AdapterRow, Continuation, ()>;

/// What a view holds at a cut. Its other fields are those of a [`crate::ReadPage`].
#[derive(Clone, Debug, PartialEq)]
pub struct ViewPage {
    pub cut: crate::Cut,
    pub versions: Option<ObservedVersions>,
    pub verified: Option<VerifiedCut>,
    pub content: ViewContent<AdapterRow>,
}

/// [`Database::read_view`], over the reads of `database`.
pub(crate) async fn read(database: &(impl Database + ?Sized), request: &ViewRequest) -> Result<ViewPage, Anomaly> {
    let view = &request.view;
    let query = view.query(request.selected.clone(), &request.scope)?;
    let page = database.read(&request.asking(request.at, query.clone().into())).await?;
    finish_view(database, request, query, page).await
}

async fn finish_view(
    database: &(impl Database + ?Sized), request: &ViewRequest, query: Query, mut page: crate::ReadPage,
) -> Result<ViewPage, Anomaly> {
    let view = &request.view;
    let Answered { def, answer, .. } = page.answers.pop().ok_or_else(broken)?;
    // The rows alone would answer as well, and take a scan of the whole scope for it.
    if !view.is_kept_by(&def) {
        return Err(invalid(&format!("Table {} does not keep the view {}", def.table, view.name)));
    }
    let answer = match view.kind {
        ViewKind::TopK { limit, .. } => top(database, request, ReadAt::Exact(page.cut.basis.version()), query, limit as usize, answer).await?,
        ViewKind::Sum { .. } | ViewKind::Distinct { .. } => answer,
    };
    let content = view.content(answer).ok_or_else(broken)?;
    Ok(ViewPage { cut: page.cut, versions: page.versions, verified: page.verified, content })
}

/// Goes on at the cut of the first page, because a page can end at its work or its bytes before it has every row.
async fn top(
    database: &(impl Database + ?Sized), request: &ViewRequest, at: ReadAt, mut query: Query, limit: usize, mut answer: Told,
) -> Result<Told, Anomaly> {
    let mut best = Vec::new();
    loop {
        let Some(after) = append_view_rows(answer, &mut best, &mut query)? else { break };
        if view_step::is_filled(best.len(), limit) { break; }
        let mut page = database.read(&request.asking(at, Ask { query: query.clone(), after })).await?;
        answer = page.answers.pop().ok_or_else(broken)?.answer;
    }
    best.truncate(limit);
    Ok(Answer::Rows { rows: best, resume: None })
}

fn set_rows_cursor(query: &mut Query, resume: rtdb_read::filter::Keyset) -> Result<(), Anomaly> {
    let Shape::Rows { after, .. } = &mut query.shape else { return Err(broken()) };
    *after = Some(resume);
    Ok(())
}

fn append_view_rows(answer: Told, best: &mut Vec<AdapterRow>, query: &mut Query) -> Result<Option<Option<Continuation>>, Anomaly> {
    match answer {
        Answer::Rows { rows, resume } => {
            best.extend(rows);
            let Some(resume) = resume else { return Ok(None) };
            set_rows_cursor(query, resume)?;
            Ok(Some(None))
        }
        Answer::SectionRows { rows, resume } => {
            best.extend(rows);
            Ok(Some(Some(resume)))
        }
        _ => Err(broken()),
    }
}

fn broken() -> Anomaly {
    Anomaly::from_code(Kind::Fault(FaultKind::Internal).code(), "The database answered a view with something else")
}

#[cfg(test)]
mod tests;
