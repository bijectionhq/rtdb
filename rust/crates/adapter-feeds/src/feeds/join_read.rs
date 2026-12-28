//! A join of several tables at one admitted cut.
//!
//! Every page comes from [`read_typed_at`] over one head, one cut and one scope, so a joined row was admitted, masked and
//! checked for visibility as any other row of a typed read. The caller fences the delivery of the answer.

use rtdb_typed_model::{model::Row, query::{join_read::{JoinAnswer, JoinQuery}, Answer, Query}};
use rtdb_typed_engine::{query::join_read::{read_join, JoinPage, JoinPages}, read::ReadReport};
use rtdb_typed_model::workspace::Account;
use rtdb_budget::admission::Admission;
use {rtdb_storage_encoding::coord::TimedCut as Cut, rtdb_value::error::Result, rtdb_domain::scope::ScopeFilter};

use super::{TypedReadOptions, read_typed_at};
use crate::{errors::broken_read, read_capture::CapturedHead, read_files::{DatabaseFiles, ReadBudget}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_read_step;

struct HeldPages<'a> {
    head: &'a CapturedHead,
    storage: &'a DatabaseFiles,
    cut: Cut,
    scope: &'a ScopeFilter,
    /// Of the read that the join belongs to, so that its evidence covers every table that the join looked at.
    report: &'a ReadReport,
    /// What the join holds, in the memory that the node gives to reads. Each page has a budget of its own.
    budget: ReadBudget,
}

impl JoinPages for HeldPages<'_> {
    async fn page(&mut self, query: Query) -> Result<JoinPage> {
        let page = read_typed_at(
            self.head, self.storage, &[query], self.cut, self.scope, TypedReadOptions::default(), None, self.report,
        ).await?;
        let answered = page.answers.into_iter().next().ok_or_else(|| broken_read("A join page has no answer"))?;
        let Answer::Rows { rows, resume } = answered.answer else {
            return Err(broken_read("A join page is not a page of rows"));
        };
        let rows: Vec<Row> = rows.into_iter().map(|(row, _)| row).collect();
        Ok(JoinPage { def: answered.def, rows, resume })
    }

    fn fund(&mut self, peak: u64) -> Result<()> {
        match join_read_step::uncharged(peak, self.budget.charged()) {
            Some(more) => self.budget.charge(more),
            None => Ok(()),
        }
    }

    async fn pause(&mut self) { tokio::task::yield_now().await }
}

/// The answer, and the memory that it is held against until it is on its way.
pub async fn read_join_at(
    head: &CapturedHead, storage: &DatabaseFiles, join: &JoinQuery, cut: Cut, scope: &ScopeFilter,
    report: &ReadReport,
) -> Result<(JoinAnswer, ReadBudget)> {
    let mut pages = HeldPages { head, storage, cut, scope, report, budget: storage.read_budget()? };
    let answer = read_join(&mut pages, join, Account::default()).await?;
    Ok((answer, pages.budget))
}
