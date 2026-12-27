//! The storage port of the typed engine: what a store gives for an operation, at one admitted cut.
//!
//! The embedded database serves it over its retained memory and the hosted database over persisted pages. The evaluation, the
//! bounds of a page, the account of the work and the order of the steps are here once, so both answer a question in the same
//! way. A store captures its cut, checks its own retention and seals its own tokens.

pub mod batch;
pub mod census;
pub mod feed;

pub use batch::{DirectAnswer, DirectRead, Evaluated, Redemption, TypedBatch, TypedReadView};
pub use census::{CensusRead, TypedCensusSource};
pub use feed::{FeedSpan, TypedChangeStream};

use rtdb_typed_model::{query::Query, read::OwnerSectionSource};
use rtdb_value::error::Result;
use std::future::Future;

use crate::{place_census::ObservedPage, read::{ReadReport, ReadResult}};

/// The captured views of one store. An operation names a store and takes the view that it needs, so no store has an
/// evaluation or a page of its own.
pub trait TypedStoragePort {
    type View<'a>: TypedReadView;
    type Census<'a>: TypedCensusSource;
    type Changes<'a>: TypedChangeStream;

    /// Answers `queries` at the cut of `view`.
    fn read<'a>(
        view: &mut Self::View<'a>, budget: &mut <Self::View<'a> as OwnerSectionSource>::Budget, batch: &TypedBatch<'_>, queries: &[Query],
    ) -> impl Future<Output = Result<Evaluated>> {
        batch::evaluate(view, budget, batch, queries)
    }

    /// Answers the one query that redeems a recorded count, with a page of its contributors.
    fn redeem<'a>(
        view: &mut Self::View<'a>, budget: &mut <Self::View<'a> as OwnerSectionSource>::Budget, batch: &TypedBatch<'_>,
        redemption: &mut Redemption<'_>,
    ) -> impl Future<Output = Result<ReadResult>> {
        batch::redeem(view, budget, batch, redemption)
    }

    /// Reads one page of the places that a table retains.
    fn census<'a>(
        source: &Self::Census<'a>, read: CensusRead<'_>, report: &ReadReport,
    ) -> impl Future<Output = Result<ObservedPage>> {
        census::page(source, read, report)
    }

    /// Reads one page of a change feed.
    fn changes<'a>(stream: Self::Changes<'a>) -> impl Future<Output = Result<feed::Span<Self::Changes<'a>>>> {
        feed::page(stream)
    }
}
