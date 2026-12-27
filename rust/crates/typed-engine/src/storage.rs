//! The storage port of the typed engine: what a store gives for an operation, at one admitted cut.
//!
//! The embedded database serves it over its retained memory and the hosted database over persisted pages. The evaluation, the
//! bounds of a page, the account of the work and the order of the steps are here once, so both answer a question in the same
//! way. A store captures its cut, checks its own retention and seals its own tokens.

pub mod census;

pub use census::{CensusRead, TypedCensusSource};

use rtdb_value::error::Result;
use std::future::Future;

use crate::{place_census::ObservedPage, read::ReadReport};

/// The captured views of one store. An operation names a store and takes the view that it needs, so no store has a page of
/// its own.
pub trait TypedStoragePort {
    type Census<'a>: TypedCensusSource;

    /// Reads one page of the places that a table retains.
    fn census<'a>(
        source: &Self::Census<'a>, read: CensusRead<'_>, report: &ReadReport,
    ) -> impl Future<Output = Result<ObservedPage>> {
        census::page(source, read, report)
    }
}
