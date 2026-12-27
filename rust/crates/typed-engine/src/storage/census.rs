//! One page of the places that a table retains, over the occupancy that a store holds at the captured cut.

use std::{future::Future, num::NonZeroUsize};

use rtdb_index::occupancy::Frontier;
use rtdb_index_witness::witness::PlaceCensusHold;
use rtdb_value::{error::Result, index_key::KeyRange, order_time::OrderTime};

use crate::{
    place_census::{Census, CensusWitness, Cursor, ObservedPage},
    read::ReadReport,
};

/// A table that a store admitted for a census: it stands at the cut, and the reader has authority over every row of it.
pub trait TypedCensusSource: Sync {
    fn census(&self) -> Census<'_>;
    /// The floor of the retained history, which a cursor without a hold is bound to.
    fn retained_floor(&self) -> [u8; 8];
    /// Commits to the parts that hold the occupancy. A cursor without a hold ends when they change.
    fn inventory(&self) -> [u8; 32];
    /// Offers `frontier` every posting of `range` through the cut that no closed unit hides, one ordered run at a time.
    fn offer_occupancy(&self, range: &KeyRange, generation: u64, frontier: &mut Frontier) -> impl Future<Output = Result<()>> + Send;
    fn seal_cursor(&self, cursor: Cursor) -> impl Future<Output = Result<Vec<u8>>> + Send;
    fn seal_witness(&self, witness: CensusWitness) -> impl Future<Output = Result<Vec<u8>>> + Send;
    /// The order time of the head that produces the page.
    fn order_time(&self) -> Option<OrderTime>;
}

/// The page that a caller asked for, with its named hold and its cursor opened.
pub struct CensusRead<'a> {
    pub hold: Option<&'a PlaceCensusHold>,
    pub resume: Option<&'a Cursor>,
    pub limit: NonZeroUsize,
}

pub async fn page<S: TypedCensusSource>(source: &S, read: CensusRead<'_>, report: &ReadReport) -> Result<ObservedPage> {
    let census = source.census();
    let generation = census.generation;
    let window = match read.hold {
        Some(hold) => census.held_window(read.resume, hold, read.limit)?,
        None => census.window(read.resume, source.retained_floor(), source.inventory(), read.limit)?,
    };
    let mut frontier = window.frontier();
    source.offer_occupancy(window.range(), generation, &mut frontier).await?;
    let page = window.finish(frontier.extents())?;
    let page = page.seal(|cursor| source.seal_cursor(cursor), |witness| source.seal_witness(witness)).await?;
    Ok(ObservedPage { page, order_time: source.order_time(), custody_edep: report.evidence().cover })
}
