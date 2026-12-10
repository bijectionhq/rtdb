//! The live rows a database head counts (Pass B §3.4, TB-37): the census fold over the rows its index holds, owned by
//! the [`crate::history::IndexHead`] so that the host census register derives its tallies from the entry's index fold.
//! Its snapshot is the summary alone: the rows themselves live in the persisted census pages, which the fold driver
//! reads back and installs.

use std::sync::Arc;

use prost::Message;
use rtdb_format::census::CensusRegister;
use rtdb_value::schema::{Schema, SchemaId};
use rtdb_value::{error::Result, timestamp::Timestamp};

use super::{Aggregate, CensusFold, CensusSummary, register::{aggregate_from_proto, aggregate_to_proto, invalid}};
use crate::{proto, schemas::{LIVE_ROWS_SNAPSHOT_ID, LIVE_ROWS_SNAPSHOT_NAME}};

#[derive(Clone, Debug)]
pub struct LiveRows(Arc<CensusFold>);

impl Default for LiveRows {
    /// The live rows of a database that holds none, counted under the ungrouped declaration in force from genesis.
    fn default() -> Self { Self::new(CensusFold::empty(CensusRegister::ungrouped())) }
}

impl LiveRows {
    pub fn new(census: CensusFold) -> Self { Self(Arc::new(census)) }

    /// The census fold over the rows.
    pub fn census(&self) -> &CensusFold { &self.0 }

    /// The census fold over the rows, to advance in place; a shared fold is copied first.
    pub(crate) fn census_mut(&mut self) -> &mut CensusFold { Arc::make_mut(&mut self.0) }

    pub fn aggregate(&self) -> &Aggregate { self.0.aggregate() }

    pub fn time(&self) -> Timestamp { self.0.time() }

    pub fn moment_time(&self) -> Timestamp { self.0.moment_time() }
}

impl PartialEq for LiveRows {
    /// Two live row sets are equal when their summaries are: a restored head holds the summary until its driver
    /// installs the rows.
    fn eq(&self, other: &Self) -> bool { self.0.summary() == other.0.summary() }
}

impl Schema for LiveRows {
    const NAME: &'static str = LIVE_ROWS_SNAPSHOT_NAME;
    const ID: SchemaId = LIVE_ROWS_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::LiveRowsSnapshot {
            time: Some(self.time().0),
            moment_time: Some(self.moment_time().0),
            aggregate: Some(aggregate_to_proto(self.aggregate())),
        }.encode_to_vec())
    }

    /// Refuses any absent field.
    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::LiveRowsSnapshot::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        Ok(Self::new(CensusFold::from(CensusSummary {
            time: Timestamp(snapshot.time.ok_or_else(|| invalid("The live rows snapshot requires its time"))?),
            moment_time: Timestamp(snapshot.moment_time.ok_or_else(|| invalid("The live rows snapshot requires its moment time"))?),
            aggregate: aggregate_from_proto(snapshot.aggregate.ok_or_else(|| invalid("The live rows snapshot requires its aggregate"))?)?,
        })))
    }
}
