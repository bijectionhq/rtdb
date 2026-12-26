//! The live rows a database head counts (Pass B §3.4, TB-37): the census fold over the rows its index holds, owned by
//! the [`crate::history::IndexHead`] so that the host census register derives its tallies from the entry's index fold.
//! Its snapshot is the summary alone: the rows themselves live in the persisted census pages, which the fold driver
//! reads back and installs.

use std::sync::Arc;

use prost::Message;
use rtdb_value::census::CensusRegister;
use rtdb_value::schema::{Schema, SchemaId};
use rtdb_value::{error::Result, timestamp::Timestamp};

use super::{Aggregate, CensusFold, CensusSummary, summary::{self, Missing}, register::{aggregate_from_proto, aggregate_to_proto, invalid}};
use crate::{proto, schemas::{LIVE_ROWS_SNAPSHOT_ID, LIVE_ROWS_SNAPSHOT_NAME}};

#[path = "live_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod live_step;

#[derive(Clone, Debug)]
pub struct LiveRows(Arc<CensusFold>);

impl Default for LiveRows {
    /// The live rows of a database that holds none, counted under the ungrouped declaration in force from genesis.
    fn default() -> Self {
        let aggregate = Aggregate::empty(CensusRegister::ungrouped());
        let (time, moment_time, aggregate) = live_step::genesis(aggregate);
        Self::new(CensusFold::from(CensusSummary {
            time: Timestamp(time), moment_time: Timestamp(moment_time), aggregate,
        }))
    }
}

impl LiveRows {
    pub fn new(census: CensusFold) -> Self { Self(Arc::new(census)) }

    /// The census fold over the rows.
    pub fn census(&self) -> &CensusFold { &self.0 }

    /// The census fold over the rows, to advance in place; a shared fold is copied first.
    pub(crate) fn census_mut(&mut self) -> &mut CensusFold { Arc::make_mut(&mut self.0) }

    pub fn aggregate(&self) -> &Aggregate { self.0.aggregate() }

    fn clocks(&self) -> live_step::Clocks {
        live_step::clocks(self.0.time().0, self.0.moment_time().0)
    }

    pub fn time(&self) -> Timestamp { Timestamp(live_step::time(self.clocks())) }

    pub fn moment_time(&self) -> Timestamp { Timestamp(live_step::moment_time(self.clocks())) }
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
        let (time, moment_time, aggregate) = summary::write(self.time().0, self.moment_time().0, aggregate_to_proto(self.aggregate()));
        Ok(proto::LiveRowsSnapshot { time, moment_time, aggregate }.encode_to_vec())
    }

    /// Refuses any absent field.
    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::LiveRowsSnapshot::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        let (time, moment, aggregate) = summary::read(snapshot.time, snapshot.moment_time, snapshot.aggregate)
            .map_err(|missing| invalid(match missing {
                Missing::Time => "The live rows snapshot requires its time",
                Missing::Moment => "The live rows snapshot requires its moment time",
                Missing::Aggregate => "The live rows snapshot requires its aggregate",
            }))?;
        Ok(Self::new(CensusFold::from(CensusSummary {
            time: Timestamp(time),
            moment_time: Timestamp(moment),
            aggregate: aggregate_from_proto(aggregate)?,
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn genesis_matches_an_empty_ungrouped_fold() {
        assert_eq!(LiveRows::default(), LiveRows::new(CensusFold::empty(CensusRegister::ungrouped())));
    }


    #[test]
    fn both_live_clocks_survive_and_each_summary_field_is_required() {
        let mut fields = proto::LiveRowsSnapshot::decode(LiveRows::default().encode().unwrap().as_slice()).unwrap();
        fields.time = Some(i64::MIN);
        fields.moment_time = Some(0);
        let bytes = fields.encode_to_vec();
        let rows = LiveRows::try_decode(&bytes).unwrap();
        assert_eq!((rows.time(), rows.moment_time()), (Timestamp(i64::MIN), Timestamp(0)));
        assert_eq!(rows.encode().unwrap(), bytes);
        for incomplete in [
            proto::LiveRowsSnapshot { time: None, ..fields.clone() },
            proto::LiveRowsSnapshot { moment_time: None, ..fields.clone() },
            proto::LiveRowsSnapshot { aggregate: None, ..fields },
        ] {
            assert_eq!(LiveRows::try_decode(&incomplete.encode_to_vec()).unwrap_err().code, crate::errors::INVALID_SNAPSHOT);
        }
    }
}
