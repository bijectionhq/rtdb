use std::{ops::RangeInclusive, sync::Arc};

use prost::Message;
use rtdb_value::{coord::{Cut, Version}, error::Result, schema::{Ancestor, Schema, SchemaId}};

use crate::{
    meta::Map, proto,
    schemas::{POSITIONED_ROW_ADDRESS_HISTORY_ID, ROW_ADDRESS_HISTORY_ID, ROW_ADDRESS_HISTORY_NAME},
    sections::RowAddresses,
};

/// Signed addresses on this owner's version line, independent of its row images and retained log entries.
#[derive(Clone, Debug, Default)]
pub(crate) struct RowAddressHistory(Map<Version, Arc<RowAddresses>>);

impl RowAddressHistory {
    pub(crate) fn is_empty(&self) -> bool { self.0.is_empty() }

    pub(crate) fn record(&mut self, addresses: RowAddresses) {
        // A routing-only ancestor does not authenticate any event positions.
        if addresses.positioned_rows().is_some() || addresses.local_slots().is_some() {
            self.0.insert(addresses.version(), Arc::new(addresses));
        }
    }

    pub(crate) fn range(&self, versions: RangeInclusive<Version>) -> impl Iterator<Item = &RowAddresses> {
        self.0.range(versions).map(|(_, addresses)| addresses.as_ref())
    }

    pub(crate) fn trim_below(&mut self, floor: Version) {
        while let Some((version, _)) = self.0.get_min() {
            if *version >= floor { break; }
            let version = *version;
            self.0.remove(&version);
        }
    }

    pub(crate) fn rewind(&mut self, cap: Version) {
        while let Some((version, _)) = self.0.get_max() {
            if *version <= cap { break; }
            let version = *version;
            self.0.remove(&version);
        }
    }

    pub(crate) fn validate(&self, cut: Cut, floor: Version) -> Result<()> {
        if self.is_empty() || self.0.iter().any(|(version, record)| {
            *version < floor || *version > cut.version() || record.database() != cut.database_id()
        }) {
            return Err(super::invalid("The row address checkpoint lies outside its retained version line"));
        }
        Ok(())
    }
    fn decode(bytes: &[u8], admits_slots: bool) -> Result<Self> {
        let frame = proto::RowAddressHistory::decode(bytes).map_err(|_| super::invalid("Invalid row address checkpoint"))?;
        let mut history = Self::default();
        let mut previous = Version(0);
        for commit in frame.commits {
            let addresses = RowAddresses::from_proto(commit, admits_slots)?;
            let version = addresses.version();
            if version <= previous {
                return Err(super::invalid("The row address checkpoint is out of version order"));
            }
            history.record(addresses);
            previous = version;
        }
        Ok(history)
    }
}

impl Schema for RowAddressHistory {
    const NAME: &'static str = ROW_ADDRESS_HISTORY_NAME;
    const ID: SchemaId = ROW_ADDRESS_HISTORY_ID;
    const ANCESTORS: &'static [Ancestor<Self>] = &[
        Ancestor { id: POSITIONED_ROW_ADDRESS_HISTORY_ID, decode_and_upgrade: |bytes| Self::decode(bytes, false) },
    ];

    fn encode(&self) -> Result<Vec<u8>> {
        let commits = self.0.values().map(|record| record.to_proto()).collect::<Result<_>>()?;
        Ok(proto::RowAddressHistory { commits }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::decode(bytes, true)
    }
}
