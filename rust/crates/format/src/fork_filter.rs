use prost::Message;
use rtdb_value::error::Result;
use rtdb_value::lineage::{ForkFilter, ForkKeyRange as LineageForkKeyRange};

#[derive(Message)]
pub(crate) struct WireForkFilter {
    // Tags 1 (prefix) and 2 (single range) were retired at FORMAT 201.
    #[prost(message, repeated, tag = "3")]
    ranges: Vec<ForkKeyRange>,
}

#[derive(Message)]
struct ForkKeyRange {
    #[prost(bytes, tag = "1")]
    start: Vec<u8>,
    #[prost(bytes, optional, tag = "2")]
    end: Option<Vec<u8>>,
}

impl TryFrom<&ForkFilter> for WireForkFilter {
    type Error = rtdb_value::error::Anomaly;

    fn try_from(filter: &ForkFilter) -> Result<Self> {
        filter.check()?;
        let ranges = filter.ranges().iter().map(|range| ForkKeyRange {
            start: range.start.clone(),
            end: range.end.clone(),
        }).collect();
        Ok(Self { ranges })
    }
}

impl TryFrom<WireForkFilter> for ForkFilter {
    type Error = rtdb_value::error::Anomaly;

    fn try_from(wire: WireForkFilter) -> Result<Self> {
        let ranges = wire.ranges.into_iter().map(|range| LineageForkKeyRange {
            start: range.start,
            end: range.end,
        }).collect();
        Self::new(ranges).map_err(|error| crate::log_record::invalid(error.message.unwrap_or_default()))
    }
}
