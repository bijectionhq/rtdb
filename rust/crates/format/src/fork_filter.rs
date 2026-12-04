use prost::{Message, Oneof};
use rtdb_types::lineage::ForkFilter;
use rtdb_types::Result;

#[derive(Message)]
pub(crate) struct WireForkFilter {
    #[prost(oneof = "Selection", tags = "1, 2")]
    selection: Option<Selection>,
}

#[derive(Oneof)]
enum Selection {
    #[prost(bytes, tag = "1")]
    Prefix(Vec<u8>),
    #[prost(message, tag = "2")]
    Range(ForkKeyRange),
}

#[derive(Message)]
struct ForkKeyRange {
    #[prost(bytes, tag = "1")]
    start: Vec<u8>,
    #[prost(bytes, optional, tag = "2")]
    end: Option<Vec<u8>>,
}

impl TryFrom<&ForkFilter> for WireForkFilter {
    type Error = rtdb_types::Anomaly;

    fn try_from(filter: &ForkFilter) -> Result<Self> {
        filter.check()?;
        let selection = match filter {
            ForkFilter::Prefix(key) => Selection::Prefix(key.clone()),
            ForkFilter::Range { start, end } => Selection::Range(ForkKeyRange { start: start.clone(), end: end.clone() }),
        };
        Ok(Self { selection: Some(selection) })
    }
}

impl TryFrom<WireForkFilter> for ForkFilter {
    type Error = rtdb_types::Anomaly;

    fn try_from(wire: WireForkFilter) -> Result<Self> {
        let filter = match wire.selection {
            Some(Selection::Prefix(key)) => Self::Prefix(key),
            Some(Selection::Range(range)) => Self::Range { start: range.start, end: range.end },
            None => return Err(crate::db_log::invalid("A fork filter requires a key prefix or range")),
        };
        filter.check().map_err(|_| crate::db_log::invalid("A fork range's end must lie above its start"))?;
        Ok(filter)
    }
}

pub fn encode(filter: &ForkFilter) -> Result<Vec<u8>> {
    Ok(WireForkFilter::try_from(filter)?.encode_to_vec())
}

pub fn decode(bytes: &[u8]) -> Result<ForkFilter> {
    WireForkFilter::decode(bytes).map_err(|error| crate::db_log::invalid(error.to_string()))?.try_into()
}
