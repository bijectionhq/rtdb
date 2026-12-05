use rtdb_types::store::scope::StoreScope;
use rtdb_types::store::read::KeyRange;
use rtdb_native_api::error;
use rtdb_value::error::{Anomaly, AnomalyCategory};
use tonic::Status;

use crate::v1 as proto;

fn range(range: proto::KeyRange) -> Result<KeyRange, Status> {
    let range = KeyRange { start: range.start, end: range.end };
    range.check().map_err(error::anomaly)?;
    Ok(range)
}

pub fn ranges(ranges: Vec<proto::KeyRange>) -> Result<Vec<KeyRange>, Status> {
    ranges.into_iter().map(range).collect()
}

/// Refuse unless `scope` (none for an unscoped principal) admits `admitted`.
pub fn within(scope: Option<&StoreScope>, admitted: impl FnOnce(&StoreScope) -> bool) -> Result<(), Status> {
    if scope.is_none_or(admitted) {
        return Ok(());
    }
    Err(error::anomaly(Anomaly::new(
        AnomalyCategory::Forbidden,
        "rtdb.store/outside-grant",
        "The store grant's scope does not cover the request's keys",
    )))
}

pub fn reads_within(scope: Option<&StoreScope>, ranges: &[KeyRange]) -> Result<(), Status> {
    within(scope, |scope| ranges.iter().all(|range| scope.admits_read(&range.start, range.end.as_deref())))
}

pub fn database_id(bytes: &[u8]) -> Result<[u8; 16], Status> {
    bytes.try_into().map_err(|_| error::incorrect("A store database id has 16 bytes"))
}

