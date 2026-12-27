//! The operational marker and the presence of a database identity are independent.

use crate::service_w45_step::{LookupResult, identity, marked};
use vstd::prelude::*;

verus! {

proof fn unmarked_lookup_identifies_only_an_index<T>(result: LookupResult<T>)
    requires !marked(result),
    ensures
        identity(result) is Some <==> result is Indexed,
        identity(result) is None <==> result is RecoveryCertificate,
{
    match result {
        LookupResult::Indexed(_) | LookupResult::RecoveryCertificate => {},
        LookupResult::ErasureStatus(_) | LookupResult::RetainedFloor(_) | LookupResult::RestorableFloors(_)
        | LookupResult::RetainedFootprint | LookupResult::TableStorageTotals => {},
    }
}

proof fn unnamed_operational_lookup_is_an_aggregate<T>(result: LookupResult<T>)
    requires marked(result),
    ensures
        identity(result) is None <==> (result is RetainedFootprint || result is TableStorageTotals),
        identity(result) is Some <==> (result is ErasureStatus || result is RetainedFloor || result is RestorableFloors),
{
    match result {
        LookupResult::Indexed(_) | LookupResult::RecoveryCertificate => {},
        LookupResult::ErasureStatus(_) | LookupResult::RetainedFloor(_) | LookupResult::RestorableFloors(_)
        | LookupResult::RetainedFootprint | LookupResult::TableStorageTotals => {},
    }
}

}
