//! Every lookup carries its database. Only a system lookup is marked operational.

use crate::service_w45_step::{LookupResult, database_id, identity, marked};
use vstd::prelude::*;

verus! {

fn every_lookup_reports_its_database<T>(result: LookupResult<T>) -> (id: T)
    ensures id == identity(result),
{
    database_id(result)
}

proof fn system_queries_are_marked<T>(result: LookupResult<T>)
    ensures
        marked(result) <==> (result is ErasureStatus || result is RetainedFloor),
        match result {
            LookupResult::Indexed(id) | LookupResult::ErasureStatus(id) | LookupResult::RetainedFloor(id) => identity(result) == id,
        },
{
    match result {
        LookupResult::Indexed(_) | LookupResult::ErasureStatus(_) | LookupResult::RetainedFloor(_) => {},
    }
}

}
