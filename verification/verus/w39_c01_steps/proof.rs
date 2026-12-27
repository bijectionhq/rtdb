#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/query/join_read/join_read_step.rs"]
mod join_read_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog/pages/series_catalog/series_catalog_step.rs"]
mod series_catalog_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/values/values_step.rs"]
mod values_step;
#[path = "../../../rust/crates/client-api/src/view/view_step.rs"]
mod view_step;
#[path = "../../../rust/crates/client/src/arrow/arrow_w39_step.rs"]
mod arrow_w39_step;
#[path = "../../../rust/crates/embedded/src/session/session_w40_step.rs"]
mod session_w40_step;
#[path = "../../../rust/crates/typed-model/src/read/series/series_w40_step.rs"]
mod series_w40_step;
#[path = "../../../rust/crates/typed-model/src/read/series/step.rs"]
mod step;

mod laws;

fn main() {}
