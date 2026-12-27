#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client/src/database/database_w40_step.rs"]
mod database_w40_step;
#[path = "../../../rust/crates/typed-model/src/series_axis.rs"]
mod series_axis;
#[path = "../../../rust/crates/typed-model/src/series_query/series_query_w40_step.rs"]
mod series_query_w40_step;
#[path = "../../../rust/crates/typed-model/src/read/series/range/range_w40_step.rs"]
mod range_w40_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog/pages/series/series_w40_step.rs"]
mod series_w40_step;
#[path = "../../../rust/crates/domain/src/typed_tables/typed_tables_w40_step.rs"]
mod typed_tables_w40_step;
#[path = "../../../rust/crates/adapter-api/src/typed/read_admission/read_admission_w40_step.rs"]
mod read_admission_w40_step;

mod laws;

fn main() {}
