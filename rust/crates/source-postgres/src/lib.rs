//! PostgreSQL external source adapter (Pass F §1.2, §1.8, §3.1, §3.3, §3.4, M9, M15, M20,
//! M21, X7, X12–X12'''''').
//!
//! Pure translation layer over `rtdb-outbound`, `rtdb-pg-codec`, `rtdb-record-decode`, and
//! `rtdb-source`. Never depends on `rtdb-tx` or `rtdb-unit-store`. Holds no retry loop, no clock,
//! no Arrow API, no OID-16384 transit, and no `SslMode::Prefer`.

pub mod decoder;
pub mod kind;
pub mod reader;
pub mod settings;
mod value;
pub mod wire;

pub use decoder::{PgColumnDef, PgRelation, PgRowDecoder, PgTuplePayload};
pub use kind::PostgresSourceKind;
pub use settings::PgSourceSettings;
