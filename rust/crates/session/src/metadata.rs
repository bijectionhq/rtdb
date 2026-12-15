//! Passive session port for driver metadata (Pass N §3.1, I09-20, I09-60).
//!
//! Shared by Flight SQL and the native ABI.

/// Static driver/server metadata values shared across Flight SQL and ABI frontends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DriverInfo {
    pub server_name: &'static str,
    pub server_version: &'static str,
    pub sql_version: &'static str,
    pub read_only: bool,
    pub identifier_quote: &'static str,
    pub supports_transactions: bool,
    pub supports_ddl: bool,
}

impl Default for DriverInfo {
    fn default() -> Self {
        Self {
            server_name: "RTDB",
            server_version: env!("CARGO_PKG_VERSION"),
            sql_version: "2011",
            read_only: false,
            identifier_quote: "\"",
            supports_transactions: true,
            supports_ddl: true,
        }
    }
}

/// One table entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableMetadata {
    pub catalog: String,
    pub schema: String,
    pub table: String,
    pub table_type: &'static str,
}
