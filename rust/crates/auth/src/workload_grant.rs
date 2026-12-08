//! The managed provisioning grant an OIDC issuer serves as the UserInfo claim [`WORKLOAD_GRANT_CLAIM`].
//!
//! A version [`WORKLOAD_GRANT_VERSION`] grant names one audience, database, pool, writer epoch, operation set and
//! exclusive expiry, and the typed tables (`schema.name`) its principal may read and write.
//! The principal it admits is served only by the typed data surface: a read or a change poll of a read table and a
//! submission whose writes, definitions and drops name only write tables.
//! Any other version, a field this module does not name, or fields that disagree are refused.

use std::collections::BTreeSet;

use rtdb_trust::rights::{Right, RightSet};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::TableRef, timestamp::Timestamp};
use serde::Deserialize;
use serde_json::Value;

/// The UserInfo claim that carries a workload grant.
pub const WORKLOAD_GRANT_CLAIM: &str = "rtdb_workload_grant";

/// The one grant version admitted: store provisioning over typed tables.
pub const WORKLOAD_GRANT_VERSION: u32 = 9;

/// The longest table name a grant names, in bytes, as the typed table model bounds it.
const MAX_NAME_BYTES: usize = 63;

/// The typed tables a workload grant reads and writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableScope {
    reads: BTreeSet<TableRef>,
    writes: BTreeSet<TableRef>,
}

impl TableScope {
    pub fn new(reads: impl IntoIterator<Item = TableRef>, writes: impl IntoIterator<Item = TableRef>) -> Self {
        Self { reads: reads.into_iter().collect(), writes: writes.into_iter().collect() }
    }

    pub fn reads(&self, table: &TableRef) -> bool {
        self.reads.contains(table)
    }

    pub fn writes(&self, table: &TableRef) -> bool {
        self.writes.contains(table)
    }

    pub(crate) fn memory_bytes(&self) -> usize {
        self.reads.iter().chain(self.writes.iter()).fold(0usize, |bytes, table| {
            bytes.saturating_add(table.schema.capacity()).saturating_add(table.table.capacity()).saturating_add(64)
        })
    }
}

/// An admitted workload grant: its database, writer binding, rights, expiry and tables.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkloadScope {
    pub database: String,
    pub database_id: [u8; 16],
    pub grant_id: [u8; 16],
    pub pool: String,
    pub writer_epoch: u64,
    pub rights: RightSet,
    pub expires_at: Timestamp,
    pub tables: TableScope,
}

impl WorkloadScope {
    /// Admits a typed call on `database_id` that reads `reads` and writes `writes` at `now`: the grant is unexpired,
    /// names the database, holds the right each side needs, and names every table on its side.
    pub fn authorize_tables<'a>(
        &self,
        database_id: [u8; 16],
        reads: impl IntoIterator<Item = &'a TableRef>,
        writes: impl IntoIterator<Item = &'a TableRef>,
        now: Timestamp,
    ) -> Result<()> {
        if now >= self.expires_at {
            return Err(refused("The workload grant has expired"));
        }
        if database_id != self.database_id {
            return Err(refused("The workload grant names another database"));
        }
        for table in reads {
            if !self.rights.contains(Right::Read) || !self.tables.reads(table) {
                return Err(refused(format!("The workload grant does not read table {}.{}", table.schema, table.table)));
            }
        }
        for table in writes {
            if !self.rights.contains(Right::Write) || !self.tables.writes(table) {
                return Err(refused(format!("The workload grant does not write table {}.{}", table.schema, table.table)));
            }
        }
        Ok(())
    }

    pub(crate) fn memory_bytes(&self) -> usize {
        self.database.capacity().saturating_add(self.pool.capacity()).saturating_add(self.tables.memory_bytes())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    version: u32,
    audience: String,
    database: String,
    database_id: [u8; 16],
    grant_id: [u8; 16],
    expires_at_micros: i64,
    scope: GrantScope,
    store_provisioning: StoreProvisioning,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GrantScope {
    audience: String,
    pool: String,
    database_id: [u8; 16],
    writer_epoch: u64,
    ops: Vec<Operation>,
    expiry: i64,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "kebab-case")]
enum Operation {
    Read,
    Submit,
}

#[derive(Deserialize)]
#[serde(tag = "role", rename_all = "kebab-case", deny_unknown_fields)]
enum StoreProvisioning {
    InstallDeclarations { database_id: [u8; 16], writer_epoch: u64, scope: StoreScope },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StoreScope {
    reads: Vec<String>,
    writes: Vec<String>,
}

/// The grant `claim` carries for an issuer configured with `audience`, unexpired at `now`.
/// A grant requires a configured audience and names it, in its own and its scope's audience.
pub(crate) fn admit(claim: &Value, audience: Option<&str>, now: Timestamp) -> Result<WorkloadScope> {
    let version = claim.get("version").and_then(Value::as_u64);
    if version != Some(u64::from(WORKLOAD_GRANT_VERSION)) {
        return Err(refused("The workload grant version is not admitted"));
    }
    let grant: Grant = serde_json::from_value(claim.clone()).map_err(|_| refused("The workload grant is malformed"))?;
    let Some(audience) = audience else {
        return Err(refused("A workload grant requires a configured OIDC audience"));
    };
    let StoreProvisioning::InstallDeclarations { database_id, writer_epoch, scope: tables } = grant.store_provisioning;
    let scope = grant.scope;
    let ops = scope.ops.iter().copied().collect::<BTreeSet<_>>();
    let consistent = grant.version == WORKLOAD_GRANT_VERSION
        && grant.audience == audience
        && scope.audience == audience
        && !grant.database.is_empty()
        && !scope.pool.is_empty()
        && scope.database_id == grant.database_id
        && database_id == grant.database_id
        && writer_epoch == scope.writer_epoch
        && scope.expiry == grant.expires_at_micros
        && !ops.is_empty()
        && ops.len() == scope.ops.len();
    if !consistent {
        return Err(refused("The workload grant fields disagree"));
    }
    if now.0 >= grant.expires_at_micros {
        return Err(refused("The workload grant has expired"));
    }
    let rights = ops.iter().fold(RightSet::NONE, |rights, op| match op {
        Operation::Read => rights.with(Right::Read),
        Operation::Submit => rights.with(Right::Write),
    });
    let reads = tables.reads.iter().map(|table| typed_table(table)).collect::<Result<Vec<_>>>()?;
    let writes = tables.writes.iter().map(|table| typed_table(table)).collect::<Result<Vec<_>>>()?;
    Ok(WorkloadScope {
        database: grant.database,
        database_id: grant.database_id,
        grant_id: grant.grant_id,
        pool: scope.pool,
        writer_epoch,
        rights,
        expires_at: Timestamp(grant.expires_at_micros),
        tables: TableScope::new(reads, writes),
    })
}

/// A typed table written `schema.name`: schema `app` or `sys`, and a lowercase identifier of at most
/// [`MAX_NAME_BYTES`] that does not start with `_`, as the typed table model and Bijection's `TableName` write it.
fn typed_table(qualified: &str) -> Result<TableRef> {
    let invalid = || refused(format!("The workload grant names an invalid table {qualified}"));
    let (schema, name) = qualified.split_once('.').ok_or_else(invalid)?;
    let bytes = name.as_bytes();
    let identifier = !bytes.is_empty()
        && bytes.len() <= MAX_NAME_BYTES
        && bytes[0].is_ascii_lowercase()
        && bytes.iter().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_');
    if !matches!(schema, "app" | "sys") || !identifier {
        return Err(invalid());
    }
    Ok(TableRef::new(schema, name))
}

pub(crate) fn refused(message: impl Into<String>) -> Anomaly {
    Anomaly::new(AnomalyCategory::Forbidden, "rtdb.auth/workload-grant", message)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn grant(version: u32, reads: &[&str], writes: &[&str]) -> Value {
        json!({
            "version": version, "audience": "cell", "database": "tenant", "database_id": [1; 16], "grant_id": [2; 16],
            "expires_at_micros": 100,
            "scope": {"audience": "cell", "pool": "pool", "database_id": [1; 16], "writer_epoch": 3, "ops": ["read", "submit"], "expiry": 100},
            "store_provisioning": {"role": "install-declarations", "database_id": [1; 16], "writer_epoch": 3,
                "scope": {"reads": reads, "writes": writes}},
        })
    }

    fn catalog() -> TableRef {
        TableRef::new("sys", "catalog")
    }

    #[test]
    fn a_version_9_grant_scopes_typed_tables() {
        let scope = admit(&grant(9, &["sys.catalog", "app.orders"], &["sys.catalog"]), Some("cell"), Timestamp(10)).unwrap();
        assert_eq!(scope.database, "tenant");
        assert_eq!(scope.database_id, [1; 16]);
        assert_eq!(scope.pool, "pool");
        assert_eq!(scope.writer_epoch, 3);
        assert_eq!(scope.rights, RightSet::only(Right::Read).with(Right::Write));
        let orders = TableRef::new("app", "orders");
        assert!(scope.authorize_tables([1; 16], [&catalog(), &orders], [&catalog()], Timestamp(10)).is_ok());
        assert!(scope.authorize_tables([1; 16], [], [&orders], Timestamp(10)).is_err(), "a read table is not written");
        assert!(scope.authorize_tables([1; 16], [&TableRef::new("app", "other")], [], Timestamp(10)).is_err());
        assert!(scope.authorize_tables([9; 16], [&catalog()], [], Timestamp(10)).is_err(), "another database");
        assert!(scope.authorize_tables([1; 16], [&catalog()], [], Timestamp(100)).is_err(), "the expiry is exclusive");
    }

    #[test]
    fn every_other_version_is_refused() {
        for version in [0, 7, 8, 10] {
            let error = admit(&grant(version, &["sys.catalog"], &["sys.catalog"]), Some("cell"), Timestamp(10)).unwrap_err();
            assert_eq!(error.code, "rtdb.auth/workload-grant");
        }
    }

    #[test]
    fn byte_prefix_scopes_and_unknown_fields_are_refused() {
        let mut prefixes = grant(9, &[], &[]);
        prefixes["store_provisioning"]["scope"] = json!({"reads": [[1, 2]], "writes": [[1, 2]]});
        assert!(admit(&prefixes, Some("cell"), Timestamp(10)).is_err());
        let mut extra = grant(9, &["sys.catalog"], &["sys.catalog"]);
        extra["writer_epoch"] = json!(3);
        assert!(admit(&extra, Some("cell"), Timestamp(10)).is_err());
    }

    #[test]
    fn table_names_are_qualified_typed_identifiers() {
        for table in ["catalog", "public.catalog", "sys.Catalog", "sys._id", "sys.", "app.a.b"] {
            assert!(admit(&grant(9, &[table], &[]), Some("cell"), Timestamp(10)).is_err(), "{table}");
        }
    }

    #[test]
    fn audience_database_epoch_and_expiry_must_agree() {
        let at = Timestamp(10);
        assert!(admit(&grant(9, &[], &[]), None, at).is_err(), "a grant needs a configured audience");
        assert!(admit(&grant(9, &[], &[]), Some("other"), at).is_err());
        assert!(admit(&grant(9, &[], &[]), Some("cell"), Timestamp(100)).is_err(), "expired");
        let mut database = grant(9, &[], &[]);
        database["store_provisioning"]["database_id"] = json!([3; 16]);
        assert!(admit(&database, Some("cell"), at).is_err());
        let mut epoch = grant(9, &[], &[]);
        epoch["scope"]["writer_epoch"] = json!(4);
        assert!(admit(&epoch, Some("cell"), at).is_err());
        let mut expiry = grant(9, &[], &[]);
        expiry["scope"]["expiry"] = json!(99);
        assert!(admit(&expiry, Some("cell"), at).is_err());
    }

    #[test]
    fn a_read_only_grant_writes_nothing() {
        let mut read_only = grant(9, &["sys.catalog"], &["sys.catalog"]);
        read_only["scope"]["ops"] = json!(["read"]);
        let scope = admit(&read_only, Some("cell"), Timestamp(10)).unwrap();
        assert!(scope.authorize_tables([1; 16], [&catalog()], [], Timestamp(10)).is_ok());
        assert!(scope.authorize_tables([1; 16], [], [&catalog()], Timestamp(10)).is_err());
    }
}
