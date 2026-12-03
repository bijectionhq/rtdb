use rtdb_index::fold_meta::{AttachedConfig, FoldMeta, FoldMetaEffect};

use super::*;

#[async_trait]
pub trait DatabaseEffects: Send + Sync {
    fn check_db_op(&self, operation: &DbOp) -> Result<()>;
    async fn apply_db_op(&self, operation: &DbOp) -> Result<()>;
    fn secondary_databases(&self) -> Result<BTreeMap<String, DatabaseConfig>>;
}

/// The fold effect a committed database operation applies to the default database's metadata.
pub(super) fn fold_effect(operation: &DbOp) -> Result<FoldMetaEffect> {
    Ok(match operation {
        DbOp::AttachDatabase(message) => FoldMetaEffect::AttachDatabase {
            name: operation_name(message.db_name.as_deref())?,
            config: AttachedConfig(message.config.clone().ok_or_else(|| Anomaly::incorrect("xtdb/invalid-db-op", "Database attachment has no configuration"))?),
        },
        DbOp::DetachDatabase(message) => FoldMetaEffect::DetachDatabase { name: operation_name(message.db_name.as_deref())? },
    })
}

fn operation_name(name: Option<&str>) -> Result<String> {
    name.filter(|name| !name.is_empty()).map(str::to_owned).ok_or_else(|| Anomaly::incorrect("xtdb/invalid-db-op", "Database operation has no name"))
}

/// Checks `operation` against the operations staged ahead of it, then against the attached set `meta` folds.
pub(super) fn check_db_op(
    effects: &dyn DatabaseEffects,
    resolver: &TxResolver,
    meta: &FoldMeta,
    operation: &DbOp,
) -> Result<()> {
    let name = match operation {
        DbOp::AttachDatabase(message) => message.db_name.as_deref(),
        DbOp::DetachDatabase(message) => message.db_name.as_deref(),
    }
    .unwrap_or_default();
    match (operation, resolver.staged_db_op(name)) {
        (DbOp::AttachDatabase(_), Some(DbOp::AttachDatabase(_))) => Err(Anomaly::new(
            AnomalyCategory::Conflict,
            "xtdb/db-exists",
            "Database already exists",
        )
        .with_context("db-name", name.into())),
        (DbOp::AttachDatabase(_), Some(DbOp::DetachDatabase(_))) => Err(Anomaly::new(
            AnomalyCategory::Conflict,
            "xtdb/db-being-detached",
            "Database is still being detached",
        )
        .with_context("db-name", name.into())),
        (DbOp::DetachDatabase(_), Some(DbOp::AttachDatabase(_))) => Ok(()),
        (DbOp::DetachDatabase(_), Some(DbOp::DetachDatabase(_))) => Err(Anomaly::new(
            AnomalyCategory::NotFound,
            "xtdb/no-such-db",
            "Database does not exist",
        )
        .with_context("db-name", name.into())),
        (_, None) => {
            meta.apply(fold_effect(operation)?)?;
            effects.check_db_op(operation)
        }
    }
}
