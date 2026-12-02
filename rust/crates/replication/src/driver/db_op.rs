use super::*;

#[async_trait]
pub trait DatabaseEffects: Send + Sync {
    fn check_db_op(&self, operation: &DbOp) -> Result<()>;
    async fn apply_db_op(&self, operation: &DbOp) -> Result<()>;
    fn secondary_databases(&self) -> Result<BTreeMap<String, DatabaseConfig>>;
}

pub(super) fn check_db_op(
    effects: &dyn DatabaseEffects,
    resolver: &TxResolver,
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
        (_, None) => effects.check_db_op(operation),
    }
}
