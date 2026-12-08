use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_auth::{AuthUser, AuthUsers};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::LocalCatalog;
use rtdb_columnar::{BatchCursor, BoxBatchCursor, ColumnBatch};
use rtdb_cell::database_handle::read_selector::ReadSelector;
use rtdb_observe::{CatalogMetrics, CatalogRows};
use rtdb_plan::{Scan, VirtualRelation, VirtualRelationId};
use rtdb_query::catalog_relation::{CatalogColumns, Cell, catalog_name_order, checked, scale};
use rtdb_value::{error::{Anomaly, Result}, hash::ValueHash};
use tokio_util::sync::CancellationToken;

use crate::{MembershipRead, role_memberships};

use super::{Database, database::DatabaseFactory};

/// What a query's virtual-relation providers read from its node, shared by every query on the node.
pub(crate) struct RuntimeProviders {
    pub system_database: String,
    pub users: Arc<dyn AuthUsers>,
    pub metrics: Arc<dyn CatalogMetrics>,
    pub catalog: Arc<LocalCatalog<Database>>,
    pub factory: Arc<DatabaseFactory>,
    /// The node's own cancellation.
    pub owner: CancellationToken,
}

/// Passive auth virtual-relation provider serving `pg_user`, `pg_roles`, and `pg_auth_members`.
pub(crate) struct NodeAuthVirtualRelation {
    node: Arc<RuntimeProviders>,
    cancellation: CancellationToken,
}

impl NodeAuthVirtualRelation {
    pub fn new(node: Arc<RuntimeProviders>, cancellation: CancellationToken) -> Self {
        Self { node, cancellation }
    }

    async fn memberships(&self) -> Result<CatalogRows<(String, String)>> {
        let system_db = self.node.system_database.as_str();
        let database = self.node.catalog.database(system_db).ok();
        let head = match &database {
            Some(database) => Some(
                database
                    .serving()
                    .query()
                    .head(ReadSelector::latest(), self.node.factory.clock.now(), &self.cancellation)
                    .await?,
            ),
            None => None,
        };
        let read = database.as_ref().zip(head.as_ref()).map(|(database, head)| MembershipRead {
            head: &head.head,
            cut: head.cut,
            storage: &database.storage,
        });
        role_memberships(
            system_db,
            read,
            &self.node.factory.memory,
            || self.node.factory.clock.now(),
            &self.cancellation,
            &self.node.owner,
        )
        .await
    }
}

#[async_trait]
impl VirtualRelation for NodeAuthVirtualRelation {
    async fn open(
        &self,
        id: VirtualRelationId,
        scan: &Scan,
        memory: &Arc<MemoryBudget>,
        batch_rows: usize,
    ) -> Result<BoxBatchCursor> {
        let batches = build_auth_batches(
            id,
            scan,
            memory,
            batch_rows,
            self.node.users.as_ref(),
            match id {
                VirtualRelationId::PgRoles | VirtualRelationId::PgAuthMembers => Some(self.memberships().await?),
                _ => None,
            },
        )?;
        Ok(Box::new(VecBatchCursor { batches: batches.into_iter() }))
    }
}

/// Builds Arrow batches for the auth virtual relations (`pg_user`, `pg_roles`, `pg_auth_members`).
pub fn build_auth_batches(
    id: VirtualRelationId,
    scan: &Scan,
    memory: &Arc<MemoryBudget>,
    batch_rows: usize,
    users_provider: &dyn AuthUsers,
    memberships: Option<CatalogRows<(String, String)>>,
) -> Result<Vec<ColumnBatch>> {
    struct AuthPages<'a> {
        scan: &'a Scan,
        memory: &'a Arc<MemoryBudget>,
        batch_rows: usize,
        page: Option<CatalogColumns>,
        batches: Vec<ColumnBatch>,
    }

    impl AuthPages<'_> {
        fn push<'a>(&mut self, cell: impl FnMut(&str) -> Result<Cell<'a>>) -> Result<()> {
            let current = match &mut self.page {
                Some(current) => current,
                slot @ None => slot.insert(CatalogColumns::new(self.scan, self.memory)?),
            };
            current.push(cell)?;
            if current.row_count() == self.batch_rows
                && let Some(finished) = self.page.take()
            {
                self.batches.push(finished.finish()?);
            }
            Ok(())
        }

        fn finish(mut self) -> Result<Vec<ColumnBatch>> {
            if let Some(finished) = self.page.take() {
                self.batches.push(finished.finish()?);
            }
            Ok(self.batches)
        }
    }

    let mut pages = AuthPages { scan, memory, batch_rows, page: None, batches: Vec::new() };
    match id {
        VirtualRelationId::PgUser => {
            let users: CatalogRows<AuthUser> = users_provider.users()?;
            for user in users.rows() {
                pages.push(|name| {
                    Ok(match name {
                        "usename" => Cell::Str(&user.name),
                        "usesuper" => Cell::Bool(user.superuser),
                        "passwd" => Cell::Null,
                        _ => Cell::Null,
                    })
                })?;
            }
        }
        VirtualRelationId::PgRoles => {
            let users = users_provider.users()?;
            let memberships = memberships.ok_or_else(|| {
                Anomaly::incorrect("rtdb.query/catalog-runtime", "Role membership snapshot is absent")
            })?;
            let entries = checked(users.rows().len(), scale(memberships.rows().len(), 2)?)?;
            let entry_bytes = 128 + std::mem::size_of::<(&str, bool, bool)>();
            let _inventory = memory.reserve(checked(512, scale(entries, entry_bytes)?)?)?;
            let mut login = BTreeMap::new();
            for user in users.rows() {
                login.insert(user.name.as_str(), user.superuser);
            }
            for (user, _) in memberships.rows() {
                login.entry(user.as_str()).or_insert_with(|| users_provider.is_superuser(user));
            }
            let mut roles = BTreeSet::new();
            for (_, role) in memberships.rows() {
                if !login.contains_key(role.as_str()) {
                    roles.insert(role.as_str());
                }
            }
            let mut rows: Vec<_> = login
                .into_iter()
                .map(|(name, superuser)| (name, superuser, true))
                .chain(roles.into_iter().map(|name| (name, false, false)))
                .collect();
            rows.sort_unstable_by(|(left, _, left_login), (right, _, right_login)| {
                right_login.cmp(left_login).then_with(|| catalog_name_order(left, right))
            });
            for (rolname, superuser, can_login) in rows {
                pages.push(|name| {
                    Ok(match name {
                        "oid" => Cell::I32(ValueHash::catalog_oid(&[rolname])),
                        "rolname" => Cell::Str(rolname),
                        "rolsuper" => Cell::Bool(superuser),
                        "rolcanlogin" => Cell::Bool(can_login),
                        _ => Cell::Null,
                    })
                })?;
            }
        }
        VirtualRelationId::PgAuthMembers => {
            let memberships = memberships.ok_or_else(|| {
                Anomaly::incorrect("rtdb.query/catalog-runtime", "Membership snapshot is absent")
            })?;
            for (user, role) in memberships.rows() {
                pages.push(|name| {
                    Ok(match name {
                        "roleid" => Cell::I32(ValueHash::catalog_oid(&[role])),
                        "member" => Cell::I32(ValueHash::catalog_oid(&[user])),
                        "grantor" => Cell::Null,
                        "admin_option" => Cell::Bool(false),
                        _ => Cell::Null,
                    })
                })?;
            }
        }
        _ => {
            return Err(Anomaly::fault(
                "rtdb.query/catalog-table",
                "Auth virtual relation provider received a non-auth relation",
            ));
        }
    }
    pages.finish()
}

struct VecBatchCursor {
    batches: std::vec::IntoIter<ColumnBatch>,
}

#[async_trait]
impl BatchCursor for VecBatchCursor {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        Ok(self.batches.next())
    }
}
