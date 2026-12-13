use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_auth::{AuthUser, AuthUsers, Principal, Right};
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{BatchCursor, BoxBatchCursor, ColumnBatch};
use rtdb_database::read_selector::ReadSelector;
use rtdb_observe::{CatalogMetrics, CatalogRows};
use rtdb_plan::{Scan, SystemRelation, SystemRelationId};
use rtdb_query::catalog_relation::{CatalogColumns, Cell, catalog_name_order, checked, scale};
use rtdb_value::{error::{Anomaly, Result}, hash::ValueHash, labels::ReaderScope};
use tokio_util::sync::CancellationToken;

use crate::{MembershipRead, ServiceAdmission, check_attachment, role_memberships};

use super::{Database, Node};

/// What a query's system-relation providers read from its node, shared by every query on the node.
pub(crate) struct RuntimeProviders {
    pub system_database: String,
    pub users: Arc<dyn AuthUsers>,
    pub metrics: Arc<dyn CatalogMetrics>,
}

/// Passive auth system-relation provider serving `pg_user`, `pg_roles`, and `pg_auth_members`.
pub(crate) struct NodeAuthSystemRelation {
    node: Node,
    principal: Arc<Principal>,
    cancellation: CancellationToken,
}

impl NodeAuthSystemRelation {
    pub fn new(node: Node, principal: Arc<Principal>, cancellation: CancellationToken) -> Self {
        Self { node, principal, cancellation }
    }

    async fn memberships(&self, database: &Database) -> Result<CatalogRows<(String, String)>> {
        let head = database.serving().query().current_head(&self.cancellation).await?;
        let read = MembershipRead {
            head: &head,
            cut: head.cut(),
            storage: database.storage(),
        };
        role_memberships(
            database.name(),
            Some(read),
            self.node.memory(),
            || self.node.now(),
            &self.cancellation,
            self.node.cancellation(),
        )
        .await
    }
}

#[async_trait]
impl SystemRelation for NodeAuthSystemRelation {
    async fn open(
        &self,
        id: SystemRelationId,
        scan: &Scan,
        memory: &Arc<MemoryBudget>,
        batch_rows: usize,
    ) -> Result<BoxBatchCursor> {
        self.cancellation.run_until_cancelled(self.principal.revalidate(self.node.now())).await
            .ok_or_else(|| Anomaly::from_code(crate::errors::CONNECTION_CANCELLED, "Authorization catalog read was cancelled"))??;
        let system_name = self.node.system_database();
        if self.principal.reader_scope(system_name) != ReaderScope::Unrestricted {
            return Err(crate::admission::catalog_not_admitted());
        }
        let system_database = ServiceAdmission::new(self.node.clone()).resolve_and_check(
            &self.principal, system_name, Right::Read, &self.cancellation,
        )?;
        let memberships = match id {
            SystemRelationId::PgRoles | SystemRelationId::PgAuthMembers => Some(self.memberships(&system_database).await?),
            _ => None,
        };
        check_attachment(&self.principal, &system_database, &self.node, &self.cancellation)?;
        let batches = build_auth_batches(
            id,
            scan,
            memory,
            batch_rows,
            self.node.runtime.users.as_ref(),
            memberships,
        )?;
        Ok(Box::new(VecBatchCursor { batches: batches.into_iter() }))
    }
}

/// Builds Arrow batches for the auth system relations (`pg_user`, `pg_roles`, `pg_auth_members`).
pub fn build_auth_batches(
    id: SystemRelationId,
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
        SystemRelationId::PgUser => {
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
        SystemRelationId::PgRoles => {
            let users = users_provider.users()?;
            let memberships = memberships.ok_or_else(|| {
                Anomaly::from_code(crate::errors::CATALOG_RUNTIME, "Role membership snapshot is absent")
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
        SystemRelationId::PgAuthMembers => {
            let memberships = memberships.ok_or_else(|| {
                Anomaly::from_code(crate::errors::CATALOG_RUNTIME, "Membership snapshot is absent")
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
            return Err(Anomaly::from_code(rtdb_query::errors::CATALOG_TABLE, "Auth system relation provider received a non-auth relation"));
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
