//! The log that a node keeps for itself, and the nodes that ended because theirs was lost.

use super::*;
use super::exit_limit::{Exit, LastExit, exit};
use super::roster_step::{lease_held, settled_for_node};

/// The longest statement of [`ControlRecords::give_up_node_logs`], in bytes.
pub const MAX_GIVE_UP_STATEMENT: usize = 1024;

/// Written before a node's served log is born (`ControlFamily::ServedLog`). The log's ID follows from the node's, and no
/// register lists it. The row stays when the node ends. Another node of the pool then settles, ends and destroys the log, and
/// deletes the row last.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServedLogRow {
    pub node: NodeId,
}

/// The last node of a pool that ended itself because its served log was lost (`ControlFamily::ServedExit`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServedExit {
    pub node: NodeId,
    /// By the clock of that node.
    pub at_millis: i64,
}

/// An operator's statement that what the served log of an ended node still held is given up (`ControlFamily::ServedLogGivenUp`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServedLogGivenUp {
    pub node: NodeId,
    /// What may be missing, for the audit.
    pub statement: String,
}

impl ControlRecords {
    fn served_logs(&self) -> RemovableRegister<ServedLogRow> {
        self.store.removable(removable_family!(ControlFamily::ServedLog.declaration()))
    }

    /// Every node of `pool` whose served log is not known to be gone.
    pub async fn served_log_nodes(&self, pool: &Pool) -> Result<Vec<NodeId>> {
        let prefix = ControlFamily::ServedLog.prefix(pool.as_str(), &[])?;
        let keys = self.store.list_all(prefix.as_str()).await?;
        Ok(keys.iter().filter_map(|key| key.strip_prefix(prefix.as_str())).map(|node| NodeId::new(node)).collect())
    }

    /// Deletes the row of `node`, once nothing of its logs is left to do.
    pub async fn forget_served_log(&self, pool: &Pool, node: &NodeId) -> Result<()> {
        self.served_logs().delete(&ControlFamily::ServedLog.key(pool.as_str(), &[node.as_str()])?).await
    }

    /// Whether `pool` has a member `node` whose lease is not over at `now`.
    pub async fn holds_lease(&self, pool: &Pool, node: &NodeId, now: i64) -> Result<bool> {
        let member = self.members().read(&self.member_key(pool, node)?).await?;
        Ok(lease_held(member.map(|row| row.value.expires_at_millis), now))
    }

    /// Records for good that an operator gives up what the logs of `node` still held. Refused for a node that has a lease or
    /// has no logs here. The first statement stands.
    pub async fn give_up_node_logs(&self, cell: &Cell, pool: &Pool, node: &NodeId, statement: &str, now: i64) -> Result<()> {
        if !records_step::statement_allowed(statement.trim().len(), statement.len(), MAX_GIVE_UP_STATEMENT) {
            return Err(Anomaly::from_code(crate::errors::GIVE_UP_STATEMENT, format!(
                "The statement must say what may be missing, in at most {MAX_GIVE_UP_STATEMENT} bytes")));
        }
        if self.holds_lease(pool, node, now).await? {
            return Err(Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT, format!(
                "Node {} is a member of pool {}, so its logs are in use", node.as_str(), pool.as_str())));
        }
        if self.served_logs().read(&ControlFamily::ServedLog.key(pool.as_str(), &[node.as_str()])?).await?.is_none() {
            return Err(Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT, format!(
                "Pool {} has no logs of a node {} to give up", pool.as_str(), node.as_str())));
        }
        let rows: Register<ServedLogGivenUp> = self.store.family(ControlFamily::ServedLogGivenUp.declaration());
        let key = ControlFamily::ServedLogGivenUp.key(cell.as_str(), &[pool.as_str(), node.as_str()])?;
        let _ = rows.create(&key, &ServedLogGivenUp { node: node.clone(), statement: statement.to_owned() }).await?;
        Ok(())
    }

    /// Whether an operator gave up what the logs of `node` still held.
    pub async fn node_logs_given_up(&self, cell: &Cell, pool: &Pool, node: &NodeId) -> Result<bool> {
        let rows: Register<ServedLogGivenUp> = self.store.family(ControlFamily::ServedLogGivenUp.declaration());
        let row = rows.read(&ControlFamily::ServedLogGivenUp.key(cell.as_str(), &[pool.as_str(), node.as_str()])?).await?;
        Ok(settled_for_node(row.map(|row| row.value.node == *node)))
    }

    /// Records that `node` is about to have logs of its own. One row stands per node, whoever wrote it.
    pub async fn record_served_log(&self, pool: &Pool, node: &NodeId) -> Result<()> {
        let key = ControlFamily::ServedLog.key(pool.as_str(), &[node.as_str()])?;
        let rows: Register<ServedLogRow> = self.store.family(ControlFamily::ServedLog.declaration());
        let _ = rows.create(&key, &ServedLogRow { node: node.clone() }).await?;
        Ok(())
    }

    /// Whether `node` may end itself now ([`exit`]). An error says nothing, so the node stays. If the write landed all the
    /// same, the row names this node and the next call says so.
    pub async fn win_served_exit(&self, pool: &Pool, node: &NodeId, now: i64) -> Result<bool> {
        let key = ControlFamily::ServedExit.key(pool.as_str(), &[])?;
        let rows: Register<ServedExit> = self.store.family(ControlFamily::ServedExit.declaration());
        let settled = rows.exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |row| {
            let last = row.map(|row| LastExit { own: row.node == *node, at: row.at_millis });
            match exit(last, now) {
                Exit::Claim => Ruling::Write(ServedExit { node: node.clone(), at_millis: now }),
                Exit::Won | Exit::TooSoon => Ruling::Keep,
            }
        }).await?.into_update(&key)?.or_contended(&key)?;
        Ok(settled_for_node(settled.map(|row| row.value.node == *node)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::exit_limit::EXIT_EVERY_MILLIS;

    #[tokio::test]
    async fn one_node_of_a_pool_ends_itself_in_ten_minutes() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (pool, other) = (Pool::new("p1"), Pool::new("p2"));
        let [first, second] = ["n1", "n2"].map(NodeId::new);
        assert!(records.win_served_exit(&pool, &first, 1_000).await.unwrap());
        assert!(records.win_served_exit(&pool, &first, 2_000).await.unwrap(), "a node that won and lost the answer asks again");
        assert!(!records.win_served_exit(&pool, &second, 1_000 + EXIT_EVERY_MILLIS - 1).await.unwrap());
        assert!(!records.win_served_exit(&pool, &second, 0).await.unwrap(), "a clock behind the row waits");
        assert!(records.win_served_exit(&other, &second, 1_000).await.unwrap());
        assert!(records.win_served_exit(&pool, &second, 1_000 + EXIT_EVERY_MILLIS).await.unwrap());
        assert!(!records.win_served_exit(&pool, &first, 1_001 + EXIT_EVERY_MILLIS).await.unwrap());
    }

    #[tokio::test]
    async fn a_statement_naming_another_node_does_not_release_the_logs() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (cell, pool, node) = (Cell::new("c1"), Pool::new("p1"), NodeId::new("n1"));
        let rows: Register<ServedLogGivenUp> = records.store.family(ControlFamily::ServedLogGivenUp.declaration());
        let key = ControlFamily::ServedLogGivenUp.key("c1", &["p1", "n1"]).unwrap();
        let row = ServedLogGivenUp { node: NodeId::new("n2"), statement: "one claim".to_owned() };
        assert!(rows.create(&key, &row).await.unwrap().applied().is_some());
        assert!(!records.node_logs_given_up(&cell, &pool, &node).await.unwrap());
    }

    #[tokio::test]
    async fn only_the_logs_of_a_node_with_a_row_can_be_given_up() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (cell, pool, node) = (Cell::new("c1"), Pool::new("p1"), NodeId::new("n1"));
        let refused = records.give_up_node_logs(&cell, &pool, &node, "two claims", 0).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::LIFECYCLE_CONFLICT);
        records.record_served_log(&pool, &node).await.unwrap();
        assert_eq!(records.served_log_nodes(&pool).await.unwrap(), vec![node.clone()]);
        let refused = records.give_up_node_logs(&cell, &pool, &node, " ", 0).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::GIVE_UP_STATEMENT);
        assert!(!records.node_logs_given_up(&cell, &pool, &node).await.unwrap());
        records.give_up_node_logs(&cell, &pool, &node, "two claims", 0).await.unwrap();
        assert!(records.node_logs_given_up(&cell, &pool, &node).await.unwrap());
        for _ in 0..2 { records.forget_served_log(&pool, &node).await.unwrap(); }
        assert!(records.served_log_nodes(&pool).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_row_of_a_node_is_written_once() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (pool, node) = (Pool::new("p1"), NodeId::new("n1"));
        for _ in 0..2 { records.record_served_log(&pool, &node).await.unwrap(); }
        let key = ControlFamily::ServedLog.key("p1", &["n1"]).unwrap();
        let rows: Register<ServedLogRow> = records.store.family(ControlFamily::ServedLog.declaration());
        assert_eq!(rows.read(&key).await.unwrap().unwrap().value, ServedLogRow { node });
    }
}
