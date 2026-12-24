//! The logs that a node keeps for itself, and the nodes that ended because theirs was lost.

use super::*;
use super::exit_limit::{Exit, LastExit, exit};

/// Written before the first of a node's own two logs is born: its served log and its probe log
/// (`ControlFamily::ServedLog`). Both IDs follow from the node's, and no register lists them. The row stays when the node
/// ends, so what it left on the keepers can be found.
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

impl ControlRecords {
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
        let mut won = false;
        rows.exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |row| {
            let last = row.map(|row| LastExit { own: row.node == *node, at: row.at_millis });
            let ruled = exit(last, now);
            won = ruled != Exit::TooSoon;
            if ruled == Exit::Claim { Ruling::Write(ServedExit { node: node.clone(), at_millis: now }) } else { Ruling::Keep }
        }).await?.into_update(&key)?.or_contended(&key)?;
        Ok(won)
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
