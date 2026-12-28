//! A structured write names its guards and mutations before placement selects a writer.
//! Keep the incarnation check alongside the submission when binding the writer's log.

use rtdb_storage_encoding::coord::LogId;
use rtdb_typed_model::submit as tx;

pub struct WritePlan {
    pub retry_key: rtdb_domain::retry_identity::RetryIdentity,
    pub guards: Vec<tx::Guard>,
    pub ops: Vec<tx::Mutation>,
    pub within: Option<tx::HistoryWindow>,
    pub blinding: Option<tx::Blinding>,
    pub expected_incarnation: Option<tx::DatabaseIncarnation>,
}

impl WritePlan {
    pub fn bind(self, db_log: LogId) -> (Option<tx::DatabaseIncarnation>, tx::Submit) {
        (self.expected_incarnation, tx::Submit {
            blinding: self.blinding,
            database_id: db_log.bytes(),
            retry_key: self.retry_key,
            guards: self.guards,
            ops: self.ops,
            within: self.within,
        })
    }
}
