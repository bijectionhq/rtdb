//! What a node and a follower may do with the stores of the log: Logkeeper's registers bucket and the two key buckets of
//! the log's key home. The statements are Logkeeper's own (`logkeeper::`), rendered here and nowhere restated.
//! RTDB's cell is Logkeeper's cluster, and its storage domain a scope.

use logkeeper::{ClientRights, ClientStores, KeyCopy, client_statements, statements_json};
use logkeeper_proto::locator::Part;
use logkeeper_contract::{ClusterId, ScopeId};
use serde_json::{Map, Value};

use super::Facts;

/// The names of the log's stores in one deployment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogStores {
    pub partition: String,
    /// The name of Logkeeper's registers bucket.
    pub registers: String,
    pub primary: LogKeyCopy,
    pub replica: LogKeyCopy,
}

/// One key bucket of the log's key home, and the ARN of the KMS key in its region.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogKeyCopy {
    pub bucket: String,
    pub key: String,
}

impl LogKeyCopy {
    fn copy(&self) -> KeyCopy<'_> {
        KeyCopy { bucket: &self.bucket, kms_key: Some(&self.key) }
    }
}

/// The sections: a node writes the logs of its domain, and a follower reads them.
const SECTIONS: [(&str, ClientRights); 2] = [("node", ClientRights::Writer), ("follower", ClientRights::Reader)];

/// The statements of each section over the names of the template: `partition`, `cell`, `domain`, `log_registers` (the
/// bucket's name), and the bucket and the KMS key of each copy.
pub(super) fn terraform_template() -> String {
    let stores = ClientStores {
        partition: "${partition}",
        cluster: Part::Symbol("${cell}"),
        scope: Part::Symbol("${domain}"),
        registers: "${log_registers}",
        primary: KeyCopy { bucket: "${primary_bucket}", kms_key: Some("${primary_key}") },
        secondary: KeyCopy { bucket: "${replica_bucket}", kms_key: Some("${replica_key}") },
    };
    let sections = SECTIONS
        .map(|(name, rights)| format!("  \"{name}\": {}", statements_json(&client_statements(rights, &stores))))
        .join(",\n");
    format!("{{\n{sections}\n}}\n")
}

/// The log scope of the storage domain that the facts describe.
#[allow(clippy::expect_used, reason = "`DomainName` admits only names that `ScopeId` admits.")]
pub(super) fn log_scope(facts: &Facts) -> ScopeId {
    ScopeId::new(facts.domain.as_str()).expect("validated domain name")
}

/// The same over one deployment's facts.
#[allow(clippy::expect_used, reason = "`CellName` admits only names that `ClusterId` admits, and Logkeeper renders JSON.")]
pub(super) fn concrete(facts: &Facts) -> Value {
    let cluster = ClusterId::new(facts.cell.as_str()).expect("validated cell name");
    let scope = log_scope(facts);
    let stores = ClientStores {
        partition: &facts.log.partition,
        cluster: Part::Id(&cluster),
        scope: Part::Id(&scope),
        registers: &facts.log.registers,
        primary: facts.log.primary.copy(),
        secondary: facts.log.replica.copy(),
    };
    Value::Object(SECTIONS.into_iter().map(|(name, rights)| {
        let statements = serde_json::from_str(&statements_json(&client_statements(rights, &stores))).expect("Logkeeper's JSON");
        (name.to_owned(), statements)
    }).collect::<Map<_, _>>())
}
