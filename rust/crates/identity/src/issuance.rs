//! The stateless issuance function (SPEC P6, OD-SP13).
//!
//! One instance runs per cell, and one in region scope. It is invoked through
//! a function URL with IAM authorization, so the platform, not the caller,
//! supplies the caller's identity: the assumed-role ARN of an ECS task role,
//! `arn:aws:sts::<account>:assumed-role/<role>/<task id>`.
//!
//! - The task role's name gives `{cell, pool}`: `rtdb.<cell>.<pool>.node` and
//!   `rtdb.<cell>.<pool>.worker` name pool `<pool>`, and `rtdb.<cell>.control`
//!   names the cell's control pool ([`crate::CONTROL_POOL`]). No pool may be
//!   named `control` or `keepers` ([`crate::KEEPERS_POOL`], Logkeeper's reserved
//!   pool for its keepers, which obtain no certificate here). The certificate
//!   carries the pool, never which kind of task asked for it. Any other name is
//!   refused. Task roles are created with the cell and its pools, by
//!   infrastructure as code.
//! - The session name ECS sets is the task id, which gives the node id.
//! - The request carries only a CSR, which proves possession of the key.
//!
//! The function then has its CA sign a certificate over the CSR's key whose
//! only names are its URI SANs (`subject.rs`). It reads no database fact
//! and keeps no state.

use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use base64::Engine;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use rustls::pki_types::CertificateSigningRequestDer;
use uuid::Uuid;

use crate::{CONTROL_POOL, Certificate, KEEPERS_POOL, NodeId, Scope, Subject, subject::valid_name};

/// `T_cert` (O1).
pub const T_CERT: Duration = Duration::from_secs(24 * 60 * 60);

/// Signs a certificate over the CSR's key naming exactly `subject`.
#[async_trait]
pub trait CertificateAuthority: Send + Sync {
    async fn issue(&self, csr: &[u8], subject: &Subject, not_after: SystemTime) -> Result<Certificate>;
}

/// The function's fixed configuration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Issuance {
    /// The AWS account whose task roles may obtain certificates.
    pub account: String,
    /// The cell this instance serves (`region` for the region-scope instance).
    pub cell: String,
    pub lifetime: Duration,
}

impl Issuance {
    pub fn new(account: impl Into<String>, cell: impl Into<String>) -> Self {
        Self {
            account: account.into(),
            cell: cell.into(),
            lifetime: T_CERT,
        }
    }

    /// Maps the caller's assumed-role ARN to the names its certificate carries.
    pub fn subject(&self, caller_arn: &str) -> Result<Subject> {
        let rest = caller_arn
            .strip_prefix("arn:aws:sts::")
            .ok_or_else(|| forbidden("The caller is not an assumed role"))?;
        let (account, rest) = rest
            .split_once(':')
            .ok_or_else(|| forbidden("Malformed caller ARN"))?;
        if account != self.account {
            return Err(forbidden("The caller belongs to another account"));
        }
        let rest = rest
            .strip_prefix("assumed-role/")
            .ok_or_else(|| forbidden("The caller is not an assumed role"))?;
        let (role_name, session) = rest
            .split_once('/')
            .ok_or_else(|| forbidden("Malformed caller ARN"))?;
        let parts: Vec<&str> = role_name.split('.').collect();
        let (cell, pool) = match parts.as_slice() {
            ["rtdb", cell, "control"] => (*cell, CONTROL_POOL),
            ["rtdb", cell, pool, "node" | "worker"] if *pool != CONTROL_POOL && *pool != KEEPERS_POOL => (*cell, *pool),
            _ => return Err(forbidden("The caller's role is not an RTDB task role")),
        };
        if cell != self.cell {
            return Err(forbidden("The caller's role belongs to another cell"));
        }
        if !valid_name(pool) {
            return Err(forbidden("The caller's role names an invalid pool"));
        }
        let scope = Scope::new(cell, pool).map_err(|_| forbidden("The caller's role names an invalid cell"))?;
        Ok(Subject {
            node: NodeId(task_node(session)?),
            scope,
        })
    }

    /// The whole function: map the caller, check possession, sign.
    pub async fn issue(
        &self,
        ca: &dyn CertificateAuthority,
        caller_arn: &str,
        csr: &[u8],
        now: SystemTime,
    ) -> Result<Certificate> {
        let subject = self.subject(caller_arn)?;
        rcgen::CertificateSigningRequestParams::from_der(&CertificateSigningRequestDer::from(csr))
            .map_err(|_| forbidden("The CSR is malformed or not signed by its key"))?;
        ca.issue(csr, &subject, now + self.lifetime).await
    }

    /// Handles a function URL event (payload format 2.0) and returns the
    /// function URL response.
    pub async fn handle(
        &self,
        ca: &dyn CertificateAuthority,
        event: &serde_json::Value,
        now: SystemTime,
    ) -> serde_json::Value {
        let outcome = async {
            let caller = event
                .pointer("/requestContext/authorizer/iam/userArn")
                .and_then(|arn| arn.as_str())
                .ok_or_else(|| forbidden("The request is not IAM-authorized"))?;
            let body = event.get("body").and_then(|body| body.as_str()).unwrap_or_default();
            let body = if event.get("isBase64Encoded").and_then(|flag| flag.as_bool()) == Some(true) {
                decode(body)?
            } else {
                body.as_bytes().to_vec()
            };
            let request: Request = serde_json::from_slice(&body)
                .map_err(|_| forbidden("The request body is not an issuance request"))?;
            let certificate = self.issue(ca, caller, &decode(&request.csr)?, now).await?;
            Ok::<_, Anomaly>(Response::from(&certificate))
        }
        .await;
        match outcome {
            Ok(response) => serde_json::json!({
                "statusCode": 200,
                "headers": { "content-type": "application/json" },
                "body": serde_json::to_string(&response).unwrap_or_default(),
            }),
            Err(error) => serde_json::json!({
                "statusCode": if error.category == AnomalyCategory::Forbidden { 403 } else { 503 },
                "headers": { "content-type": "application/json" },
                "body": serde_json::json!({ "code": error.code }).to_string(),
            }),
        }
    }
}

/// ECS task ids are 32 hex digits; the node id is that UUID.
fn task_node(session: &str) -> Result<Uuid> {
    if session.len() != 32 || !session.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(forbidden("The caller's session is not an ECS task"));
    }
    Uuid::parse_str(session)
        .ok()
        .filter(|id| !id.is_nil())
        .ok_or_else(|| forbidden("The caller's session is not an ECS task"))
}

/// The request body: the CSR, base64 DER.
#[derive(Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub csr: String,
}

impl Request {
    pub fn new(csr: &[u8]) -> Self {
        Self {
            csr: base64::engine::general_purpose::STANDARD.encode(csr),
        }
    }
}

/// The response body: the chain, leaf first, base64 DER.
#[derive(Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Response {
    pub chain: Vec<String>,
}

impl From<&Certificate> for Response {
    fn from(certificate: &Certificate) -> Self {
        Self {
            chain: certificate
                .chain()
                .iter()
                .map(|der| base64::engine::general_purpose::STANDARD.encode(der.as_ref()))
                .collect(),
        }
    }
}

impl Response {
    pub fn certificate(&self) -> Result<Certificate> {
        Certificate::new(
            self.chain
                .iter()
                .map(|der| decode(der).map(rustls::pki_types::CertificateDer::from))
                .collect::<Result<_>>()?,
        )
    }
}

fn decode(text: &str) -> Result<Vec<u8>> {
    base64::engine::general_purpose::STANDARD
        .decode(text)
        .map_err(|_| forbidden("Invalid base64"))
}

fn forbidden(message: &str) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Forbidden,
        "rtdb.identity/issuance-refused",
        message.to_owned(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const TASK: &str = "0123456789abcdef0123456789abcdef";

    fn caller(role: &str) -> String {
        format!("arn:aws:sts::111122223333:assumed-role/{role}/{TASK}")
    }

    #[test]
    fn pool_tasks_name_their_pool_and_nothing_else() {
        let issuance = Issuance::new("111122223333", "cell-a");
        let node = issuance.subject(&caller("rtdb.cell-a.pool-1.node")).unwrap();
        let worker = issuance.subject(&caller("rtdb.cell-a.pool-1.worker")).unwrap();
        assert_eq!(node, worker, "a certificate does not say which kind of task asked for it");
        assert_eq!(node.scope, Scope::new("cell-a", "pool-1").unwrap());
    }

    #[test]
    fn the_control_plane_is_the_control_pool() {
        let issuance = Issuance::new("111122223333", "cell-a");
        let subject = issuance.subject(&caller("rtdb.cell-a.control")).unwrap();
        assert_eq!(subject.scope, Scope::control("cell-a").unwrap());
        assert_eq!(Subject::from_uris(subject.uris().iter().map(String::as_str)).unwrap(), subject);
    }

    #[test]
    fn no_pool_task_names_a_reserved_pool() {
        let issuance = Issuance::new("111122223333", "cell-a");
        for pool in [CONTROL_POOL, KEEPERS_POOL] {
            for kind in ["node", "worker"] {
                let role = format!("rtdb.cell-a.{pool}.{kind}");
                assert!(issuance.subject(&caller(&role)).is_err(), "{role}");
            }
        }
    }

    #[test]
    fn no_issued_certificate_has_a_role() {
        let issuance = Issuance::new("111122223333", "cell-a");
        for role in ["rtdb.cell-a.pool-1.node", "rtdb.cell-a.pool-2.worker", "rtdb.cell-a.control"] {
            let uris = issuance.subject(&caller(role)).unwrap().uris();
            let roles: Vec<&String> = uris.iter().filter(|uri| uri.starts_with("urn:logkeeper:role:")).collect();
            assert_eq!(roles, vec![crate::KEEPER_ROLE_URI], "{role}");
        }
    }

    #[test]
    fn any_other_task_role_is_refused() {
        let issuance = Issuance::new("111122223333", "cell-a");
        for role in [
            "rtdb.cell-a.node",
            "rtdb.cell-a.worker",
            "rtdb.cell-a.ingress",
            "rtdb.cell-a.pool-1.ingress",
            "rtdb.cell-a.pool-1.control",
            "rtdb.cell-a.control.node",
            "rtdb.cell-a.keepers.node",
            "rtdb.cell-a.keepers.worker",
            "rtdb.cell-a.keepers",
            "rtdb.cell-a.keeper",
            "rtdb.cell-a.steward",
            "rtdb.cell-b.control",
            "rtdb.cell-b.pool-1.node",
            "rtdb.cell-a.Pool.node",
            "rtdb.cell-a.*.node",
            "rtdb.cell-a",
            "rtdb.cell-a.pool-1.node.extra",
        ] {
            assert!(issuance.subject(&caller(role)).is_err(), "{role}");
        }
    }
}
