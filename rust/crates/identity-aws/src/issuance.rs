use std::{collections::BTreeSet, time::SystemTime};

use base64::Engine;
use rtdb_identity::{CONTROL_POOL, Certificate, NodeSubject, PoolAddress, PoolRole,
    issuance::{CertificateAuthority, Issuance, PlatformAttestation}};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, names::NodeId};
use uuid::Uuid;

pub struct AwsAttestation {
    account: String,
    members: BTreeSet<String>,
    cell: String,
    reserved_pool: Option<&'static str>,
}

impl AwsAttestation {
    pub fn new(account: impl Into<String>, members: BTreeSet<String>, cell: impl Into<String>, reserved_pool: Option<&'static str>) -> Self {
        Self { account: account.into(), members, cell: cell.into(), reserved_pool }
    }
}

impl PlatformAttestation for AwsAttestation {
    type Identity = str;

    fn subject(&self, caller_arn: &str) -> Result<NodeSubject> {
        let rest = caller_arn
            .strip_prefix("arn:aws:sts::")
            .ok_or_else(|| forbidden("The caller is not an assumed role"))?;
        let (account, rest) = rest
            .split_once(':')
            .ok_or_else(|| forbidden("Malformed caller ARN"))?;
        let home = account == self.account;
        if !home && !self.members.contains(account) {
            return Err(forbidden("The caller's account is outside the cell"));
        }
        let rest = rest
            .strip_prefix("assumed-role/")
            .ok_or_else(|| forbidden("The caller is not an assumed role"))?;
        let (role_name, session) = rest
            .split_once('/')
            .ok_or_else(|| forbidden("Malformed caller ARN"))?;
        let parts: Vec<&str> = role_name.split('.').collect();
        let (cell, pool, role) = match parts.as_slice() {
            ["rtdb", cell, "control"] if home => (*cell, CONTROL_POOL, PoolRole::Member),
            ["rtdb", cell, pool, kind @ ("node" | "worker" | "follower")]
                if *pool != CONTROL_POOL && Some(*pool) != self.reserved_pool =>
            {
                (*cell, *pool, if *kind == "follower" { PoolRole::Follower } else { PoolRole::Member })
            }
            _ => return Err(forbidden("The caller's role is not an RTDB task role")),
        };
        if cell != self.cell {
            return Err(forbidden("The caller's role belongs to another cell"));
        }
        let member_account = pool.strip_prefix("m-")
            .and_then(|name| name.split_once('-'))
            .filter(|(owner, name)| owner.len() == 12 && owner.bytes().all(|byte| byte.is_ascii_digit()) && !name.is_empty())
            .map(|(owner, _)| owner);
        if (home && member_account.is_some()) || (!home && member_account != Some(account)) {
            return Err(forbidden("The caller's account does not own the pool namespace"));
        }
        let scope = PoolAddress::new(cell, pool).map_err(|_| forbidden("The caller's role names an invalid cell or pool"))?;
        let node = NodeId::new(task_node(session)?)?;
        match role {
            PoolRole::Member => Ok(NodeSubject::member(node, scope)),
            PoolRole::Follower => NodeSubject::follower(node, scope),
        }
    }

}

pub async fn handle(
    issuance: &Issuance<AwsAttestation>, ca: &dyn CertificateAuthority,
    event: &serde_json::Value, now: SystemTime,
) -> serde_json::Value {
    let outcome = async {
        let caller = event.pointer("/requestContext/authorizer/iam/userArn")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| forbidden("The request is not IAM-authorized"))?;
        let body = event.get("body").and_then(serde_json::Value::as_str)
            .ok_or_else(|| forbidden("The request has no issuance body"))?;
        let body = if event.get("isBase64Encoded").and_then(serde_json::Value::as_bool) == Some(true) {
            decode(body)?
        } else {
            body.as_bytes().to_vec()
        };
        let request: Request = serde_json::from_slice(&body)
            .map_err(|_| forbidden("The request body is not an issuance request"))?;
        let certificate = issuance.issue(ca, caller, &decode(&request.csr)?, now).await?;
        serde_json::to_string(&Response::from(&certificate))
            .map_err(|_| super::unavailable(crate::errors::ISSUANCE, "Could not encode the issued certificate"))
    }.await;
    let (status, body) = match outcome {
        Ok(body) => (200, body),
        Err(error) => {
            let status = if error.category() == AnomalyCategory::Forbidden { 403 } else { 503 };
            (status, serde_json::json!({ "code": error.code.name }).to_string())
        }
    };
    serde_json::json!({ "statusCode": status, "headers": { "content-type": "application/json" }, "body": body })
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
    Anomaly::from_code(rtdb_identity::errors::ISSUANCE_REFUSED, message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    const TASK: &str = "0123456789abcdef0123456789abcdef";

    fn caller(role: &str) -> String {
        caller_in("111122223333", role)
    }

    fn caller_in(account: &str, role: &str) -> String {
        format!("arn:aws:sts::{account}:assumed-role/{role}/{TASK}")
    }

    #[test]
    fn pool_tasks_name_their_pool_and_nothing_else() {
        let issuance = AwsAttestation::new("111122223333", BTreeSet::new(), "cell-a", Some("keepers"));
        let node = issuance.subject(&caller("rtdb.cell-a.pool-1.node")).unwrap();
        let worker = issuance.subject(&caller("rtdb.cell-a.pool-1.worker")).unwrap();
        assert_eq!(node, worker, "a certificate does not say which kind of task asked for it");
        assert_eq!(node.scope, PoolAddress::new("cell-a", "pool-1").unwrap());
    }

    #[test]
    fn the_control_plane_is_the_control_pool() {
        let issuance = AwsAttestation::new("111122223333", BTreeSet::new(), "cell-a", Some("keepers"));
        let subject = issuance.subject(&caller("rtdb.cell-a.control")).unwrap();
        assert_eq!(subject.scope, PoolAddress::control("cell-a").unwrap());
    }

    #[test]
    fn member_tasks_can_obtain_only_their_own_accounts_pool_identity() {
        let account = "222233334444";
        let other = "333344445555";
        let issuance = AwsAttestation::new(
            "111122223333", BTreeSet::from([account.to_owned(), other.to_owned()]), "cell-a", Some("keepers"),
        );
        let pool = "m-222233334444-app";
        let role = format!("rtdb.cell-a.{pool}.follower");
        let subject = issuance.subject(&caller_in(account, &role)).unwrap();
        assert_eq!(subject.scope, PoolAddress::new("cell-a", pool).unwrap());
        assert_eq!(subject.role, PoolRole::Follower);
        assert!(issuance.subject(&caller_in(other, &role)).is_err());
        assert!(issuance.subject(&caller(&role)).is_err());
        assert!(issuance.subject(&caller_in(account, "rtdb.cell-a.app.node")).is_err());
        assert!(issuance.subject(&caller_in(account, "rtdb.cell-a.control")).is_err());
        assert!(issuance.subject(&caller_in("444455556666", "rtdb.cell-a.m-444455556666-app.node")).is_err());
    }

    #[test]
    fn no_pool_task_names_a_reserved_pool() {
        let issuance = AwsAttestation::new("111122223333", BTreeSet::new(), "cell-a", Some("keepers"));
        for pool in [CONTROL_POOL, "keepers"] {
            for kind in ["node", "worker"] {
                let role = format!("rtdb.cell-a.{pool}.{kind}");
                assert!(issuance.subject(&caller(&role)).is_err(), "{role}");
            }
        }
    }

    #[test]
    fn only_a_follower_task_role_is_issued_a_certificate_naming_a_role() {
        let issuance = AwsAttestation::new("111122223333", BTreeSet::new(), "cell-a", Some("keepers"));
        for role in ["rtdb.cell-a.pool-1.node", "rtdb.cell-a.pool-2.worker", "rtdb.cell-a.control"] {
            let subject = issuance.subject(&caller(role)).unwrap();
            assert_eq!(subject.role, PoolRole::Member, "{role}");
            let uris = rtdb_identity::SubjectCodec::encode(&rtdb_identity::UrnSubjectCodec::rtdb(), &subject);
            assert!(uris.iter().all(|uri| !uri.starts_with("urn:rtdb:role:")), "{role}");
        }
        let follower = issuance.subject(&caller("rtdb.cell-a.pool-1.follower")).unwrap();
        assert_eq!((follower.role, &follower.scope), (PoolRole::Follower, &PoolAddress::new("cell-a", "pool-1").unwrap()));
        let uris = rtdb_identity::SubjectCodec::encode(&rtdb_identity::UrnSubjectCodec::rtdb(), &follower);
        assert!(uris.contains(&"urn:rtdb:role:follower".to_owned()));
    }

    #[test]
    fn any_other_task_role_is_refused() {
        let issuance = AwsAttestation::new("111122223333", BTreeSet::new(), "cell-a", Some("keepers"));
        for role in [
            "rtdb.cell-a.node",
            "rtdb.cell-a.worker",
            "rtdb.cell-a.ingress",
            "rtdb.cell-a.pool-1.ingress",
            "rtdb.cell-a.pool-1.control",
            "rtdb.cell-a.control.node",
            "rtdb.cell-a.keepers.node",
            "rtdb.cell-a.keepers.worker",
            "rtdb.cell-a.keepers.follower",
            "rtdb.cell-a.control.follower",
            "rtdb.cell-a.follower",
            "rtdb.cell-b.pool-1.follower",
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
    #[tokio::test]
    async fn iam_event_without_a_body_refuses_with_a_typed_error() {
        struct UnusedCa;

        #[async_trait::async_trait]
        impl CertificateAuthority for UnusedCa {
            async fn issue(&self, _: &[u8], _: &NodeSubject, _: SystemTime) -> Result<Certificate> {
                panic!("an event that lacks a CSR cannot reach the certificate authority");
            }
        }

        let issuance = Issuance::new(AwsAttestation::new("111122223333", BTreeSet::new(), "cell-a", Some("keepers")));
        let event = serde_json::json!({
            "requestContext": { "authorizer": { "iam": { "userArn": caller("rtdb.cell-a.pool-1.node") } } }
        });
        let response = handle(&issuance, &UnusedCa, &event, SystemTime::UNIX_EPOCH).await;
        assert_eq!(response["statusCode"], 403);
        let body: serde_json::Value = serde_json::from_str(response["body"].as_str().unwrap()).unwrap();
        assert_eq!(body["code"], "rtdb.identity/issuance-refused");
    }

}
