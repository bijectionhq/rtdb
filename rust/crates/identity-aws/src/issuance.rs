use std::sync::Arc;

use base64::Engine;
use rtdb_identity_records::issuer_records::accounts::CellAccountSource;
use rtdb_domain::cell_account::{AccountId, CellAccountState};
use crate::aws_step::TaskRoleKind;
use rtdb_identity::{Certificate, issuance::{CertificateAuthority, IssuableSubject, Issuance, PlatformAttestation}};
use rtdb_identity_records::{CONTROL_POOL, INGRESS_POOL, NodeSubject, PoolAddress, PoolRole};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}};
use rtdb_domain::names::NodeId;
use uuid::Uuid;

pub struct AwsAttestation {
    account: AccountId,
    members: Arc<dyn CellAccountSource>,
    cell: String,
}

/// The last segment of each task role, the code that [`crate::aws_step::task_role_kind`] gives it, and the role it names.
const TASK_ROLES: [(&str, u8, PoolRole); 6] = [
    (CONTROL_POOL, 1, PoolRole::Control),
    (INGRESS_POOL, 2, PoolRole::Ingress),
    ("node", 3, PoolRole::Member),
    ("worker", 3, PoolRole::Member),
    ("follower", 4, PoolRole::Follower),
    ("analytical", 5, PoolRole::AnalyticalReader),
];

fn not_a_task_role() -> Anomaly {
    forbidden("The caller's role is not an RTDB task role")
}

/// The prefix, the cell, the pool and the kind that a role name states. A role of the cell's home names its pool as its kind.
fn role_segments<'a>(parts: &[&'a str]) -> Option<(&'a str, &'a str, &'a str, &'a str)> {
    match *parts {
        [prefix, cell, kind] => Some((prefix, cell, kind, kind)),
        [prefix, cell, pool, kind] => Some((prefix, cell, pool, kind)),
        _ => None,
    }
}

fn parse_task_role(home: bool, role_name: &str) -> Result<(&str, &str, PoolRole)> {
    let parts: Vec<&str> = role_name.split('.').collect();
    let (prefix, cell, pool, kind) = role_segments(&parts).ok_or_else(not_a_task_role)?;
    let &(_, code, role) = TASK_ROLES.iter().find(|(word, ..)| *word == kind).ok_or_else(not_a_task_role)?;
    let reserved = [CONTROL_POOL, INGRESS_POOL].contains(&pool);
    if crate::aws_step::task_role_kind(parts.len(), prefix == "rtdb", home, reserved, code) == TaskRoleKind::Rejected {
        return Err(not_a_task_role());
    }
    Ok((cell, pool, role))
}

/// The account that a member pool's name, `m-<account>-<name>`, states.
fn member_pool_owner(pool: &str) -> Option<&str> {
    let (owner, name) = pool.strip_prefix("m-")?.split_once('-')?;
    (crate::accounts::aws_account_id(owner).is_ok() && !name.is_empty()).then_some(owner)
}

fn check_pool_owner(home: bool, account: &str, pool: &str) -> Result<()> {
    let owner = member_pool_owner(pool);
    if !crate::aws_step::member_pool_owner_admitted(home, owner.is_some(), owner == Some(account)) {
        return Err(forbidden("The caller's account does not own the pool namespace"));
    }
    Ok(())
}

/// The operator that a role of `cell` names. A pool may be called `operator`, and its tasks are not operators.
fn operator_name<'a>(cell: &str, role: &'a str) -> Option<&'a str> {
    role.strip_prefix(&format!("rtdb.{cell}.operator."))
        .filter(|name| !matches!(*name, "node" | "worker" | "follower" | "analytical"))
}

impl AwsAttestation {
    pub fn new(account: AccountId, members: Arc<dyn CellAccountSource>, cell: impl rtdb_value::error::Wording) -> Self {
        Self { account, members, cell: cell.worded() }
    }

    async fn subject(&self, account: &str, role_name: &str, session: &str) -> Result<NodeSubject> {
        let home = account == self.account.as_str();
        let (cell, pool, role) = parse_task_role(home, role_name)?;
        if cell != self.cell {
            return Err(forbidden("The caller's role belongs to another cell"));
        }
        check_pool_owner(home, account, pool)?;
        let scope = PoolAddress::new(cell, pool).map_err(|_| forbidden("The caller's role names an invalid cell or pool"))?;
        let node = NodeId::new(task_node(session)?)?;
        if !crate::aws_step::member_account_admitted(home, self.account_open(home, account).await?) {
            return Err(forbidden("The caller's account is outside the cell"));
        }
        NodeSubject::of_role(node, scope, role)
    }

    /// Whether the cell's records hold `account` open. The home account needs no record, so none is read for it.
    async fn account_open(&self, home: bool, account: &str) -> Result<bool> {
        if home {
            return Ok(false);
        }
        let account = crate::accounts::aws_account_id(account).map_err(|_| forbidden("Malformed caller account"))?;
        let current = self.members.current(&account).await?;
        Ok(current.is_some_and(|record| record.state == CellAccountState::Open))
    }

    fn try_attest_operator(&self, account: &str, role: &str, session: &str) -> Result<Option<IssuableSubject>> {
        let Some(name) = operator_name(&self.cell, role) else { return Ok(None) };
        if !crate::aws_step::operator_caller_admitted(
            account == self.account.as_str(),
            !session.is_empty(),
            session.contains('/'),
        ) {
            return Err(forbidden("Only a home-account operator role can administer this cell"));
        }
        let operator = rtdb_identity::OperatorSubject::new(&self.cell, name)
            .map_err(|_| forbidden("Malformed operator role"))?;
        Ok(Some(IssuableSubject::operator(operator)))
    }
}

#[async_trait::async_trait]
impl PlatformAttestation for AwsAttestation {
    type Identity = str;

    async fn attest(&self, caller_arn: &str) -> Result<IssuableSubject> {
        let (account, role, session) = caller_parts(caller_arn)?;
        if let Some(operator) = self.try_attest_operator(account, role, session)? {
            return Ok(operator);
        }
        IssuableSubject::task(self.subject(account, role, session).await?)
    }
}

fn caller_parts(arn: &str) -> Result<(&str, &str, &str)> {
    let rest = arn.strip_prefix("arn:aws:sts::").ok_or_else(|| forbidden("The caller is not an assumed role"))?;
    let (account, rest) = rest.split_once(':').ok_or_else(|| forbidden("Malformed caller ARN"))?;
    let role = rest.strip_prefix("assumed-role/").ok_or_else(|| forbidden("The caller is not an assumed role"))?;
    let (name, session) = role.split_once('/').ok_or_else(|| forbidden("Malformed caller ARN"))?;
    Ok((account, name, session))
}

pub async fn handle(
    issuance: &Issuance<AwsAttestation>, ca: &dyn CertificateAuthority,
    event: &serde_json::Value, now: bijection_effects::WallTime,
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
        let now = now.to_system_time().ok_or_else(|| {
            super::unavailable(crate::errors::ISSUANCE, "The issuer clock is outside its supported range")
        })?;
        let certificate = issuance.issue(ca, caller, &decode(&request.csr)?, now).await?;
        serde_json::to_string(&Response::from(&certificate))
            .map_err(|_| super::unavailable(crate::errors::ISSUANCE, "Could not encode the issued certificate"))
    }.await;
    let (status, body) = match outcome {
        Ok(body) => (crate::aws_step::issuance_http_status(true, false), body),
        Err(error) => {
            let status = crate::aws_step::issuance_http_status(false, error.category() == AnomalyCategory::Forbidden);
            (status, serde_json::json!({ "code": error.code.name }).to_string())
        }
    };
    serde_json::json!({ "statusCode": status, "headers": { "content-type": "application/json" }, "body": body })
}

/// ECS task ids are 32 hex digits; the node id is that UUID. Of the forms that the parser takes, only that one is so long.
fn task_node(session: &str) -> Result<Uuid> {
    let refused = || forbidden("The caller's session is not an ECS task");
    let id = Uuid::parse_str(session).map_err(|_| refused())?;
    if !crate::aws_step::task_node_len_valid(session.len()) || id.is_nil() {
        return Err(refused());
    }
    Ok(id)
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
    use std::time::SystemTime;
    use rtdb_identity_records::issuer_records::accounts::AccountRecords;
    use rtdb_store::register::{Cell, RegisterStore};

    const TASK: &str = "0123456789abcdef0123456789abcdef";

    fn caller(role: &str) -> String {
        caller_in("111122223333", role)
    }

    fn caller_in(account: &str, role: &str) -> String {
        format!("arn:aws:sts::{account}:assumed-role/{role}/{TASK}")
    }

    fn attestation() -> (Arc<AccountRecords>, AwsAttestation) {
        let records = Arc::new(AccountRecords::new(Cell::new("cell-a"), RegisterStore::in_memory()));
        let issuer = AwsAttestation::new(AccountId::parse("111122223333").unwrap(), records.clone(), "cell-a");
        (records, issuer)
    }

    async fn issued_task(attestation: &AwsAttestation, arn: &str) -> Result<NodeSubject> {
        attestation.attest(arn).await?.process().cloned().ok_or_else(|| forbidden("Expected task"))
    }

    #[tokio::test]
    async fn operator_roles_are_home_only_and_do_not_overlap_pool_tasks() {
        let (_, issuer) = attestation();
        let role = "rtdb.cell-a.operator.alice";
        let arn = caller(role).replace(TASK, "session");
        let subject = issuer.attest(&arn).await.unwrap();
        assert_eq!(subject.uris(&rtdb_identity::UrnSubjectCodec::rtdb()), ["urn:rtdb:operator:cell-a/alice"]);
        assert!(subject.process().is_none());
        assert!(issuer.attest(&caller_in("222233334444", role)).await.is_err());
        assert!(issuer.attest(&caller("rtdb.cell-b.operator.alice")).await.is_err());
        assert!(issuer.attest(&caller("rtdb.cell-a.operator.bad.name")).await.is_err());
        for kind in ["node", "worker", "follower", "analytical"] {
            let task = issued_task(&issuer, &caller(&format!("rtdb.cell-a.operator.{kind}"))).await.unwrap();
            assert_eq!(task.scope.pool(), "operator");
        }
    }

    #[tokio::test]
    async fn pool_tasks_name_their_pool_and_nothing_else() {
        let (_, issuance) = attestation();
        let node = issued_task(&issuance, &caller("rtdb.cell-a.pool-1.node")).await.unwrap();
        let worker = issued_task(&issuance, &caller("rtdb.cell-a.pool-1.worker")).await.unwrap();
        assert_eq!(node, worker, "a certificate does not say which kind of task asked for it");
        assert_eq!(node.scope, PoolAddress::new("cell-a", "pool-1").unwrap());
    }

    #[tokio::test]
    async fn the_control_plane_is_the_control_pool() {
        let (_, issuance) = attestation();
        let subject = issued_task(&issuance, &caller("rtdb.cell-a.control")).await.unwrap();
        assert_eq!(subject.scope, PoolAddress::control("cell-a").unwrap());
    }

    #[tokio::test]
    async fn member_tasks_can_obtain_only_their_own_accounts_pool_identity() {
        let account = "222233334444";
        let other = "333344445555";
        let (records, issuance) = attestation();
        for id in [account, other] {
            records.set(&AccountId::parse(id).unwrap(), 0, CellAccountState::Open).await.unwrap();
        }
        let pool = "m-222233334444-app";
        let role = format!("rtdb.cell-a.{pool}.follower");
        let subject = issued_task(&issuance, &caller_in(account, &role)).await.unwrap();
        assert_eq!(subject.scope, PoolAddress::new("cell-a", pool).unwrap());
        assert_eq!(subject.role, PoolRole::Follower);
        assert!(issued_task(&issuance, &caller_in(other, &role)).await.is_err());
        assert!(issued_task(&issuance, &caller(&role)).await.is_err());
        assert!(issued_task(&issuance, &caller_in(account, "rtdb.cell-a.app.node")).await.is_err());
        assert!(issued_task(&issuance, &caller_in(account, "rtdb.cell-a.control")).await.is_err());
        assert!(issued_task(&issuance, &caller_in("444455556666", "rtdb.cell-a.m-444455556666-app.node")).await.is_err());
    }

    #[test]
    fn only_a_home_role_of_three_segments_names_a_reserved_pool() {
        assert_eq!(parse_task_role(true, "rtdb.cell-a.control").unwrap(), ("cell-a", CONTROL_POOL, PoolRole::Control));
        assert_eq!(parse_task_role(true, "rtdb.cell-a.ingress").unwrap(), ("cell-a", INGRESS_POOL, PoolRole::Ingress));
        for (home, role) in [
            (false, "rtdb.cell-a.control"), (true, "other.cell-a.control"), (true, "rtdb.cell-a.node"),
            (true, "rtdb.cell-a.pool-1.control"), (true, "rtdb.cell-a.control.node"), (true, "rtdb.cell-a"),
        ] {
            assert!(parse_task_role(home, role).is_err(), "{home} {role}");
        }
    }

    #[test]
    fn a_task_session_is_the_plain_form_of_an_id_that_is_not_nil() {
        assert_eq!(task_node(TASK).unwrap(), Uuid::parse_str(TASK).unwrap());
        for session in [
            "01234567-89ab-cdef-0123-456789abcdef", "{01234567-89ab-cdef-0123-456789abcdef}", "0123456789abcdef",
            "0123456789abcdef0123456789abcdeg", "00000000000000000000000000000000",
        ] {
            assert!(task_node(session).is_err(), "{session}");
        }
    }

    #[test]
    fn a_member_pool_states_a_twelve_digit_owner_and_a_name() {
        assert_eq!(member_pool_owner("m-222233334444-app"), Some("222233334444"));
        for pool in ["app", "m-222233334444", "m-222233334444-", "m-22223333444-app", "m-22223333444x-app"] {
            assert_eq!(member_pool_owner(pool), None, "{pool}");
        }
    }

    #[tokio::test]
    async fn no_pool_task_names_a_reserved_pool() {
        let (_, issuance) = attestation();
        for pool in [CONTROL_POOL, INGRESS_POOL] {
            for kind in ["node", "worker", "follower", "analytical"] {
                let role = format!("rtdb.cell-a.{pool}.{kind}");
                assert!(issued_task(&issuance, &caller(&role)).await.is_err(), "{role}");
            }
        }
    }

    #[tokio::test]
    async fn only_a_follower_or_analytical_task_role_is_issued_a_certificate_naming_a_role() {
        let (_, issuance) = attestation();
        for (role, issued) in [
            ("rtdb.cell-a.pool-1.node", PoolRole::Member), ("rtdb.cell-a.pool-2.worker", PoolRole::Member),
            ("rtdb.cell-a.control", PoolRole::Control), ("rtdb.cell-a.ingress", PoolRole::Ingress),
        ] {
            let subject = issued_task(&issuance, &caller(role)).await.unwrap();
            assert_eq!(subject.role, issued, "{role}");
            let uris = rtdb_identity_records::SubjectCodec::encode(&rtdb_identity::UrnSubjectCodec::rtdb(), &subject);
            assert!(uris.iter().all(|uri| !uri.starts_with("urn:rtdb:role:")), "{role}");
        }
        let follower = issued_task(&issuance, &caller("rtdb.cell-a.pool-1.follower")).await.unwrap();
        assert_eq!((follower.role, &follower.scope), (PoolRole::Follower, &PoolAddress::new("cell-a", "pool-1").unwrap()));
        let uris = rtdb_identity_records::SubjectCodec::encode(&rtdb_identity::UrnSubjectCodec::rtdb(), &follower);
        assert!(uris.contains(&"urn:rtdb:role:follower".to_owned()));
        let reader = issued_task(&issuance, &caller("rtdb.cell-a.pool-1.analytical")).await.unwrap();
        assert_eq!((reader.role, &reader.scope), (PoolRole::AnalyticalReader, &PoolAddress::new("cell-a", "pool-1").unwrap()));
        let uris = rtdb_identity_records::SubjectCodec::encode(&rtdb_identity::UrnSubjectCodec::rtdb(), &reader);
        assert!(uris.contains(&"urn:rtdb:role:analytical-reader".to_owned()));
        assert!(issued_task(&issuance, &caller("rtdb.cell-a.control.analytical")).await.is_err());
    }

    #[tokio::test]
    async fn any_other_task_role_is_refused() {
        let (_, issuance) = attestation();
        for role in [
            "rtdb.cell-a.node",
            "rtdb.cell-a.worker",
            "rtdb.cell-a.pool-1.ingress",
            "rtdb.cell-a.pool-1.control",
            "rtdb.cell-a.control.node",
            "rtdb.cell-a.ingress.node",
            "rtdb.cell-a.ingress.follower",
            "rtdb.cell-b.ingress",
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
            assert!(issued_task(&issuance, &caller(role)).await.is_err(), "{role}");
        }
    }

    #[tokio::test]
    async fn only_the_cell_home_ingress_task_can_obtain_the_ingress_identity() {
        let (_, issuance) = attestation();
        let subject = issued_task(&issuance, &caller("rtdb.cell-a.ingress")).await.unwrap();
        assert!(subject.scope.is_ingress());
        assert!(issued_task(&issuance, &caller_in("222233334444", "rtdb.cell-a.ingress")).await.is_err());
    }

    struct UnusedCa;

    #[async_trait::async_trait]
    impl CertificateAuthority for UnusedCa {
        async fn issue(&self, _: &[u8], _: &IssuableSubject, _: SystemTime) -> Result<Certificate> {
            panic!("a refused request cannot reach the certificate authority");
        }
    }

    #[tokio::test]
    async fn iam_event_without_a_body_refuses_with_a_typed_error() {
        let (_, attestation) = attestation();
        let issuance = Issuance::new(attestation);
        let event = serde_json::json!({
            "requestContext": { "authorizer": { "iam": { "userArn": caller("rtdb.cell-a.pool-1.node") } } }
        });
        let response = handle(&issuance, &UnusedCa, &event, bijection_effects::WallTime::UNIX_EPOCH).await;
        assert_eq!(response["statusCode"], 403);
        let body: serde_json::Value = serde_json::from_str(response["body"].as_str().unwrap()).unwrap();
        assert_eq!(body["code"], "rtdb.identity/issuance-refused");
    }

    fn csr(key: &rcgen::KeyPair, uris: &[&str]) -> Vec<u8> {
        let mut params = rcgen::CertificateParams::default();
        params.subject_alt_names = uris.iter().map(|uri| rcgen::SanType::URI((*uri).try_into().unwrap())).collect();
        params.serialize_request(key).unwrap().der().to_vec()
    }

    fn event(arn: &str, csr: &[u8]) -> serde_json::Value {
        serde_json::json!({
            "requestContext": { "authorizer": { "iam": { "userArn": arn } } },
            "body": serde_json::to_string(&Request::new(csr)).unwrap(),
        })
    }

    #[tokio::test]
    async fn instance_roles_and_zone_requests_are_refused_before_signing() {
        let (_, attestation) = attestation();
        let issuer = Issuance::new(attestation);
        let key = rcgen::KeyPair::generate().unwrap();
        let plain = csr(&key, &[]);
        let zone = rtdb_identity::test_support::zone_uri("euw1-az1").unwrap();
        let zoned = csr(&key, &[&zone]);
        let instance = "arn:aws:sts::111122223333:assumed-role/cell-a-keeper/i-0123456789abcdef0";
        let task = caller("rtdb.cell-a.orders.node");
        let mut corrupted = plain.clone();
        *corrupted.last_mut().unwrap() ^= 1;
        for (arn, csr) in [
            (instance, plain.as_slice()),
            (instance, zoned.as_slice()),
            (task.as_str(), zoned.as_slice()),
            (task.as_str(), corrupted.as_slice()),
        ] {
            let response = handle(&issuer, &UnusedCa, &event(arn, csr), bijection_effects::WallTime::UNIX_EPOCH).await;
            assert_eq!(response["statusCode"], 403, "{arn}");
            assert_eq!(response["body"], r#"{"code":"rtdb.identity/issuance-refused"}"#);
        }
    }

    #[tokio::test]
    async fn issuance_follows_open_close_and_reopen_without_rebuilding_the_issuer() {
        let (records, issuance) = attestation();
        let account = AccountId::parse("222233334444").unwrap();
        let arn = caller_in(account.as_str(), "rtdb.cell-a.m-222233334444-app.node");
        assert_eq!(issued_task(&issuance, &arn).await.unwrap_err().category(), AnomalyCategory::Forbidden);
        records.set(&account, 0, CellAccountState::Open).await.unwrap();
        assert!(issued_task(&issuance, &arn).await.is_ok());
        records.set(&account, 1, CellAccountState::Closed).await.unwrap();
        assert_eq!(issued_task(&issuance, &arn).await.unwrap_err().category(), AnomalyCategory::Forbidden);
        records.set(&account, 2, CellAccountState::Open).await.unwrap();
        assert!(issued_task(&issuance, &arn).await.is_ok());
    }

    #[tokio::test]
    async fn an_unavailable_account_view_never_admits_a_member_or_blocks_home_bootstrap() {
        struct Unavailable;

        #[async_trait::async_trait]
        impl CellAccountSource for Unavailable {
            async fn current(&self, _: &AccountId) -> Result<Option<rtdb_domain::cell_account::CellAccount>> {
                Err(super::super::unavailable(crate::errors::ISSUANCE, "account view unavailable"))
            }
        }

        let issuance = AwsAttestation::new(
            AccountId::parse("111122223333").unwrap(), Arc::new(Unavailable), "cell-a",
        );
        let arn = caller_in("222233334444", "rtdb.cell-a.m-222233334444-app.follower");
        assert_eq!(issued_task(&issuance, &arn).await.unwrap_err().category(), AnomalyCategory::Unavailable);
        assert!(issued_task(&issuance, &caller("rtdb.cell-a.control")).await.is_ok());
    }

    #[tokio::test]
    async fn a_denied_account_read_answers_the_caller_a_definite_storage_denial_before_signing() {
        struct Denied;

        #[async_trait::async_trait]
        impl CellAccountSource for Denied {
            async fn current(&self, _: &AccountId) -> Result<Option<rtdb_domain::cell_account::CellAccount>> {
                Err(Anomaly::from(rtdb_unit_contract::Error::PermissionDenied {
                    key: "registers/rtdb/cell/cell-a/cell-admin/rtdb-identity-records/member-account/222233334444".into(),
                    message: "AccessDenied".into(),
                }))
            }
        }

        let issuance = Issuance::new(AwsAttestation::new(AccountId::parse("111122223333").unwrap(), Arc::new(Denied), "cell-a"));
        let arn = caller_in("222233334444", "rtdb.cell-a.m-222233334444-app.node");
        let response = handle(&issuance, &UnusedCa, &event(&arn, &csr(&rcgen::KeyPair::generate().unwrap(), &[])),
            bijection_effects::WallTime::UNIX_EPOCH).await;
        assert_eq!(response["statusCode"], 403);
        assert_eq!(response["body"], r#"{"code":"rtdb.storage/permission-denied"}"#);
    }

}
