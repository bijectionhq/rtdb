use std::sync::Arc;

use base64::Engine;
use rtdb_identity_records::issuer_records::accounts::CellAccountSource;
use rtdb_domain::cell_account::{AccountId, CellAccountState};
use rtdb_identity::{Certificate, issuance::{CertificateAuthority, IssuableSubject, Issuance, PlatformAttestation}};
use rtdb_identity_records::{CONTROL_POOL, INGRESS_POOL, NodeSubject, PoolAddress, PoolRole, KEEPERS_POOL};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}};
use rtdb_domain::{names::{AvailabilityZoneId, NodeId}};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub struct AwsAttestation {
    account: AccountId,
    members: Arc<dyn CellAccountSource>,
    cell: String,
    keepers: Option<KeeperAttestation>,
}

/// Reads the EC2 control plane's placement for a home-account instance in the configured region.
#[async_trait::async_trait]
pub trait KeeperPlacement: Send + Sync {
    async fn zone(&self, instance: &str) -> Result<Option<AvailabilityZoneId>>;
}

struct KeeperAttestation {
    role: String,
    region: String,
    placement: Arc<dyn KeeperPlacement>,
}

fn parse_pool_role(kind: &str) -> Result<PoolRole> {
    match kind {
        "node" | "worker" => Ok(PoolRole::Member),
        "follower" => Ok(PoolRole::Follower),
        "analytical" => Ok(PoolRole::AnalyticalReader),
        _ => Err(forbidden("The caller's role is not an RTDB task role")),
    }
}

fn parse_task_role(home: bool, role_name: &str) -> Result<(&str, &str, PoolRole)> {
    let parts: Vec<&str> = role_name.split('.').collect();
    match parts.as_slice() {
        ["rtdb", cell, "control"] if home => Ok((*cell, CONTROL_POOL, PoolRole::Control)),
        ["rtdb", cell, "ingress"] if home => Ok((*cell, INGRESS_POOL, PoolRole::Ingress)),
        ["rtdb", cell, pool, kind] if !matches!(*pool, CONTROL_POOL | INGRESS_POOL | KEEPERS_POOL) => {
            Ok((*cell, *pool, parse_pool_role(kind)?))
        }
        _ => Err(forbidden("The caller's role is not an RTDB task role")),
    }
}

fn check_pool_owner(home: bool, account: &str, pool: &str) -> Result<()> {
    let cell_account = pool.strip_prefix("m-")
        .and_then(|name| name.split_once('-'))
        .filter(|(owner, name)| owner.len() == 12 && owner.bytes().all(|byte| byte.is_ascii_digit()) && !name.is_empty())
        .map(|(owner, _)| owner);
    if (home && cell_account.is_some()) || (!home && cell_account != Some(account)) {
        return Err(forbidden("The caller's account does not own the pool namespace"));
    }
    Ok(())
}

impl AwsAttestation {
    pub fn new(account: AccountId, members: Arc<dyn CellAccountSource>, cell: impl rtdb_value::error::Wording) -> Self {
        Self { account, members, cell: cell.worded(), keepers: None }
    }

    pub fn with_keepers(mut self, role: String, region: String, placement: Arc<dyn KeeperPlacement>) -> Self {
        self.keepers = Some(KeeperAttestation { role, region, placement });
        self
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
        if !home {
            let account = crate::accounts::aws_account_id(account).map_err(|_| forbidden("Malformed caller account"))?;
            let current = self.members.current(&account).await?;
            if !current.is_some_and(|record| record.state == CellAccountState::Open) {
                return Err(forbidden("The caller's account is outside the cell"));
            }
        }
        NodeSubject::of_role(node, scope, role)
    }

    fn try_attest_operator(&self, account: &str, role: &str, session: &str) -> Result<Option<IssuableSubject>> {
        let Some(name) = role.strip_prefix(&format!("rtdb.{}.operator.", self.cell)) else {
            return Ok(None);
        };
        if matches!(name, "node" | "worker" | "follower" | "analytical") {
            return Ok(None);
        }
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

    async fn attest(&self, caller_arn: &str, requested_zone: Option<&AvailabilityZoneId>) -> Result<IssuableSubject> {
        let (account, role, session) = caller_parts(caller_arn)?;
        if let Some(keepers) = &self.keepers
            && account == self.account.as_str()
            && role == keepers.role
        {
            return self.attest_keeper(keepers, account, session, requested_zone).await;
        }
        if requested_zone.is_some() {
            return Err(forbidden("Only the keeper role can request a zone URI"));
        }
        if let Some(operator) = self.try_attest_operator(account, role, session)? {
            return Ok(operator);
        }
        IssuableSubject::task(self.subject(account, role, session).await?)
    }
}

impl AwsAttestation {
    async fn attest_keeper(
        &self,
        keepers: &KeeperAttestation,
        account: &str,
        session: &str,
        requested_zone: Option<&AvailabilityZoneId>,
    ) -> Result<IssuableSubject> {
        let zone = requested_zone.ok_or_else(|| forbidden("A keeper must request exactly one zone URI"))?;
        let instance = instance_id(session)?;
        let attested = keepers.placement.zone(instance).await?
            .filter(|actual| actual == zone)
            .ok_or_else(|| forbidden("The requested zone does not match the caller instance's placement"))?;
        let node = keeper_node(account, &keepers.region, instance)?;
        IssuableSubject::keeper(node, &self.cell, attested)
    }
}

fn caller_parts(arn: &str) -> Result<(&str, &str, &str)> {
    let rest = arn.strip_prefix("arn:aws:sts::").ok_or_else(|| forbidden("The caller is not an assumed role"))?;
    let (account, rest) = rest.split_once(':').ok_or_else(|| forbidden("Malformed caller ARN"))?;
    let role = rest.strip_prefix("assumed-role/").ok_or_else(|| forbidden("The caller is not an assumed role"))?;
    let (name, session) = role.split_once('/').ok_or_else(|| forbidden("Malformed caller ARN"))?;
    Ok((account, name, session))
}

pub(crate) fn instance_id(session: &str) -> Result<&str> {
    let suffix = session.strip_prefix("i-").ok_or_else(|| forbidden("The keeper's session is not an EC2 instance ID"))?;
    if !crate::aws_step::instance_id_len_valid(suffix.len()) || !suffix.bytes().all(crate::aws_step::lower_hex_byte) {
        return Err(forbidden("The keeper's session is not an EC2 instance ID"));
    }
    Ok(session)
}

fn keeper_node(account: &str, region: &str, instance: &str) -> Result<NodeId> {
    let hash = Sha256::digest(format!("rtdb-ec2-keeper/v1\0{account}\0{region}\0{instance}"));
    let mut id = [0; 16];
    for (byte, hash_byte) in id.iter_mut().zip(hash) { *byte = hash_byte; }
    id[6] = (id[6] & 0x0f) | 0x80;
    id[8] = (id[8] & 0x3f) | 0x80;
    NodeId::new(Uuid::from_bytes(id))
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

/// ECS task ids are 32 hex digits; the node id is that UUID.
fn task_node(session: &str) -> Result<Uuid> {
    if !crate::aws_step::task_node_len_valid(session.len()) || !session.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(forbidden("The caller's session is not an ECS task"));
    }
    match Uuid::parse_str(session) {
        Ok(id) if !id.is_nil() => Ok(id),
        Ok(_) | Err(_) => Err(forbidden("The caller's session is not an ECS task")),
    }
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
        attestation.attest(arn, None).await?.process().cloned().ok_or_else(|| forbidden("Expected task"))
    }

    #[tokio::test]
    async fn operator_roles_are_home_only_and_do_not_overlap_pool_tasks() {
        let (_, issuer) = attestation();
        let role = "rtdb.cell-a.operator.alice";
        let arn = caller(role).replace(TASK, "session");
        let subject = issuer.attest(&arn, None).await.unwrap();
        assert_eq!(subject.uris(&rtdb_identity::UrnSubjectCodec::logkeeper()), ["urn:rtdb:operator:cell-a/alice"]);
        assert!(subject.process().is_none());
        assert!(issuer.attest(&caller_in("222233334444", role), None).await.is_err());
        assert!(issuer.attest(&caller("rtdb.cell-b.operator.alice"), None).await.is_err());
        assert!(issuer.attest(&caller("rtdb.cell-a.operator.bad.name"), None).await.is_err());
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

    #[tokio::test]
    async fn no_pool_task_names_a_reserved_pool() {
        let (_, issuance) = attestation();
        for pool in [CONTROL_POOL, "keepers"] {
            for kind in ["node", "worker"] {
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
            let uris = rtdb_identity_records::SubjectCodec::encode(&rtdb_identity::UrnSubjectCodec::logkeeper(), &subject);
            assert!(uris.iter().all(|uri| !uri.starts_with("urn:rtdb:role:")), "{role}");
        }
        let follower = issued_task(&issuance, &caller("rtdb.cell-a.pool-1.follower")).await.unwrap();
        assert_eq!((follower.role, &follower.scope), (PoolRole::Follower, &PoolAddress::new("cell-a", "pool-1").unwrap()));
        let uris = rtdb_identity_records::SubjectCodec::encode(&rtdb_identity::UrnSubjectCodec::logkeeper(), &follower);
        assert!(uris.contains(&"urn:rtdb:role:follower".to_owned()));
        let reader = issued_task(&issuance, &caller("rtdb.cell-a.pool-1.analytical")).await.unwrap();
        assert_eq!((reader.role, &reader.scope), (PoolRole::AnalyticalReader, &PoolAddress::new("cell-a", "pool-1").unwrap()));
        let uris = rtdb_identity_records::SubjectCodec::encode(&rtdb_identity::UrnSubjectCodec::logkeeper(), &reader);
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
    #[tokio::test]
    async fn iam_event_without_a_body_refuses_with_a_typed_error() {
        struct UnusedCa;

        #[async_trait::async_trait]
        impl CertificateAuthority for UnusedCa {
            async fn issue(&self, _: &[u8], _: &IssuableSubject, _: SystemTime) -> Result<Certificate> {
                panic!("an event that lacks a CSR cannot reach the certificate authority");
            }
        }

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

    const KEEPER: &str = "arn:aws:sts::111122223333:assumed-role/cell-a-keeper/i-0123456789abcdef0";

    struct Placement(Option<AvailabilityZoneId>);

    #[async_trait::async_trait]
    impl KeeperPlacement for Placement {
        async fn zone(&self, instance: &str) -> Result<Option<AvailabilityZoneId>> {
            assert_eq!(instance, "i-0123456789abcdef0");
            Ok(self.0.clone())
        }
    }

    fn keeper_issuance(zone: Option<&str>) -> Issuance<AwsAttestation> {
        let (_, attestation) = attestation();
        Issuance::new(attestation.with_keepers("cell-a-keeper".into(), "eu-west-1".into(),
            Arc::new(Placement(zone.map(|zone| AvailabilityZoneId::parse(zone).unwrap())))))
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

    struct Ca(std::sync::Mutex<Vec<Vec<String>>>);

    #[async_trait::async_trait]
    impl CertificateAuthority for Ca {
        async fn issue(&self, _: &[u8], subject: &IssuableSubject, _: SystemTime) -> Result<Certificate> {
            let uris = subject.uris(&rtdb_identity::UrnSubjectCodec::logkeeper());
            let mut params = rcgen::CertificateParams::default();
            params.subject_alt_names = uris.iter().map(|uri| rcgen::SanType::URI(uri.as_str().try_into().unwrap())).collect();
            self.0.lock().unwrap().push(uris);
            let leaf = params.self_signed(&rcgen::KeyPair::generate().unwrap()).unwrap();
            Certificate::new(vec![leaf.der().clone()])
        }
    }

    #[tokio::test]
    async fn a_keeper_issue_and_renewal_have_the_same_attested_zone_and_node() {
        let issuer = keeper_issuance(Some("euw1-az1"));
        let ca = Ca(Default::default());
        let key = rcgen::KeyPair::generate().unwrap();
        let csr = csr(&key, &["urn:logkeeper:zone:euw1-az1", "urn:logkeeper:node:00000000-0000-0000-0000-000000000001"]);
        let initial = SystemTime::UNIX_EPOCH;
        for now in [initial, initial + std::time::Duration::from_secs(8 * 60 * 60)] {
            assert_eq!(handle(&issuer, &ca, &event(KEEPER, &csr), bijection_effects::WallTime::from_system_time(now)).await["statusCode"], 200);
        }
        let names = ca.0.into_inner().unwrap();
        assert_eq!(names[0], names[1]);
        assert_eq!(names[0].len(), 4);
        assert!(names[0].contains(&"urn:logkeeper:role:keeper".to_owned()));
        assert!(names[0].contains(&"urn:logkeeper:cluster:cell-a".to_owned()));
        assert!(names[0].contains(&"urn:logkeeper:zone:euw1-az1".to_owned()));
        assert!(!names[0].contains(&"urn:logkeeper:node:00000000-0000-0000-0000-000000000001".to_owned()));
    }

    #[tokio::test]
    async fn keeper_zone_cardinality_role_format_and_placement_fail_before_signing() {
        let issuer = keeper_issuance(Some("euw1-az1"));
        let ca = Ca(Default::default());
        let key = rcgen::KeyPair::generate().unwrap();
        let one = &["urn:logkeeper:zone:euw1-az1"];
        for (arn, names) in [
            (KEEPER, &[][..]),
            (KEEPER, &[one[0], one[0]]),
            (KEEPER, &[one[0], "urn:logkeeper:zone:euw1-az2"]),
            (KEEPER, &["urn:logkeeper:zone:eu-west-1a"]),
            (KEEPER, &["urn:logkeeper:zone:euw1-az2"]),
            ("arn:aws:sts::222233334444:assumed-role/cell-a-keeper/i-0123456789abcdef0", one),
            ("arn:aws:sts::111122223333:assumed-role/cell-a-keeper/not-an-instance", one),
            (&caller("rtdb.cell-a.control"), one),
            (&caller("rtdb.cell-a.ingress"), one),
            (&caller("rtdb.cell-a.orders.node"), one),
            (&caller("rtdb.cell-a.orders.worker"), one),
            (&caller("rtdb.cell-a.orders.follower"), one),
        ] {
            let response = handle(&issuer, &ca, &event(arn, &csr(&key, names)), bijection_effects::WallTime::UNIX_EPOCH).await;
            assert_eq!(response["statusCode"], 403, "{arn}: {names:?}");
            assert_eq!(response["body"], r#"{"code":"rtdb.identity/issuance-refused"}"#);
        }
        let mut corrupted = csr(&key, one);
        *corrupted.last_mut().unwrap() ^= 1;
        assert_eq!(handle(&issuer, &ca, &event(KEEPER, &corrupted), bijection_effects::WallTime::UNIX_EPOCH).await["statusCode"], 403);
        let missing = keeper_issuance(None);
        assert_eq!(handle(&missing, &ca, &event(KEEPER, &csr(&key, one)), bijection_effects::WallTime::UNIX_EPOCH).await["statusCode"], 403);
        assert!(ca.0.into_inner().unwrap().is_empty());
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
                Err(Anomaly::from(rtdb_blob::Error::PermissionDenied {
                    key: "registers/rtdb/cell/cell-a/cell-admin/rtdb-identity-records/member-account/222233334444".into(),
                    message: "AccessDenied".into(),
                }))
            }
        }

        let issuance = Issuance::new(AwsAttestation::new(AccountId::parse("111122223333").unwrap(), Arc::new(Denied), "cell-a"));
        let ca = Ca(Default::default());
        let arn = caller_in("222233334444", "rtdb.cell-a.m-222233334444-app.node");
        let response = handle(&issuance, &ca, &event(&arn, &csr(&rcgen::KeyPair::generate().unwrap(), &[])),
            bijection_effects::WallTime::UNIX_EPOCH).await;
        assert_eq!(response["statusCode"], 403);
        assert_eq!(response["body"], r#"{"code":"rtdb.storage/permission-denied"}"#);
        assert!(ca.0.into_inner().unwrap().is_empty());
    }

}
