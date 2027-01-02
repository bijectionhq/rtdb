//! The disposable single-keeper cell used by the local recovery case.

use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use rcgen::string::Ia5String;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer,
    KeyPair, KeyUsagePurpose, PKCS_ED25519, SanType,
};
use rtdb_adapter_api::{
    RtdbClient,
    typed::table_versions::cut_from_wire,
    v1::{QueryFrame, QueryRequest, query_frame::Outcome, query_request},
};
use rtdb_identity::{UrnSubjectCodec, test_support::keeper_uris};
use rtdb_identity_records::{NodeSubject, PoolAddress, SubjectCodec};
use tokio::{
    process::{Child, Command},
    time::{sleep, timeout},
};
use tonic::{
    Request,
    transport::{Certificate as TrustAnchor, ClientTlsConfig, Endpoint},
};
use uuid::Uuid;

use crate::{PgwireTls, ServiceEndpoints};

const CELL: &str = "local-recovery";
const POOL: &str = "local";
const ZONE: &str = "local1-az1";
const HOSTNAME: &str = "local.recovery.test";
const DATABASE: &str = "rtdb";
const USER: &str = "rtdb";

/// The keeper outlives both `rtdb` boots. Its private directory belongs to the enclosing case.
pub(crate) struct RecoveryFixture {
    _keeper: Child,
    pub(crate) configs: [PathBuf; 2],
    pub(crate) id: Uuid,
    pub(crate) tls: PgwireTls,
    trust_pem: String,
}

impl RecoveryFixture {
    pub(crate) async fn provision(
        root: &Path,
        rtdb: &Path,
        keeper: &Path,
        within: Duration,
    ) -> Result<Self, String> {
        timeout(within, Self::prepare(root, rtdb, keeper))
            .await
            .map_err(|_| "the local recovery cell did not become ready".to_owned())?
            .map_err(|error| error.to_string())
    }

    async fn prepare(root: &Path, rtdb: &Path, keeper: &Path) -> FixtureResult<Self> {
        for directory in ["registers", "keys", "cache", "logkeeper", "keeper-segments"] {
            std::fs::create_dir(root.join(directory))?;
        }
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
        ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
        ca_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "RTDB recovery fixture CA");
        let ca_key = KeyPair::generate_for(&PKCS_ED25519)?;
        let ca = ca_params.self_signed(&ca_key)?;
        let issuer = Issuer::new(ca_params, ca_key);
        let ca_path = root.join("trust.pem");
        let trust_pem = ca.pem();
        std::fs::write(&ca_path, &trust_pem)?;

        let keeper_id = Uuid::new_v4();
        let keeper_identity = write_identity(root, "keeper", keeper_id, Process::Keeper, &issuer)?;
        let keeper_config = root.join("keeper.json");
        std::fs::write(
            &keeper_config,
            serde_json::to_vec(&serde_json::json!({
                "keeper": keeper_id, "listen": "[::1]:0", "local_single_keeper": true, "quiet_ms": 1000,
                "data": root.join("keeper-segments"), "certificate": keeper_identity.certificate,
                "private_key": keeper_identity.pem_key, "ca": ca_path,
                "hints": { "cluster": CELL, "directory": root.join("logkeeper") },
                "key_buckets": { "directory": root.join("keys/log") },
            }))?,
        )?;
        let keeper_log = root
            .parent()
            .expect("fixture state has a case directory")
            .join("keeper.log");
        let output = std::fs::File::create(&keeper_log)?;
        let mut keeper = Command::new(keeper)
            .args(["keeper", "--config"])
            .arg(keeper_config)
            .arg("--parent-stdin")
            .stdin(Stdio::piped())
            .stderr(output.try_clone()?)
            .stdout(output)
            .kill_on_drop(true)
            .spawn()?;
        let hint = root
            .join("logkeeper/hint")
            .join(CELL)
            .join("_keepers")
            .join(keeper_id.simple().to_string());
        while !hint.exists() {
            if let Some(status) = keeper.try_wait()? {
                return Err(format!(
                    "the recovery keeper exited with {status} before publishing its hint"
                )
                .into());
            }
            sleep(Duration::from_millis(50)).await;
        }

        let mut password_bytes = [0; 24];
        rtdb_effects::system::entropy().fill_bytes(&mut password_bytes)?;
        let password = STANDARD.encode(password_bytes);
        // A random password used once in this disposable cell needs no expensive work factor.
        let password_hash = bcrypt::hash(password.as_bytes(), 4)?;
        let id = Uuid::new_v4();
        let configs = [root.join("first.yaml"), root.join("restart.yaml")];
        for (index, config) in configs.iter().enumerate() {
            let node = write_identity(
                root,
                &format!("node-{index}"),
                Uuid::new_v4(),
                Process::Member,
                &issuer,
            )?;
            let control = write_identity(
                root,
                &format!("control-{index}"),
                Uuid::new_v4(),
                Process::Control,
                &issuer,
            )?;
            std::fs::write(
                config,
                document(root, &ca_path, &node, &control, id, &password_hash),
            )?;
        }
        setup(rtdb, &configs[0], &["bind-pool-domain", "--pool", POOL]).await?;
        setup(
            rtdb,
            &configs[0],
            &[
                "due-signing-key",
                "--cell",
                CELL,
                "--pool",
                POOL,
                "--version",
                "1",
            ],
        )
        .await?;
        Ok(Self {
            _keeper: keeper,
            configs,
            id,
            trust_pem,
            tls: PgwireTls {
                certificate: ca.der().as_ref().to_vec(),
                password,
                server_name: Some(HOSTNAME.into()),
            },
        })
    }

    /// Obtains the database's typed read cut so the writer is available on pgwire after each boot.
    pub(crate) async fn open_writer(
        &self,
        endpoints: &ServiceEndpoints,
        within: Duration,
    ) -> Result<(), String> {
        let address = std::net::SocketAddr::new(
            endpoints
                .pgwire
                .host
                .parse::<std::net::IpAddr>()
                .map_err(|error| error.to_string())?,
            endpoints.pgwire.port,
        );
        let uri = format!("https://{address}");
        let tls = ClientTlsConfig::new()
            .domain_name(HOSTNAME)
            .ca_certificate(TrustAnchor::from_pem(&self.trust_pem));
        let connector = Endpoint::from_shared(uri)
            .and_then(|endpoint| endpoint.tls_config(tls))
            .map_err(|error| error.to_string())?
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(4));
        let mut client = RtdbClient::new(connector.connect_lazy());
        let authorization = format!(
            "Basic {}",
            STANDARD.encode(format!("{USER}:{}", self.tls.password))
        )
        .parse::<tonic::metadata::MetadataValue<_>>()
        .map_err(|error| error.to_string())?;
        let clock = rtdb_effects::system::monotonic();
        let deadline = clock.now() + within;
        loop {
            let mut request = Request::new(opening_read(self.id));
            request
                .metadata_mut()
                .insert("authorization", authorization.clone());
            let error = match client.read(request).await {
                Ok(response) => match response.into_inner().message().await {
                    Ok(Some(frame)) if is_opening_cut(&frame, self.id) => return Ok(()),
                    Ok(Some(QueryFrame { outcome: Some(Outcome::Refusal(_)), .. })) => "the typed head read was refused".to_owned(),
                    Ok(Some(_)) => return Err("the typed head read returned an invalid opening cut".to_owned()),
                    Ok(None) => "the typed head read returned no cut".to_owned(),
                    Err(error) => error.to_string(),
                },
                Err(error) => error.to_string(),
            };
            if clock.now() >= deadline {
                return Err(format!("could not open the recovery writer: {error}"));
            }
            sleep(Duration::from_millis(200)).await;
        }
    }
}

// A parked database can answer an ordinary head read without attaching the writer pgwire needs.
// Asking for a signed cut requires the serving path on this single-member pool.
fn opening_read(id: Uuid) -> QueryRequest {
    QueryRequest {
        database: DATABASE.into(),
        identity: Some(query_request::Identity::DatabaseId(id.as_bytes().to_vec().into())),
        signed_cut: Some(Default::default()),
        ..Default::default()
    }
}

fn is_opening_cut(frame: &QueryFrame, id: Uuid) -> bool {
    let Some(Outcome::Page(page)) = &frame.outcome else { return false; };
    if frame.database_id.as_ref() != id.as_bytes() || !page.complete || page.signed_cut.is_none() {
        return false;
    }
    page.cut.as_ref().is_some_and(|wire| {
        cut_from_wire(wire).is_ok_and(|cut| cut.basis.database_id() == *id.as_bytes())
    })
}

#[test]
fn the_recovery_writer_opens_only_on_a_complete_cut_for_the_requested_database() {
    use rtdb_adapter_api::v1::tables::{Cut, ReadPage};

    let id = Uuid::from_bytes([7; 16]);
    let other = Uuid::from_bytes([8; 16]);
    let request = opening_read(id);
    assert!(request.signed_cut.is_some());
    assert_eq!(request.identity, Some(query_request::Identity::DatabaseId(id.as_bytes().to_vec().into())));
    let page = |database: Uuid, position, complete, signed: bool| Outcome::Page(ReadPage {
        complete,
        signed_cut: signed.then(Default::default),
        cut: Some(Cut {
            database_id: database.as_bytes().to_vec().into(),
            position,
            time_micros: None,
        }),
        ..Default::default()
    });
    let mut frame = QueryFrame {
        database_id: id.as_bytes().to_vec().into(),
        outcome: Some(Outcome::Refusal(Default::default())),
    };
    assert!(!is_opening_cut(&frame, id));
    frame.outcome = Some(page(id, None, true, true));
    assert!(!is_opening_cut(&frame, id));
    frame.outcome = Some(page(id, Some(0), false, true));
    assert!(!is_opening_cut(&frame, id));
    frame.outcome = Some(page(other, Some(0), true, true));
    assert!(!is_opening_cut(&frame, id));
    frame.outcome = Some(page(id, Some(0), true, false));
    assert!(!is_opening_cut(&frame, id));
    frame.outcome = Some(page(id, Some(0), true, true));
    assert!(is_opening_cut(&frame, id));
    frame.database_id = other.as_bytes().to_vec().into();
    assert!(!is_opening_cut(&frame, id));
}

type FixtureResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct IdentityFiles {
    certificate: PathBuf,
    der_key: PathBuf,
    pem_key: PathBuf,
}

enum Process { Keeper, Member, Control }

fn write_identity(
    root: &Path,
    role: &str,
    id: Uuid,
    process: Process,
    issuer: &Issuer<'_, KeyPair>,
) -> FixtureResult<IdentityFiles> {
    let codec = UrnSubjectCodec::rtdb();
    let (hosts, uris) = match process {
        Process::Keeper => (Vec::new(), keeper_uris(id, CELL, ZONE)?),
        Process::Member => {
            let member = NodeSubject::member(id.try_into()?, PoolAddress::new(CELL, POOL)?)
                .with_domain(POOL.to_owned().try_into()?)?;
            (vec![HOSTNAME.to_owned()], codec.encode(&member))
        }
        Process::Control => {
            let control = NodeSubject::member(id.try_into()?, PoolAddress::control(CELL)?);
            (Vec::new(), codec.encode(&control))
        }
    };
    let mut params = CertificateParams::new(hosts)?;
    for uri in uris {
        params.subject_alt_names.push(SanType::URI(Ia5String::try_from(uri)?));
    }
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, id.to_string());
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let key = KeyPair::generate_for(&PKCS_ED25519)?;
    let certificate: Certificate = params.signed_by(&key, issuer)?;
    let files = IdentityFiles {
        certificate: root.join(format!("{role}.pem")),
        der_key: root.join(format!("{role}.der")),
        pem_key: root.join(format!("{role}.key")),
    };
    std::fs::write(&files.certificate, certificate.pem())?;
    std::fs::write(&files.der_key, key.serialize_der())?;
    std::fs::write(&files.pem_key, key.serialize_pem())?;
    Ok(files)
}

fn document(
    root: &Path,
    ca: &Path,
    node: &IdentityFiles,
    control: &IdentityFiles,
    id: Uuid,
    hash: &str,
) -> String {
    let path = |path: &Path| serde_json::json!(path).to_string();
    let identity = |files: &IdentityFiles| {
        format!(
            "{{certificate: {}, privateKey: {}}}",
            path(&files.certificate),
            path(&files.der_key)
        )
    };
    let authentication = format!(
        "!UserList {{users: {{{USER}: {{incarnation: 00000000-0000-0000-0000-000000000001, password: !BCrypt {hash:?}}}}}, rules: [{{method: PASSWORD}}], grants: {{{USER}: {{\"*\": {{access: READ_WRITE}}}}}}}}"
    );
    format!(
        "\
deployment:
  local:
    directory: {root_path}
    trust: {trust}
    identity: {node}
    keepers: {{zones: [{ZONE}], quietMs: 1000}}
    domain: {POOL}
    keys: {{directory: {keys}}}
process:
  local:
    controlIdentity: {control}
    control:
      peer: '[::1]:0'
      operator: '[::1]:0'
      legalErasureBound: P2D
      configuredAccess: {authentication}
      genesisDatabases:
        - name: {DATABASE}
          pool: {POOL}
          databaseId: '{id}'
          statement: '5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a'
          access: {{state: granted, subject: {USER}, incarnation: 00000000-0000-0000-0000-000000000001}}
    node:
      peer: '[::1]:0'
      clientPort: 0
      poolClass: local
      maxNodes: 2
      memberTtlSecs: 5
      cache: {cache}
      quotaBytes: 1073741824
      maxRecordBytes: 1048576
      engine:
        authn: {authentication}
        peerCache: {{enabled: false}}
",
        root_path = path(root),
        trust = path(ca),
        node = identity(node),
        control = identity(control),
        keys = path(&root.join("keys")),
        cache = path(&root.join("cache"))
    )
}

async fn setup(rtdb: &Path, config: &Path, args: &[&str]) -> FixtureResult<()> {
    let (verb, flags) = args.split_first().expect("the setup command has a verb");
    let output = Command::new(rtdb)
        .arg(verb)
        .arg("--config")
        .arg(config)
        .args(flags)
        .kill_on_drop(true)
        .output()
        .await?;
    if !output.status.success() {
        return Err(format!(
            "rtdb {verb} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(())
}
