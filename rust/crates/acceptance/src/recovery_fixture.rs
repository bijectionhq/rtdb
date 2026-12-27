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
use rtdb_adapter_api::{RtdbClient, v1::tables::{ReadRequest, read_request}};
use tokio::{
    process::{Child, Command},
    time::{Instant, sleep, timeout},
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
/// The role of a certificate that no pool owns: a keeper serves every pool of its cluster.
const KEEPERS: &str = "keepers";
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
        let keeper_identity = write_identity(root, "keeper", keeper_id, KEEPERS, &issuer)?;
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
                POOL,
                &issuer,
            )?;
            let control = write_identity(
                root,
                &format!("control-{index}"),
                Uuid::new_v4(),
                "control",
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
        let deadline = Instant::now() + within;
        loop {
            let mut request = Request::new(ReadRequest {
                database: DATABASE.into(),
                identity: Some(read_request::Identity::DatabaseId(self.id.as_bytes().to_vec().into())),
                ..Default::default()
            });
            request
                .metadata_mut()
                .insert("authorization", authorization.clone());
            let error = match client.read(request).await {
                Ok(response) => match response.into_inner().message().await {
                    Ok(Some(_)) => return Ok(()),
                    Ok(None) => "the typed head read returned no cut".to_owned(),
                    Err(error) => error.to_string(),
                },
                Err(error) => error.to_string(),
            };
            if Instant::now() >= deadline {
                return Err(format!("could not open the recovery writer: {error}"));
            }
            sleep(Duration::from_millis(200)).await;
        }
    }
}

type FixtureResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct IdentityFiles {
    certificate: PathBuf,
    der_key: PathBuf,
    pem_key: PathBuf,
}

fn write_identity(
    root: &Path,
    role: &str,
    id: Uuid,
    pool: &str,
    issuer: &Issuer<'_, KeyPair>,
) -> FixtureResult<IdentityFiles> {
    let mut params = CertificateParams::new(if pool == POOL {
        vec![HOSTNAME.into()]
    } else {
        Vec::new()
    })?;
    let mut names = vec![("node", id.to_string()), ("cluster", CELL.into())];
    // A keeper serves the whole cluster, so its certificate states no group.
    if pool != KEEPERS { names.push(("group", pool.into())); }
    for (kind, name) in names {
        params
            .subject_alt_names
            .push(SanType::URI(Ia5String::try_from(format!(
                "urn:logkeeper:{kind}:{name}"
            ))?));
    }
    // A data-pool node states its access (B29): this fixture's node writes.
    let scope: &[(&str, &str)] = match pool {
        POOL => &[("scope", POOL), ("role", "writer")],
        KEEPERS => &[("role", "keeper"), ("zone", ZONE)],
        _ => &[],
    };
    for (kind, name) in scope {
        params
            .subject_alt_names
            .push(SanType::URI(Ia5String::try_from(format!(
                "urn:logkeeper:{kind}:{name}"
            ))?));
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
        "!UserList {{users: {{{USER}: {{incarnation: 00000000-0000-0000-0000-000000000001, password: !BCrypt {hash:?}}}}}, rules: [{{method: PASSWORD}}], grants: {{{USER}: {{\"*\": {{access: READ_WRITE, labels: {{all: true}}}}}}}}}}"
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
