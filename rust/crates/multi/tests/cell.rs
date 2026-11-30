//! Exercises the signed hosted cell through its node, installer, and Pgwire entry points.

use std::{path::{Path, PathBuf}, process::Stdio, sync::Arc, time::Duration};

use openssl::{
    asn1::Asn1Time, hash::MessageDigest, pkcs12::Pkcs12, pkey::PKey, rsa::Rsa,
    x509::{X509, X509NameBuilder, extension::SubjectAlternativeName},
};
use rtdb_directory::{Directory, MemberRole, MemoryDirectory};
use rtdb_multi::{admin, control::{self, ControlKey, Request, Response}, gateway};
use rtdb_stream_journal::{
    Journal, StreamJournal,
    testing::{Cluster, Options, genesis},
    text::{genesis_to_text, stream_to_text},
};
use serde_json::json;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
};
use tokio_postgres::{NoTls, SimpleQueryMessage};
use tokio_rustls::{TlsConnector, rustls::{ClientConfig, RootCertStore, pki_types::{CertificateDer, ServerName}}};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const PRINCIPAL: &str = "urn:logkeeper:client:hosted-cell-test";
const KEYSTORE_PASSWORD: &str = "native-cell-test";
const DATABASE: &str = "shop";

async fn binding(cluster: &Cluster, path: &Path) {
    cluster.credentials(PRINCIPAL).unwrap();
    let root = genesis(cluster, 23);
    let journal = StreamJournal::for_cluster(cluster, PRINCIPAL).unwrap();
    assert_eq!(journal.create(root.clone()).await.unwrap(), root.stream_id());
    std::fs::write(path, json!({
        "url": cluster.url(),
        "anchor": cluster.anchor_file(),
        "tls_dir": cluster.credentials_dir(PRINCIPAL),
        "root": stream_to_text(root.stream_id()),
        "root_genesis": genesis_to_text(&root),
    }).to_string()).unwrap();
}

fn tls_identity(path: &Path) -> CertificateDer<'static> {
    let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
    let mut name = X509NameBuilder::new().unwrap();
    name.append_entry_by_text("CN", "localhost").unwrap();
    let name = name.build();
    let mut certificate = X509::builder().unwrap();
    certificate.set_version(2).unwrap();
    let serial = openssl::bn::BigNum::from_u32(1).unwrap().to_asn1_integer().unwrap();
    certificate.set_serial_number(&serial).unwrap();
    certificate.set_subject_name(&name).unwrap();
    certificate.set_issuer_name(&name).unwrap();
    certificate.set_pubkey(&key).unwrap();
    certificate.set_not_before(&Asn1Time::days_from_now(0).unwrap()).unwrap();
    certificate.set_not_after(&Asn1Time::days_from_now(1).unwrap()).unwrap();
    let dns = SubjectAlternativeName::new().dns("localhost")
        .build(&certificate.x509v3_context(None, None)).unwrap();
    certificate.append_extension(dns).unwrap();
    certificate.sign(&key, MessageDigest::sha256()).unwrap();
    let certificate = certificate.build();
    let identity = Pkcs12::builder().name("localhost").pkey(&key).cert(&certificate)
        .build2(KEYSTORE_PASSWORD).unwrap();
    std::fs::write(path, identity.to_der().unwrap()).unwrap();
    CertificateDer::from(certificate.to_der().unwrap())
}

struct Environment {
    directory: String,
    objects: PathBuf,
    vault: PathBuf,
    control_binding: PathBuf,
    authority: String,
    cell: String,
}

impl Environment {
    fn process(&self, role: &str, config: &Path) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rtdb-multi"));
        command.kill_on_drop(true).stdout(Stdio::null())
            .arg(role)
            .arg("--config").arg(config)
            .arg("--directory").arg(&self.directory)
            .arg("--storage-root").arg(&self.objects)
            .env("RTDB_ACTIVATION_JOURNAL", &self.control_binding)
            .env("RTDB_ACTIVATION_AUTHORITY_ID", &self.authority)
            .env("RTDB_ACTIVATION_CELL_ID", &self.cell)
            .env("RTDB_V1_CHECKPOINT_KEY_VAULT", &self.vault);
        command
    }
}

async fn install(
    address: std::net::SocketAddr, certificate: CertificateDer<'static>, token: &str, authority: Uuid,
) {
    let mut trust = RootCertStore::empty();
    trust.add(certificate).unwrap();
    let tls = TlsConnector::from(Arc::new(ClientConfig::builder()
        .with_root_certificates(trust).with_no_client_auth()));
    let socket = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(socket) = TcpStream::connect(address).await { break socket; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();
    let mut socket = BufReader::new(tls.connect(ServerName::try_from("localhost").unwrap(), socket).await.unwrap());
    let mut request = json!({
        "operation": "install", "token": token, "name": DATABASE, "authority": authority, "incarnation": 1,
    }).to_string();
    request.push('\n');
    socket.get_mut().write_all(request.as_bytes()).await.unwrap();
    let mut reply = String::new();
    tokio::time::timeout(Duration::from_secs(20), socket.read_line(&mut reply)).await.unwrap().unwrap();
    assert_eq!(serde_json::from_str::<serde_json::Value>(&reply).unwrap(), json!({
        "outcome": "installed", "name": DATABASE, "authority": authority,
    }));
}

fn nodes(environment: &Environment, node_config: &Path, root: &Path) -> Vec<Child> {
    (0..2).map(|index| {
        environment.process("node", node_config)
            .arg("--cache").arg(root.join(format!("cache-{index}")))
            .arg("--zone").arg(format!("fixture-{index}"))
            .spawn().unwrap()
    }).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_writer_handoff_replays_a_checkpoint_and_keeps_writing() {
    let root = tempfile::tempdir().unwrap();
    let directory = MemoryDirectory::new();
    let stop = CancellationToken::new();
    let _stop = stop.clone().drop_guard();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let directory_address = listener.local_addr().unwrap().to_string();
    let directory_task = tokio::spawn(rtdb_directory::serve(listener, directory.clone(), stop.clone()));

    let mut application = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
    let mut activation = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
    let application_binding = root.path().join("application.json");
    let control_binding = root.path().join("control.json");
    binding(&application, &application_binding).await;
    binding(&activation, &control_binding).await;
    let vault = root.path().join("vault");
    rtdb_crypt::FileKms::create_directory(&vault).unwrap();
    let environment = Environment {
        directory: directory_address,
        objects: root.path().join("objects"),
        vault,
        control_binding,
        authority: Uuid::new_v4().to_string(),
        cell: Uuid::new_v4().to_string(),
    };

    let application_config = format!("journal: {:?}\nauthn: !SingleRootUser\n  password: cell-test\n", application_binding);
    let node_config = root.path().join("node.yaml");
    std::fs::write(&node_config, format!("{application_config}server:\n  port: 0\n")).unwrap();
    let mut nodes = nodes(&environment, &node_config, root.path());
    let members = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let members: Vec<_> = directory.members().await.unwrap().into_iter()
                .filter(|member| member.role == MemberRole::Node).collect();
            if members.len() == 2 { break members; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.unwrap();

    let keystore = root.path().join("tls.p12");
    let certificate = tls_identity(&keystore);
    let gateway_config = root.path().join("gateway.yaml");
    std::fs::write(&gateway_config, format!(
        "{application_config}server:\n  port: 0\n  ssl:\n    keyStore: {:?}\n    keyStorePassword: {KEYSTORE_PASSWORD}\n",
        keystore,
    )).unwrap();
    let install_address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let token = "ab".repeat(32);
    let token_file = root.path().join("install-token");
    std::fs::write(&token_file, &token).unwrap();
    let mut installer = environment.process("gateway", &gateway_config)
        .args(["--listen", "127.0.0.1:0", "--install-listen", &install_address.to_string()])
        .arg("--install-token-file").arg(token_file)
        .args(["--install-org", "acme"])
        .spawn().unwrap();
    let authority = Uuid::new_v4();
    install(install_address, certificate, &token, authority).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pgwire = listener.local_addr().unwrap();
    let gateway_task = tokio::spawn(gateway::serve(listener, directory.clone(), Default::default(), stop.clone()));
    let (client, connection) = tokio_postgres::connect(&format!(
        "host={} port={} user=xtdb password=cell-test dbname={DATABASE}", pgwire.ip(), pgwire.port(),
    ), NoTls).await.unwrap();
    let connection = tokio::spawn(connection);
    client.batch_execute("INSERT INTO items (_id, label) VALUES (1, 'checkpoint')").await.unwrap();

    let placed = directory.deployment_by_name(DATABASE).await.unwrap().unwrap();
    assert_eq!(placed.id, authority.to_string());
    let source = placed.holder.unwrap();
    let source_control = members.iter().find(|member| member.id == source).unwrap().control_address.as_ref().unwrap();
    let response = control::call(source_control, &Request::MaintainApplication {
        name: DATABASE.into(), parked: None,
    }, Duration::from_secs(30), &ControlKey::default()).await.unwrap();
    assert!(matches!(response, Response::ApplicationMaintained { manifest: Some(_) }), "{response:?}");

    client.batch_execute("INSERT INTO items (_id, label) VALUES (2, 'suffix')").await.unwrap();
    let destination = &members.iter().find(|member| member.id != source).unwrap().id;
    admin::move_deployment(directory.as_ref(), DATABASE, destination, &ControlKey::default()).await.unwrap();
    let moved = directory.deployment_by_name(DATABASE).await.unwrap().unwrap();
    assert_eq!(moved.holder.as_ref(), Some(destination));
    assert!(moved.epoch > placed.epoch);
    client.batch_execute("INSERT INTO items (_id, label) VALUES (3, 'successor')").await.unwrap();
    let labels: Vec<_> = client.simple_query("SELECT label FROM items ORDER BY _id").await.unwrap().into_iter()
        .filter_map(|reply| match reply {
            SimpleQueryMessage::Row(row) => Some(row.get(0).unwrap().to_owned()),
            _ => None,
        }).collect();
    assert_eq!(labels, ["checkpoint", "suffix", "successor"]);

    drop(client);
    connection.await.unwrap().unwrap();
    installer.kill().await.unwrap();
    for node in &mut nodes { node.kill().await.unwrap(); }
    stop.cancel();
    gateway_task.await.unwrap().unwrap();
    directory_task.await.unwrap().unwrap();
    application.shutdown().await.unwrap();
    activation.shutdown().await.unwrap();
}
