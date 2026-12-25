//! The cell's issuance function (SPEC P6, OD-SP13) as an AWS Lambda custom
//! runtime. All issuance logic is `rtdb_identity::issuance::Issuance`; this
//! binary is the Lambda Runtime API loop around it.
//!
//! The function sits behind a function URL with `AWS_IAM` auth, so Lambda
//! authenticates the SigV4 request and puts the caller's assumed-role ARN in
//! `requestContext.authorizer.iam.userArn`. The AWS attestation adapter maps that ARN
//! to `{cell, pool}` (`rtdb.<cell>.<pool>.node` or `.worker` names a member of `<pool>`,
//! `rtdb.<cell>.<pool>.follower` a read follower of `<pool>`, whose certificate alone names its role, and
//! `rtdb.<cell>.control` the control pool; no pool may be named `control` or `keepers`), takes the node id from the ECS task id, checks the
//! CSR, and has the cell's AWS Private CA sign it for `T_cert` (24 h). The
//! request and response bodies are `issuance::{Request, Response}`, which
//! `rtdb_identity_aws::FunctionUrlPort` (`--identity-url`) speaks.
//!
//! Configuration, from the environment:
//! - `RTDB_ISSUER_ACCOUNT`: the home account;
//! - `RTDB_ISSUER_REGISTERS_BUCKET`: the home bucket holding Control's cell account and pool-domain records;
//! - `RTDB_ISSUER_CELL`: the cell this instance serves;
//! - `RTDB_ISSUER_STORAGE_DOMAIN`: the storage domain of this deployment. A data-pool binding must agree.
//! - `RTDB_ISSUER_CA_ARN`: the cell's private CA.
//! - `RTDB_ISSUER_KEEPER_ROLE` and `RTDB_ISSUER_EC2_ENDPOINT`: the keeper's home-account EC2 instance role and
//!   the pinned regional EC2 endpoint from which to attest its placement.
//! - `RTDB_AWS_CREDENTIALS`, `RTDB_AWS_HTTPS_ORIGINS` and `RTDB_AWS_HTTPS_CA_PEM`: the function's bound AWS uses
//!   (`rtdb_identity_aws::network`); the function selects `supplied`, the Lambda runtime's role session.
//! - `RTDB_ISSUER_CLIENT_DOMAIN`: optional, the domain the cell's pools serve clients under. Every certificate of a
//!   data pool `p` then names `p.<domain>`, and the ingress certificate names `*.<domain>`.
//!   The control pool carries no DNS SAN.
//!
//! Each issuance reads current membership for a member-account caller and the create-only binding for a data pool.
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use std::{process::ExitCode, sync::Arc, time::Duration};

use logkeeper_contract::effects::WallClock;

use rtdb_identity::{PoolAddress, issuance::Issuance};
use rtdb_domain::cell_account::AccountId;
use rtdb_identity_aws::{
    PrivateCa, accounts::S3CellAccounts, ec2::Ec2KeeperPlacement, issuance::{AwsAttestation, handle},
    network::{Aws, AwsService, AwsSettings}, registers::S3IssuerRegisters,
};
use rtdb_domain::names::DomainName;

mod pool_domains;

const RUNTIME_API_VERSION: &str = "2018-06-01";
const REQUEST_ID: &str = "lambda-runtime-aws-request-id";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);
const INVOCATION_POLL_TIMEOUT: Duration = Duration::from_secs(300);

fn runtime_client() -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(RESPONSE_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    rtdb_effects::panics::withhold_panic_values();
    // The function holds the session credentials of the role that asks the cell's CA for certificates (X-6).
    if let Err(error) = rtdb_effects::core_dumps::disable() {
        eprintln!("Could not turn off core dumps: {error}");
        return ExitCode::FAILURE;
    }
    let Ok(api) = std::env::var("AWS_LAMBDA_RUNTIME_API") else {
        eprintln!("AWS_LAMBDA_RUNTIME_API is not set: this binary runs only inside AWS Lambda");
        return ExitCode::FAILURE;
    };
    let runtime = format!("http://{api}/{RUNTIME_API_VERSION}/runtime");
    let http = match runtime_client() {
        Ok(http) => http,
        Err(error) => {
            eprintln!("Could not configure the Lambda runtime API client: {error}");
            return ExitCode::FAILURE;
        }
    };
    let wall = rtdb_effects::system::wall();
    let (issuance, ca) = match configure(Arc::clone(&wall)).await {
        Ok(configured) => configured,
        Err(message) => {
            eprintln!("{message}");
            let _ = http
                .post(format!("{runtime}/init/error"))
                .json(&serde_json::json!({ "errorType": "Configuration", "errorMessage": message }))
                .send()
                .await;
            return ExitCode::FAILURE;
        }
    };
    loop {
        let next = match http.get(format!("{runtime}/invocation/next"))
            .timeout(INVOCATION_POLL_TIMEOUT)
            .send().await.and_then(reqwest::Response::error_for_status)
        {
            Ok(next) => next,
            Err(error) => {
                eprintln!("The Lambda runtime API is unreachable: {error}");
                return ExitCode::FAILURE;
            }
        };
        let Some(id) = next
            .headers()
            .get(REQUEST_ID)
            .and_then(|id| id.to_str().ok())
            .map(str::to_owned)
        else {
            eprintln!("The Lambda runtime API sent an invocation without a request id");
            return ExitCode::FAILURE;
        };
        let event = match tokio::time::timeout(RESPONSE_TIMEOUT, next.bytes()).await {
            Ok(Ok(body)) => serde_json::from_slice::<serde_json::Value>(&body).ok(),
            _ => None,
        };
        let Some(event) = event else {
            let _ = http
                .post(format!("{runtime}/invocation/{id}/error"))
                .json(&serde_json::json!({ "errorType": "Event", "errorMessage": "The event could not be read as JSON" }))
                .send()
                .await;
            continue;
        };
        // Refusals are function URL responses (403 or 503), not invocation errors.
        let response = handle(&issuance, &ca, &event, wall.now()).await;
        if let Err(error) = http
            .post(format!("{runtime}/invocation/{id}/response"))
            .json(&response)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
        {
            eprintln!("Could not post the response for {id}: {error}");
        }
    }
}

fn env_presence(value: &Result<String, std::env::VarError>) -> rtdb_identity_issuer::issuer_step::EnvPresence {
    use rtdb_identity_issuer::issuer_step::EnvPresence;
    match value {
        Ok(text) => EnvPresence::Present { empty: text.is_empty() },
        Err(std::env::VarError::NotPresent) => EnvPresence::Missing,
        Err(std::env::VarError::NotUnicode(_)) => EnvPresence::Invalid,
    }
}

fn env_optional(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent | std::env::VarError::NotUnicode(_)) => None,
    }
}

fn configure_client_domain() -> Result<Option<rtdb_identity::ClientDomain>, String> {
    use rtdb_identity_issuer::issuer_step::{ClientDomainChoice, client_domain_choice};
    let raw = std::env::var("RTDB_ISSUER_CLIENT_DOMAIN");
    match client_domain_choice(env_presence(&raw)) {
        ClientDomainChoice::UseValue => {
            let domain = raw.map_err(|_| "RTDB_ISSUER_CLIENT_DOMAIN is not a DNS domain".to_owned())?;
            rtdb_identity::ClientDomain::new(domain)
                .map(Some)
                .map_err(|error| format!("RTDB_ISSUER_CLIENT_DOMAIN: {error}"))
        }
        ClientDomainChoice::Absent => Ok(None),
        ClientDomainChoice::RejectInvalid => Err("RTDB_ISSUER_CLIENT_DOMAIN is not a DNS domain".into()),
    }
}

fn configure_keepers(
    aws: &Aws,
    region: &str,
    account: AccountId,
    wall: Arc<dyn WallClock>,
    attestation: AwsAttestation,
) -> Result<AwsAttestation, String> {
    use rtdb_identity_issuer::issuer_step::{KeepersConfigChoice, keepers_config_choice};
    let role = std::env::var("RTDB_ISSUER_KEEPER_ROLE");
    let endpoint = std::env::var("RTDB_ISSUER_EC2_ENDPOINT");
    match keepers_config_choice(env_presence(&role), env_presence(&endpoint)) {
        KeepersConfigChoice::Enabled => {
            let role = role.map_err(|_| "RTDB_ISSUER_KEEPER_ROLE is not set".to_owned())?;
            let endpoint = endpoint.map_err(|_| "RTDB_ISSUER_EC2_ENDPOINT is not set".to_owned())?;
            let ec2 = aws.scope(AwsService::Ec2, region).map_err(|error| error.to_string())?;
            let placement = Ec2KeeperPlacement::new(
                ec2.http().infrastructure_client(), ec2.credentials().clone(),
                region.to_owned(), account, endpoint, wall,
            );
            Ok(attestation.with_keepers(role, region.to_owned(), Arc::new(placement)))
        }
        KeepersConfigChoice::Disabled => Ok(attestation),
        KeepersConfigChoice::RejectPartial => {
            Err("Set both RTDB_ISSUER_KEEPER_ROLE and RTDB_ISSUER_EC2_ENDPOINT to admit keepers".into())
        }
    }
}

async fn configure(wall: Arc<dyn WallClock>) -> Result<(Issuance<AwsAttestation>, PrivateCa), String> {
    let variable = |name: &str| std::env::var(name).map_err(|_| format!("{name} is not set"));
    let account = AccountId::parse(&variable("RTDB_ISSUER_ACCOUNT")?).map_err(|error| error.to_string())?;
    let bucket = variable("RTDB_ISSUER_REGISTERS_BUCKET")?;
    let cell = variable("RTDB_ISSUER_CELL")?;
    let authority = variable("RTDB_ISSUER_CA_ARN")?;
    let domain = DomainName::try_from(variable("RTDB_ISSUER_STORAGE_DOMAIN")?)
        .map_err(|error| format!("RTDB_ISSUER_STORAGE_DOMAIN: {error}"))?;
    if !rtdb_identity_issuer::issuer_step::cell_name_valid(PoolAddress::control(&cell).is_ok()) {
        return Err("RTDB_ISSUER_CELL is not a cell name".into());
    }
    let network: Arc<dyn rtdb_net::Network> = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
    let memory = rtdb_budget::memory::MemoryBudget::new(2 << 20);
    let settings = AwsSettings::decode(env_optional).map_err(|error| error.to_string())?;
    let aws = Aws::bind(&settings, network, memory).await.map_err(|error| error.to_string())?;
    let region = aws.region().map_err(|error| error.to_string())?.to_owned();
    let config = |service| aws.sdk_config(service, &region).map_err(|error| error.to_string());
    let codec = Arc::new(rtdb_identity::UrnSubjectCodec::logkeeper());
    let clients = configure_client_domain()?;
    let registers = Arc::new(S3IssuerRegisters::new(
        aws_sdk_s3::Client::new(&config(AwsService::S3 { bucket: &bucket })?), bucket.clone(), account.clone(),
    ));
    let members = Arc::new(S3CellAccounts::new(Arc::clone(&registers), cell.clone()));
    let bindings = Arc::new(pool_domains::S3PoolDomains(registers));
    let ca = PrivateCa::new(aws_sdk_acmpca::Client::new(&config(AwsService::AcmPca)?), authority, codec, clients, domain, bindings);
    let attestation = configure_keepers(&aws, &region, account.clone(), wall, AwsAttestation::new(account, members, cell))?;
    Ok((Issuance::new(attestation), ca))
}
