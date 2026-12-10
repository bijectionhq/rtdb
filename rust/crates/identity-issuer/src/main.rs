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
//! - `RTDB_ISSUER_ACCOUNT`: the account whose task roles may obtain certificates;
//! - `RTDB_ISSUER_MEMBERS`: optional comma-separated member account ids;
//! - `RTDB_ISSUER_CELL`: the cell this instance serves;
//! - `RTDB_ISSUER_CA_ARN`: the cell's private CA.
//! - `RTDB_ISSUER_SUBJECT_CODEC`: `rtdb` by default, or `logkeeper` for a cell backed by Logkeeper.
//! - `RTDB_ISSUER_CLIENT_DOMAIN`: optional, the domain the cell's pools serve clients under. Every certificate of a
//!   data pool `p` then also names `p.<domain>`, which its nodes present to clients; the control pool's names none.
//!
//! It keeps no state between invocations and reads no database fact.

use std::{process::ExitCode, time::SystemTime};

use rtdb_identity::{PoolAddress, issuance::Issuance};
use rtdb_identity_aws::{PrivateCa, issuance::{AwsAttestation, handle}};

const RUNTIME_API_VERSION: &str = "2018-06-01";
const REQUEST_ID: &str = "lambda-runtime-aws-request-id";

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let Ok(api) = std::env::var("AWS_LAMBDA_RUNTIME_API") else {
        eprintln!("AWS_LAMBDA_RUNTIME_API is not set: this binary runs only inside AWS Lambda");
        return ExitCode::FAILURE;
    };
    let runtime = format!("http://{api}/{RUNTIME_API_VERSION}/runtime");
    let http = reqwest::Client::new();
    let (issuance, ca) = match configure().await {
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
        let next = match http.get(format!("{runtime}/invocation/next")).send().await {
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
        let event = match next.bytes().await.map(|body| serde_json::from_slice::<serde_json::Value>(&body)) {
            Ok(Ok(event)) => event,
            _ => {
                let _ = http
                    .post(format!("{runtime}/invocation/{id}/error"))
                    .json(&serde_json::json!({ "errorType": "Event", "errorMessage": "The event is not JSON" }))
                    .send()
                    .await;
                continue;
            }
        };
        // Refusals are function URL responses (403 or 503), not invocation errors.
        let response = handle(&issuance, &ca, &event, SystemTime::now()).await;
        if let Err(error) = http
            .post(format!("{runtime}/invocation/{id}/response"))
            .json(&response)
            .send()
            .await
        {
            eprintln!("Could not post the response for {id}: {error}");
        }
    }
}

async fn configure() -> Result<(Issuance<AwsAttestation>, PrivateCa), String> {
    let variable = |name: &str| std::env::var(name).map_err(|_| format!("{name} is not set"));
    let account = variable("RTDB_ISSUER_ACCOUNT")?;
    let cell = variable("RTDB_ISSUER_CELL")?;
    let authority = variable("RTDB_ISSUER_CA_ARN")?;
    if account.len() != 12 || !account.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err("RTDB_ISSUER_ACCOUNT is not an AWS account id".into());
    }
    let members = match std::env::var("RTDB_ISSUER_MEMBERS") {
        Ok(raw) if raw.is_empty() => Default::default(),
        Ok(raw) => raw.split(',').map(|member| {
            if member == account || member.len() != 12 || !member.bytes().all(|byte| byte.is_ascii_digit()) {
                Err("RTDB_ISSUER_MEMBERS must contain twelve-digit accounts distinct from home".to_owned())
            } else {
                Ok(member.to_owned())
            }
        }).collect::<Result<std::collections::BTreeSet<_>, _>>()?,
        Err(std::env::VarError::NotPresent) => Default::default(),
        Err(std::env::VarError::NotUnicode(_)) => return Err("RTDB_ISSUER_MEMBERS is malformed".into()),
    };
    if PoolAddress::control(&cell).is_err() {
        return Err("RTDB_ISSUER_CELL is not a cell name".into());
    }
    use rtdb_identity::{SubjectCodec, UrnSubjectCodec};
    use rtdb_identity::subject::logkeeper::{KEEPERS_POOL, LogkeeperSubjectCodec};
    use std::{env::VarError, sync::Arc};

    let network = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
    let memory = rtdb_budget::memory::MemoryBudget::new(2 << 20);
    let http = rtdb_outbound::AwsHttpClient::from_environment(network, memory).map_err(|error| error.to_string())?;
    let config = aws_config::defaults(aws_config::BehaviorVersion::latest()).http_client(http).load().await;

    let (codec, reserved_pool): (Arc<dyn SubjectCodec>, _) = match std::env::var("RTDB_ISSUER_SUBJECT_CODEC").as_deref() {
        Ok("rtdb") | Err(VarError::NotPresent) => (Arc::new(UrnSubjectCodec::rtdb()), None),
        Ok("logkeeper") => (Arc::new(LogkeeperSubjectCodec), Some(KEEPERS_POOL)),
        _ => return Err("RTDB_ISSUER_SUBJECT_CODEC must be rtdb or logkeeper".into()),
    };
    let clients = match std::env::var("RTDB_ISSUER_CLIENT_DOMAIN") {
        Ok(domain) => Some(rtdb_identity::ClientDomain::new(domain).map_err(|error| format!("RTDB_ISSUER_CLIENT_DOMAIN: {error}"))?),
        Err(VarError::NotPresent) => None,
        Err(VarError::NotUnicode(_)) => return Err("RTDB_ISSUER_CLIENT_DOMAIN is not a DNS domain".into()),
    };
    let ca = PrivateCa::new(aws_sdk_acmpca::Client::new(&config), authority, codec, clients);
    Ok((Issuance::new(AwsAttestation::new(account, members, cell, reserved_pool)), ca))
}
