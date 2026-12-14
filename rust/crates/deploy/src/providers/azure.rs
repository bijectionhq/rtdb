use std::{sync::Arc, time::Duration};

use rtdb_azure::{AzureConfig, credential_port::AzureCredentialPort};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cloud_identity::{
    AzureManagedIdentitySource, AzureTokenFileSource, AzureWorkloadFederationSource,
    errors::AZURE_CREDENTIALS,
};
use rtdb_effects::Effects;
use rtdb_identity::network::{AzureCredentialEndpoint, AzureStorage, AzureStoragePorts, bind};
use rtdb_net::{Network, TcpNetwork};
use rtdb_outbound::{HttpClient, Infrastructure, TrustAnchors};
use rtdb_value::error::{Anomaly, Result};

use crate::deployment::{AzureCredentials, AzureObjects};
use crate::secret::Environment;

pub(super) fn bind_storage(
    declaration: &AzureObjects,
    config: &AzureConfig,
    effects: &Effects,
) -> Result<(HttpClient<Infrastructure>, Arc<dyn AzureCredentialPort>)> {
    let credentials = declaration.credentials.as_ref()
        .ok_or_else(|| invalid("Azure Blob Storage requires a configured credential source"))?;
    let credential_endpoint = match credentials {
        AzureCredentials::ManagedIdentity { ca_certificate, .. } => Some(managed_endpoint(ca_certificate.as_deref(), &declaration.environment)?),
        AzureCredentials::WorkloadIdentity { authority, tenant_id, ca_certificate, .. } => {
            Some(AzureCredentialEndpoint::Workload {
                authority: authority.clone(),
                tenant: tenant_id.clone(),
                anchors: TrustAnchors::from_pem(ca_certificate.as_bytes())?,
            })
        }
        AzureCredentials::TokenFile { .. } => None,
    };
    let network: Arc<dyn Network> = Arc::new(TcpNetwork::new(Arc::clone(effects.monotonic())));
    let memory = MemoryBudget::new(1 << 30);
    let object_anchors = declaration.ca_certificate.as_ref()
        .map(|pem| TrustAnchors::from_pem(pem.as_bytes())).transpose()?;
    let AzureStoragePorts { objects, credential } = bind(
        AzureStorage { object_origin: config.endpoint()?.to_string(), object_anchors, credential_endpoint },
        &network,
        &memory,
    )?;
    let wall = Arc::clone(effects.wall());
    let bound = || credential.ok_or_else(|| invalid("Azure credential source requires its bound transport"));
    let source: Arc<dyn AzureCredentialPort> = match credentials {
        AzureCredentials::ManagedIdentity { user_managed_identity_client_id, .. } => {
            Arc::new(AzureManagedIdentitySource::new(user_managed_identity_client_id.clone(), bound()?, wall)?)
        }
        AzureCredentials::WorkloadIdentity { authority, tenant_id, client_id, token_file, .. } => {
            Arc::new(AzureWorkloadFederationSource::new(
                tenant_id.clone(), client_id.clone(), token_file.clone(), authority.clone(), bound()?, wall,
            )?)
        }
        AzureCredentials::TokenFile { path } => Arc::new(AzureTokenFileSource::new(
            path.clone(), wall, Duration::from_secs(30),
        )),
    };
    Ok((objects, source))
}

fn managed_endpoint(pem: Option<&str>, environment: &Environment) -> Result<AzureCredentialEndpoint> {
    if ["IDENTITY_SERVER_THUMBPRINT", "IMDS_ENDPOINT", "MSI_ENDPOINT", "MSI_SECRET"].into_iter()
        .any(|name| environment.get(name).is_some())
    {
        return Err(invalid("The platform Azure managed identity source is unsupported"));
    }
    let has_header = environment.get("IDENTITY_HEADER").is_some_and(|value| !value.is_empty());
    match (environment.get("IDENTITY_ENDPOINT"), has_header, pem) {
        (None, false, None) => Ok(AzureCredentialEndpoint::VirtualMachine),
        (Some(endpoint), true, pem) => {
            let url = endpoint.to_owned();
            let anchors = pem.map(|pem| TrustAnchors::from_pem(pem.as_bytes())).transpose()?;
            Ok(AzureCredentialEndpoint::AppService { url, anchors })
        }
        _ => Err(invalid("Incomplete Azure managed identity endpoint configuration")),
    }
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(AZURE_CREDENTIALS, message)
}
