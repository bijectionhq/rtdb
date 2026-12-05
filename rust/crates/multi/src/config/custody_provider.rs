use std::sync::Arc;

use rtdb_cell::custody_provider;
use rtdb_cell::custody_retirement::OriginalWriterPoint;
use rtdb_format::config::{Yaml, YamlFields};
use rtdb_auth::Secret;
use rtdb_session::custody::release::CustodyProviderInstallation;
use rtdb_fold_persisted::custody_release::CustodyCarrierAuthority;
use {rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TableRef}, timestamp::Timestamp}, rtdb_budget::memory::MemoryBudget};
use url::Url;

#[derive(Clone, Debug)]
pub struct Settings {
    pub database: String,
    pub owner: Option<String>,
    endpoint: Url,
    ca_certificate: Option<String>,
    bearer: Secret,
    public_key: [u8; 32],
    authority: CustodyCarrierAuthority,
    writer: OriginalWriterPoint,
}

pub(crate) fn read_settings(value: Yaml) -> Result<Settings> {
    let mut fields = YamlFields::new(value, "flightSql.custodyProviders")?;
    let database = fields.required_string("database")?;
    let owner = fields.string("owner")?;
    if database.is_empty() || owner.as_deref().is_some_and(str::is_empty) {
        return Err(invalid());
    }
    let endpoint = Url::parse(&fields.required_string("endpoint")?).map_err(|_| invalid())?;
    if endpoint.scheme() != "https"
        || endpoint.host_str().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return Err(invalid());
    }
    let bearer = fields.required_string("bearerToken")?;
    if !(16..=2048).contains(&bearer.len()) || !bearer.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(invalid());
    }
    let writer_table = fields.required_string("writerTable")?;
    let (schema, table) = writer_table
        .split_once('.')
        .filter(|(schema, table)| !schema.is_empty() && !table.is_empty() && !table.contains('.'))
        .ok_or_else(invalid)?;
    let writer_id = fields.required_string("writerId")?;
    if writer_id.is_empty() {
        return Err(invalid());
    }
    let writer = OriginalWriterPoint {
        table: TableRef::new(schema, table),
        id: EntityId::String(writer_id),
        valid_at: Timestamp(
            fields
                .required_string("writerValidAtMicros")?
                .parse()
                .map_err(|_| invalid())?,
        ),
    };
    let authority = CustodyCarrierAuthority {
        database_id: fixed_hex(&fields.required_string("database_id")?)?,
        source_history: fixed_hex(&fields.required_string("sourceHistory")?)?,
        installation: fixed_hex(&fields.required_string("installation")?)?,
        registry: fixed_hex(&fields.required_string("registry")?)?,
        original_writer: fixed_hex(&fields.required_string("originalWriter")?)?,
    };
    let public_key = fixed_hex(&fields.required_string("providerPublicKey")?)?;
    let ca_certificate = fields.nullable_string("caCertificate")?;
    fields.finish()?;
    if authority.database_id == [0; 16]
        || authority.installation == [0; 16]
        || authority.source_history == [0; 32]
        || authority.registry == [0; 32]
        || authority.original_writer == [0; 32]
        || public_key == [0; 32]
    {
        return Err(invalid());
    }
    Ok(Settings {
        database,
        owner,
        endpoint,
        ca_certificate,
        bearer: Secret::new(bearer),
        public_key,
        authority,
        writer,
    })
}

fn invalid() -> Anomaly {
    Anomaly::incorrect(
        "rtdb/custody-provider-configuration",
        "Invalid original custody provider configuration",
    )
}
fn decode_hex(text: &str) -> Option<Vec<u8>> {
    fn digit(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            _ => None,
        }
    }
    if text.len() % 2 != 0 {
        return None;
    }
    text.as_bytes()
        .chunks_exact(2)
        .map(|chunk| Some((digit(chunk[0])? << 4) | digit(chunk[1])?))
        .collect()
}
fn fixed_hex<const N: usize>(text: &str) -> Result<[u8; N]> {
    if text.len() != 2 * N {
        return Err(invalid());
    }
    decode_hex(text)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(invalid)
}

impl Settings {
    pub(crate) fn installation(&self, memory: Arc<MemoryBudget>) -> Result<CustodyProviderInstallation> {
        let observations = custody_provider::open(
            self.endpoint.clone(), self.ca_certificate.as_deref(), self.bearer.expose(), self.public_key,
            self.authority, memory,
        )?;
        Ok(CustodyProviderInstallation { authority: self.authority, writer: self.writer.clone(), observations })
    }
}
