//! Flight SQL query tickets sealed via `rtdb_session::portable::Sealed<T>` under
//! the pool-scoped `SessionStateKeyring` (Pass N §3.4, I09-16).
//!
//! Run tickets are unbound and redeemed under the redeemer's principal and live access check;
//! inspection and transaction tickets are session-bound; binding is structural in the ticket variant.
//! Replaces XTDB JSON tickets, the `params` placeholder, and `XTDB_BASE64`.

use std::collections::{BTreeMap, BTreeSet};
use std::{mem::size_of, sync::Arc};

use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_session::{connection::CallerOwner, session::QueryBasis};
use rtdb_session::portable::{PortableBinding, Sealed, SessionStateKeyring};
use rtdb_value::{coord::Cut as LogCut, error::{Anomaly, Code, IncorrectKind, Kind}, instant_text::Instant, position::TimeBasis, timestamp::Timestamp};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tonic::Status;

use rtdb_wire::grpc::anomaly as status;
use rtdb_grpc::arrow as wire;

const INVALID_TICKET_CODE: Code = Code::new(
    "rtdb.flight-sql/invalid-ticket",
    Kind::Incorrect(IncorrectKind::Invalid),
);

/// A Flight SQL query ticket.
/// `Run` tickets are unbound across sessions/nodes in the pool. `Inspect` and `Transaction` tickets are session-bound.
pub(crate) enum Ticket {
    Run(QueryRun),
    Inspect(Inspection),
    Transaction(TransactionQuery),
    Empty,
}

/// A statement query and the read basis it was described at.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct QueryRun {
    pub database: String,
    pub sql: String,
    pub search_path: Vec<String>,
    pub basis: TicketBasis,
    pub params: Option<Bytes>,
}

/// A control inspection such as `SHOW`, bound to the session that described it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Inspection {
    pub database: String,
    pub transaction: Option<Bytes>,
    pub sql: String,
    pub search_path: Vec<String>,
}

/// A query over the issuing transaction's live read basis and staged writes.
#[derive(Serialize, Deserialize)]
pub(crate) struct TransactionQuery {
    pub transaction: Bytes,
    pub sql: String,
    pub search_path: Vec<String>,
    pub params: Option<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TicketBasis {
    pub current_time: Instant,
    pub timezone: String,
    pub snapshot_time: Option<Timestamp>,
    pub cut: Cut,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Cut {
    Snapshot(String),
    Visible(BTreeMap<String, Option<Instant>>),
    Exact(LogCut),
}

impl TicketBasis {
    pub fn exact_cut(&self) -> Option<LogCut> {
        match self.cut {
            Cut::Exact(cut) => Some(cut),
            _ => None,
        }
    }

    /// `databases` are those the node now holds, so that one attached after the cut was captured stays empty.
    pub fn query_basis<C>(&self, databases: BTreeSet<String>) -> QueryBasis<C> {
        let (snapshot, resume_token) = match &self.cut {
            Cut::Snapshot(token) => (TimeBasis::default(), Some(token.clone())),
            Cut::Exact(_) => (TimeBasis::default(), None),
            Cut::Visible(visible) => (
                TimeBasis {
                    databases: databases
                        .into_iter()
                        .chain(visible.keys().cloned())
                        .map(|name| {
                            let time = visible
                                .get(&name)
                                .copied()
                                .flatten()
                                .unwrap_or_else(|| Instant::from(Timestamp::MIN));
                            (name, vec![Some(time)])
                        })
                        .collect(),
                },
                None,
            ),
        };
        QueryBasis {
            snapshot,
            capture: None,
            resume_token,
            has_await_floor: false,
            snapshot_time: self.snapshot_time,
            current_time: self.current_time,
            timezone: self.timezone.clone(),
        }
    }
}

/// Sealing context for encoding and decoding Flight SQL tickets under `SessionStateKeyring`.
pub(crate) struct Binding<'a> {
    pub keyring: &'a SessionStateKeyring,
    pub session: &'a str,
    pub owner: CallerOwner,
}

impl Binding<'_> {
    fn session_binding(&self, purpose: &'static str) -> PortableBinding {
        let owner_tag = match self.owner {
            CallerOwner::Anonymous => format!("anon:{}", self.session),
            CallerOwner::Authenticated(id) => format!("auth:{id}:{}", self.session),
        };
        PortableBinding::new(purpose).for_principal(owner_tag)
    }

    fn run_binding() -> PortableBinding {
        PortableBinding::new("flight-ticket-run")
    }

    fn empty_binding() -> PortableBinding {
        PortableBinding::new("flight-ticket-empty")
    }
}

const TAG_EMPTY: u8 = 0;
const TAG_RUN: u8 = 1;
const TAG_INSPECT: u8 = 2;
const TAG_TRANSACTION: u8 = 3;

#[derive(Serialize, Deserialize)]
struct EmptyPayload;

impl Ticket {
    pub fn empty(keyring: &SessionStateKeyring, memory: &Arc<MemoryBudget>) -> Result<Bytes, Status> {
        let sealed = Sealed::seal(&EmptyPayload, keyring, &Binding::empty_binding(), None).map_err(status)?;
        let mut out = Vec::with_capacity(1 + sealed.as_bytes().len());
        out.push(TAG_EMPTY);
        out.extend_from_slice(sealed.as_bytes());
        let charge = memory.reserve(wire::add(out.capacity(), 64)?).map_err(status)?;
        Ok(wire::retain(out, charge))
    }

    /// Bounds ticket fields excluding independently charged parameter IPC.
    pub fn fields_bound(&self) -> Result<usize, Status> {
        let text = |length: usize| wire::add(wire::mul(length, 2)?, 16);
        let strings = |values: &[String]| values.iter().try_fold(8usize, |bytes, value| wire::add(bytes, text(value.len())?));
        let body = match self {
            Self::Empty => 0,
            Self::Inspect(inspection) => [
                text(inspection.database.len())?,
                text(inspection.sql.len())?,
                strings(&inspection.search_path)?,
                inspection.transaction.as_ref().map_or(0, Bytes::len),
            ]
            .into_iter()
            .try_fold(0usize, wire::add)?,
            Self::Transaction(query) => [
                text(query.sql.len())?,
                strings(&query.search_path)?,
                query.transaction.len(),
            ]
            .into_iter()
            .try_fold(0usize, wire::add)?,
            Self::Run(run) => {
                let cut = match &run.basis.cut {
                    Cut::Snapshot(token) => text(token.len())?,
                    Cut::Exact(_) => size_of::<LogCut>(),
                    Cut::Visible(databases) => databases
                        .keys()
                        .try_fold(0usize, |bytes, name| wire::add(bytes, wire::add(name.len(), 32)?))?,
                };
                [
                    text(run.database.len())?,
                    text(run.sql.len())?,
                    strings(&run.search_path)?,
                    text(run.basis.timezone.len())?,
                    cut,
                ]
                .into_iter()
                .try_fold(0usize, wire::add)?
            }
        };
        wire::add(body, 256)
    }

    pub fn encode(&self, binding: &Binding<'_>, memory: &Arc<MemoryBudget>) -> Result<Bytes, Status> {
        let (tag, body) = match self {
            Self::Empty => return Self::empty(binding.keyring, memory),
            Self::Run(run) => (TAG_RUN, Self::seal_payload(run, binding, &Binding::run_binding())?),
            Self::Inspect(inspection) => (TAG_INSPECT, Self::seal_payload(inspection, binding, &binding.session_binding("flight-ticket-inspect"))?),
            Self::Transaction(query) => (TAG_TRANSACTION, Self::seal_payload(query, binding, &binding.session_binding("flight-ticket-transaction"))?),
        };
        let mut out = Vec::with_capacity(1 + body.len());
        out.push(tag);
        out.extend_from_slice(&body);
        let charge = memory.reserve(wire::add(out.capacity(), 128)?).map_err(status)?;
        Ok(wire::retain(out, charge))
    }

    fn seal_payload<T: Serialize + DeserializeOwned>(payload: &T, binding: &Binding<'_>, scope: &PortableBinding) -> Result<Vec<u8>, Status> {
        Ok(Sealed::seal(payload, binding.keyring, scope, None).map_err(status)?.into_bytes())
    }

    /// Decodes a sealed ticket. `Run` tickets are unbound across sessions in the pool;
    /// `Inspect` and `Transaction` tickets are bound to the issuing session and owner.
    pub fn decode(bytes: &Bytes, binding: &Binding<'_>) -> Result<Self, Status> {
        let (&tag, body) = bytes.split_first().ok_or_else(invalid_ticket)?;
        match tag {
            TAG_EMPTY => {
                let sealed = Sealed::<EmptyPayload>::from_bytes(body.to_vec());
                let _ = sealed.open(binding.keyring, &Binding::empty_binding()).map_err(|_| invalid_ticket())?;
                Ok(Self::Empty)
            }
            TAG_RUN => {
                let sealed = Sealed::<QueryRun>::from_bytes(body.to_vec());
                let run = sealed.open(binding.keyring, &Binding::run_binding()).map_err(|_| invalid_ticket())?;
                rtdb_value::zone::ZoneId::parse(&run.basis.timezone).map_err(|_| invalid_ticket())?;
                Ok(Self::Run(run))
            }
            TAG_INSPECT => {
                let sealed = Sealed::<Inspection>::from_bytes(body.to_vec());
                let inspection = sealed
                    .open(binding.keyring, &binding.session_binding("flight-ticket-inspect"))
                    .map_err(|_| Status::not_found("unknown query ticket"))?;
                Ok(Self::Inspect(inspection))
            }
            TAG_TRANSACTION => {
                let query = Sealed::<TransactionQuery>::from_bytes(body.to_vec())
                    .open(binding.keyring, &binding.session_binding("flight-ticket-transaction"))
                    .map_err(|_| Status::not_found("unknown query ticket"))?;
                Ok(Self::Transaction(query))
            }
            _ => Err(invalid_ticket()),
        }
    }
}

pub(crate) fn invalid_ticket() -> Status {
    status(Anomaly::from_code(INVALID_TICKET_CODE, "invalid ticket"))
}

pub(crate) fn timestamp(time: Timestamp) -> Result<String, Status> {
    rtdb_value::instant_text::Instant::from(time).to_iso_string().map_err(status)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_session::portable::SessionStateKey;
    use uuid::Uuid;

    fn binding<'a>(session: &'a str, owner: CallerOwner, keyring: &'a SessionStateKeyring) -> Binding<'a> {
        Binding { keyring, session, owner }
    }

    fn run(cut: Cut, params: Option<Bytes>) -> Ticket {
        Ticket::Run(QueryRun {
            database: "rtdb".into(),
            sql: "SELECT ?".into(),
            search_path: vec!["public".into(), "other".into()],
            basis: TicketBasis {
                current_time: Instant::new(-1, 999_999_999).unwrap(),
                timezone: "Europe/Paris".into(),
                snapshot_time: Some(Timestamp(-1)),
                cut,
            },
            params,
        })
    }

    #[test]
    fn sealed_run_ticket_round_trips_across_sessions_and_key_rotation() {
        let memory = MemoryBudget::new(1 << 20);
        let k1 = SessionStateKey::new(1, [0x11; 32]);
        let k2 = SessionStateKey::new(2, [0x22; 32]);
        let old_ring = SessionStateKeyring::new(k1.clone());
        let rotated = SessionStateKeyring::new(k2).with_previous(k1);
        let owner = CallerOwner::Authenticated(Uuid::from_bytes([7; 16]));
        let issuer = binding("session-a", owner, &old_ring);
        let redeemer = binding("session-b", CallerOwner::Anonymous, &rotated);

        let instant = Instant::new(1, 234_567_001).unwrap();
        let cut = Cut::Visible(BTreeMap::from([("empty".to_owned(), None), ("rtdb".to_owned(), Some(instant))]));
        let params = Bytes::from_static(b"\xff\x00\x83\x59");
        {
            let encoded = run(cut, Some(params.clone())).encode(&issuer, &memory).unwrap();
            let Ok(Ticket::Run(decoded)) = Ticket::decode(&encoded, &redeemer) else { panic!("run ticket") };
            assert_eq!((decoded.database.as_str(), decoded.sql.as_str()), ("rtdb", "SELECT ?"));
            assert_eq!(decoded.search_path, ["public", "other"]);
            assert_eq!(decoded.params, Some(params));
            let Cut::Visible(cut) = &decoded.basis.cut else { panic!("visible cut") };
            assert_eq!((cut["empty"], cut["rtdb"]), (None, Some(instant)));
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn sealed_inspection_ticket_is_session_bound_and_rejects_other_sessions_or_tampering() {
        let memory = MemoryBudget::new(1 << 20);
        let ring = SessionStateKeyring::new(SessionStateKey::new(1, [0x55; 32]));
        let other_ring = SessionStateKeyring::new(SessionStateKey::new(1, [0x66; 32]));
        let owner = CallerOwner::Authenticated(Uuid::from_bytes([7; 16]));
        let signer = binding("session", owner, &ring);

        let inspection = Inspection {
            database: "rtdb".into(),
            transaction: Some(Bytes::from_static(b"tx-handle")),
            sql: "SHOW search_path".into(),
            search_path: vec!["public".into()],
        };
        let encoded = Ticket::Inspect(inspection.clone()).encode(&signer, &memory).unwrap();
        let Ok(Ticket::Inspect(decoded)) = Ticket::decode(&encoded, &signer) else { panic!("inspect ticket") };
        assert_eq!(decoded, inspection);

        for other in [
            binding("other", owner, &ring),
            binding("session", CallerOwner::Anonymous, &ring),
            binding("session", owner, &other_ring),
        ] {
            assert_eq!(Ticket::decode(&encoded, &other).err().unwrap().code(), tonic::Code::NotFound);
        }

        let mut tampered = encoded.to_vec();
        let last = tampered.len() - 1;
        tampered[last] ^= 0xFF;
        assert_eq!(Ticket::decode(&Bytes::from(tampered), &signer).err().unwrap().code(), tonic::Code::NotFound);
    }

    #[test]
    fn legacy_unsealed_json_tickets_are_refused() {
        let ring = SessionStateKeyring::new(SessionStateKey::new(1, [0x11; 32]));
        let signer = binding("session", CallerOwner::Anonymous, &ring);
        let legacy = Bytes::from_static(br#"{"type":"empty"}"#);
        let error = Ticket::decode(&legacy, &signer).err().unwrap();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
}
