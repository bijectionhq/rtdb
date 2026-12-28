//! The closed set of control operations, shared by the TLS listener and its dialer.
use rtdb_adapter_api::{OperatorClient, operator::v1 as p, status::invalid_request_status};
use rtdb_cell::admin::{PublishedPoolSigner, Reply, Request};
use rtdb_cell_registers::records::{self as r, Db, Pool, RestoreBasis};
use rtdb_domain::{cell_account::{CellAccount, CellAccountState}, revision::RevisionSet};
use rtdb_storage_encoding::coord::TerminalCut;
use tonic::{Status, transport::Channel};
use uuid::Uuid;

use super::operator::operator_step as step;

mod evidence;
mod members;
mod restoration;

pub(super) fn uuid(bytes: Vec<u8>) -> Option<Uuid> {
    super::maintenance::named_database(&bytes).map(Uuid::from_bytes)
}

pub(super) fn db(bytes: Vec<u8>) -> Option<Db> { uuid(bytes).map(Db) }
fn id(db: Db) -> Vec<u8> { db.0.as_bytes().to_vec() }
pub(super) fn pool(name: String) -> Pool { Pool::new(name) }
pub(super) fn state(open: bool) -> CellAccountState {
    if open { CellAccountState::Open } else { CellAccountState::Closed }
}

pub(super) fn restore(request: p::RestoreRequest) -> Option<Request> {
    use p::restore_request::Basis;
    let basis = match request.basis? {
        Basis::LastCommit(last_commit) => RestoreBasis::Standalone { last_commit },
        Basis::Suspension(s) => RestoreBasis::Suspension {
            writer_epoch: s.writer_epoch, retry_key: s.retry_key,
            fence: TerminalCut { position: s.position, time_micros: s.time_micros },
        },
    };
    Some(Request::Restore {
        name: request.name, as_of_micros: request.as_of_micros,
        statement: r::RestoreStatement { restored: db(request.database_id)?, basis },
    })
}

pub(super) async fn send(client: &mut OperatorClient<Channel>, request: Request) -> Result<Reply, Status> {
    use p::restore_request::Basis;
    let answer = match request {
        Request::Create { name, pool, statement, window_secs, stale_work_bound_micros } =>
            client.create(p::CreateRequest {
                name, pool: pool.0, birth_statement: statement.bytes().to_vec(), window_secs, stale_work_bound_micros,
            }).await?.into_inner().decode_reply(),
        Request::Drop { name, database_id, expected_version, quarantine_digest, owed_counters_abandoned } =>
            client.drop_database(p::DropRequest {
                name, database_id: id(database_id), expected_version: Some(expected_version),
                quarantine_digest: quarantine_digest.map(|v| v.to_vec()), owed_counters_abandoned,
            }).await?.into_inner().decode_reply(),
        Request::Fork { parent, child, as_of_micros, valid_time_micros, window_secs } => {
            if valid_time_micros.is_some() { return Err(invalid_request_status("A fork takes system time")); }
            client.fork(p::ForkRequest { parent, child, as_of_micros, window_secs }).await?.into_inner().decode_reply()
        }
        Request::Restore { name, as_of_micros, statement } => {
            let basis = match statement.basis {
                RestoreBasis::Standalone { last_commit } => Basis::LastCommit(last_commit),
                RestoreBasis::Suspension { writer_epoch, retry_key, fence } => Basis::Suspension(p::Suspension {
                    writer_epoch, retry_key, position: fence.position, time_micros: fence.time_micros,
                }),
            };
            client.restore(p::RestoreRequest {
                name, as_of_micros, database_id: id(statement.restored), basis: Some(basis),
            }).await?.into_inner().decode_reply()
        }
        Request::Move { name, to_pool } =>
            client.move_pool(p::MovePoolRequest { name, to_pool: to_pool.0 }).await?.into_inner().decode_reply(),
        Request::DeclareLoss { name, keepers, replaced, terminated, statement, confirmed, retry_key } =>
            client.declare_loss(p::DeclareLossRequest {
                name, loss: Some(p::LostKeepers { keepers, terminated, statement, confirmed }),
                replaced, retry_key: retry_key.to_vec(),
            }).await?.into_inner().decode_reply(),
        Request::Route { name, pool } =>
            client.route(p::RouteRequest { name, pool: pool.0 }).await?.into_inner().decode_reply(),
        Request::SetHistoryWindow { name, window_secs } =>
            client.set_history_window(p::SetHistoryWindowRequest { name, window_secs }).await?.into_inner().decode_reply(),
        Request::RestorePoints { name } => client.restore_points(p::NameRequest { name }).await?.into_inner().decode_reply(),
        Request::Resolve { name } => client.resolve(p::NameRequest { name }).await?.into_inner().decode_reply(),
        Request::ReadStaleWorkBound { founder } =>
            client.read_stale_work_bound(p::FounderRequest { founder: id(founder) }).await?.into_inner().decode_reply(),
        Request::RaiseStaleWorkBound { founder, expected_revision, bound_micros, retry_key } =>
            client.raise_stale_work_bound(p::RaiseBoundRequest {
                founder: id(founder), expected_revision: expected_revision.get(), bound_micros, retry_key: retry_key.to_vec(),
            }).await?.into_inner().decode_reply(),
        Request::RotateFounderTrust { expected_revision, roots_der } =>
            client.rotate_founder_trust(p::RotateTrustRequest {
                expected_revision: expected_revision.get(), roots_der,
            }).await?.into_inner().decode_reply(),
        Request::ReadQuarantine { name } => client.read_quarantine(p::NameRequest { name }).await?.into_inner().decode_reply(),
        Request::ReadLostErases { name } => client.read_lost_erases(p::NameRequest { name }).await?.into_inner().decode_reply(),
        Request::AcceptQuarantine { name, db, seal } =>
            client.accept_quarantine(p::AcceptQuarantineRequest { name, database_id: id(db), seal }).await?.into_inner().decode_reply(),
        Request::PoolSigner { name, pool } =>
            client.pool_signer(p::PoolSignerRequest { name, pool: pool.0 }).await?.into_inner().decode_reply(),
        Request::Members { pool } => client.members(p::MembersRequest { pool: pool.map(|v| v.0) }).await?.into_inner().decode_reply(),
        Request::SettleMember { pool, node, instance, because } =>
            client.settle_member(p::SettleMemberRequest {
                pool: pool.0, node: node.0, instance: instance.as_bytes().to_vec(), because,
            }).await?.into_inner().decode_reply(),
        Request::ReadPoolKek { pool } => client.read_pool_kek(p::PoolRequest { pool: pool.0 }).await?.into_inner().decode_reply(),
        Request::RotatePoolKek { pool, replaces } =>
            client.rotate_pool_kek(p::RotatePoolKekRequest { pool: pool.0, replaces }).await?.into_inner().decode_reply(),
        Request::SetAccount { account, expected_revision, state } =>
            client.set_account(p::SetAccountRequest {
                account, expected_revision, open: Some(state == CellAccountState::Open),
            }).await?.into_inner().decode_reply(),
        Request::ListAccounts { after, limit } =>
            client.list_accounts(p::ListAccountsRequest { after, limit }).await?.into_inner().decode_reply(),
        Request::ReadStoreAdmission {} => client.read_store_admission(p::Empty {}).await?.into_inner().decode_reply(),
        Request::SetStoreAdmission { expected_generation, revisions } =>
            client.set_store_admission(p::SetStoreAdmissionRequest {
                expected_generation, revisions: revisions.iter().map(str::to_owned).collect(),
            }).await?.into_inner().decode_reply(),
    };
    answer.ok_or_else(|| Status::data_loss("Malformed operator reply"))
}

pub(super) trait Answer: Sized {
    fn encode_reply(reply: Reply) -> Option<Self>;
    fn decode_reply(self) -> Option<Reply>;
}

impl Answer for p::Completed {
    fn encode_reply(reply: Reply) -> Option<Self> { matches!(reply, Reply::Done).then_some(Self {}) }
    fn decode_reply(self) -> Option<Reply> { Some(Reply::Done) }
}

impl Answer for p::HistoryResult {
    fn encode_reply(reply: Reply) -> Option<Self> {
        use p::history_result::Outcome;
        Some(Self { outcome: Some(match reply {
            Reply::Done => Outcome::Done(p::Completed {}),
            Reply::Gone => Outcome::Gone(p::Empty {}),
            _ => return None,
        }) })
    }
    fn decode_reply(self) -> Option<Reply> {
        use p::history_result::Outcome;
        Some(match self.outcome? { Outcome::Done(_) => Reply::Done, Outcome::Gone(_) => Reply::Gone })
    }
}

impl Answer for p::RouteResult {
    fn encode_reply(reply: Reply) -> Option<Self> {
        use p::route_result::Outcome;
        Some(Self { outcome: Some(match reply {
            Reply::Routed { name, pool, route_generation } =>
                Outcome::Routed(p::Routed { name, pool: pool.0, route_generation: route_generation.0 }),
            Reply::Gone => Outcome::Gone(p::Empty {}),
            _ => return None,
        }) })
    }
    fn decode_reply(self) -> Option<Reply> {
        use p::route_result::Outcome;
        Some(match self.outcome? {
            Outcome::Gone(_) => Reply::Gone,
            Outcome::Routed(v) => Reply::Routed {
                name: v.name, pool: pool(v.pool), route_generation: r::RouteGeneration(v.route_generation),
            },
        })
    }
}

impl Answer for p::Resolved {
    fn encode_reply(reply: Reply) -> Option<Self> {
        let Reply::Resolved { name, db } = reply else { return None };
        Some(Self { name, database_id: db.map(id) })
    }
    fn decode_reply(self) -> Option<Reply> {
        Some(Reply::Resolved { name: self.name, db: optional(self.database_id, db)? })
    }
}

fn optional<T, U>(value: Option<T>, decode: impl FnOnce(T) -> Option<U>) -> Option<Option<U>> {
    step::optional_field(value.map(decode))
}

impl Answer for p::StaleWorkBound {
    fn encode_reply(reply: Reply) -> Option<Self> {
        let Reply::StaleWorkBound { founder, revision, bound_micros } = reply else { return None };
        Some(Self { founder: id(founder), revision: revision.get(), bound_micros })
    }
    fn decode_reply(self) -> Option<Reply> {
        Some(Reply::StaleWorkBound {
            founder: db(self.founder)?, revision: self.revision.try_into().ok()?, bound_micros: self.bound_micros,
        })
    }
}

impl Answer for p::TrustRotated {
    fn encode_reply(reply: Reply) -> Option<Self> {
        let Reply::FounderTrustRotated { revision } = reply else { return None };
        Some(Self { revision: revision.get() })
    }
    fn decode_reply(self) -> Option<Reply> { Some(Reply::FounderTrustRotated { revision: self.revision.try_into().ok()? }) }
}

impl Answer for p::Signer {
    fn encode_reply(reply: Reply) -> Option<Self> {
        let Reply::PoolSigner { name, pool_signer: PublishedPoolSigner { cell, pool, activation, key } } = reply else { return None };
        Some(Self { name, cell, pool, activation, key })
    }
    fn decode_reply(self) -> Option<Reply> {
        let Self { name, cell, pool, activation, key } = self;
        Some(Reply::PoolSigner { name, pool_signer: PublishedPoolSigner { cell, pool, activation, key } })
    }
}

fn account(account: String, record: CellAccount) -> p::Account {
    p::Account { account, revision: record.revision.get(), open: Some(record.state == CellAccountState::Open) }
}

fn cell_account(record: p::Account) -> Option<CellAccount> {
    Some(CellAccount { revision: record.revision.try_into().ok()?, state: state(record.open?) })
}

impl Answer for p::AccountEdit {
    fn encode_reply(reply: Reply) -> Option<Self> {
        let (key, moved, record) = match reply {
            Reply::AccountRecorded { account, record } => (account, false, Some(record)),
            Reply::AccountMoved { account, current } => (account, true, current),
            _ => return None,
        };
        Some(Self { current: record.map(|v| account(key.clone(), v)), account: key, moved })
    }
    fn decode_reply(self) -> Option<Reply> {
        let account = self.account;
        if self.current.as_ref().is_some_and(|v| v.account != account) { return None }
        let current = optional(self.current, cell_account)?;
        Some(if self.moved { Reply::AccountMoved { account, current } } else { Reply::AccountRecorded { account, record: current? } })
    }
}

impl Answer for p::Accounts {
    fn encode_reply(reply: Reply) -> Option<Self> {
        let Reply::Accounts { accounts, next_after } = reply else { return None };
        Some(Self { accounts: accounts.into_iter().map(|(key, v)| account(key, v)).collect(), next_after })
    }
    fn decode_reply(self) -> Option<Reply> {
        let mut accounts = std::collections::BTreeMap::new();
        for v in self.accounts {
            if accounts.insert(v.account.clone(), cell_account(v)?).is_some() { return None }
        }
        Some(Reply::Accounts { accounts, next_after: self.next_after })
    }
}

impl Answer for p::StoreAdmission {
    fn encode_reply(reply: Reply) -> Option<Self> {
        let (cell, moved, admission) = match reply {
            Reply::StoreAdmission { cell, admission } => (cell, false, admission),
            Reply::StoreAdmissionMoved { cell, admission } => (cell, true, admission),
            _ => return None,
        };
        Some(Self { cell, moved, admission: admission.map(|v| p::Admission {
            generation: v.generation, revisions: v.revisions.iter().map(str::to_owned).collect(),
            floor: v.floor, closes_after_micros: v.closes_after_micros,
        }) })
    }
    fn decode_reply(self) -> Option<Reply> {
        let Self { cell, moved, admission } = self;
        let admission = optional(admission, |v| Some(r::StoreAdmissionRecord {
            generation: v.generation, revisions: RevisionSet::new(v.revisions)?, floor: v.floor, closes_after_micros: v.closes_after_micros,
        }))?;
        Some(if moved { Reply::StoreAdmissionMoved { cell, admission } } else { Reply::StoreAdmission { cell, admission } })
    }
}

#[cfg(test)]
mod tests {
    use super::{Answer, Db, Reply, Uuid, p};

    #[test]
    fn absent_and_invalid_optional_ids_are_distinct() {
        assert_eq!(super::optional(None, super::db), Some(None));
        assert_eq!(super::optional(Some(vec![0; 16]), super::db), None);
        assert_eq!(super::optional(Some(vec![1; 15]), super::db), None);
        let id = Uuid::from_u128(17);
        assert_eq!(super::optional(Some(id.as_bytes().to_vec()), super::db), Some(Some(Db(id))));
    }

    #[test]
    fn operator_quarantine_binds_the_revision_even_without_the_incident_record() {
        let db = Db(Uuid::from_u128(17));
        let answer = p::QuarantineResult::encode_reply(Reply::Quarantine {
            db, head_version: 41, writer_epoch: 7, digest: Some([9; 32]), incident: None,
        }).unwrap();
        let Some(Reply::Quarantine { db: read, head_version, writer_epoch, digest, incident: None }) = answer.decode_reply()
            else { panic!("missing quarantine") };
        assert_eq!((read, head_version, writer_epoch, digest), (db, 41, 7, Some([9; 32])));
        assert!(p::QuarantineResult::default().decode_reply().is_none());
        assert!(p::QuarantineResult::encode_reply(Reply::Done).is_none());
    }
}
