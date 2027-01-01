//! The closed set of control operations, shared by the TLS listener and its dialer.
use rtdb_wire::{OperatorClient, operator::v1 as p};
use rtdb_cell_registers::admin::{PublishedPoolSigner, Reply, Request};
use rtdb_cell_registers::records::{self as r, Db, Pool, RestoreBasis};
use rtdb_domain::{cell_account::{CellAccount, CellAccountState}, revision::RevisionSet};
use rtdb_storage_encoding::coord::TerminalCut;
use tonic::{Status, transport::Channel};
use uuid::Uuid;

use crate::operator_step as step;

mod evidence;
mod members;
mod restoration;

pub fn uuid(bytes: Vec<u8>) -> Option<Uuid> {
    crate::maintenance_step::named_database(&bytes).map(Uuid::from_bytes)
}

pub fn db(bytes: Vec<u8>) -> Option<Db> { uuid(bytes).map(Db) }
fn id(db: Db) -> Vec<u8> { db.0.as_bytes().to_vec() }
pub fn pool(name: String) -> Pool { Pool::new(name) }
pub fn state(open: bool) -> CellAccountState {
    step::account_state(open, CellAccountState::Open, CellAccountState::Closed)
}

pub fn restore(request: p::RestoreRequest) -> Option<Request> {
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

fn restore_basis(basis: RestoreBasis) -> p::restore_request::Basis {
    use p::restore_request::Basis;
    match basis {
        RestoreBasis::Standalone { last_commit } => Basis::LastCommit(last_commit),
        RestoreBasis::Suspension { writer_epoch, retry_key, fence } => Basis::Suspension(p::Suspension {
            writer_epoch, retry_key, position: fence.position, time_micros: fence.time_micros,
        }),
    }
}

fn create_request(
    name: String, pool: Pool, statement: rtdb_history::lineage::BirthStatement, window_secs: Option<u64>, stale_work_bound_micros: Option<u64>,
) -> p::CreateRequest {
    p::CreateRequest {
        name, pool: pool.0, birth_statement: statement.bytes().to_vec(), window_secs, stale_work_bound_micros,
    }
}

fn drop_database_request(
    name: String, database_id: Db, expected_version: u64, quarantine_digest: Option<[u8; 32]>, owed_counters_abandoned: bool,
) -> p::DropRequest {
    p::DropRequest {
        name, database_id: id(database_id), expected_version: Some(expected_version),
        quarantine_digest: quarantine_digest.map(|v| v.to_vec()), owed_counters_abandoned,
    }
}

fn fork_request(
    parent: String, child: String, as_of_micros: Option<i64>, valid_time_micros: Option<i64>, window_secs: Option<u64>,
) -> Result<p::ForkRequest, Status> {
    Ok(p::ForkRequest {
        parent, child, window_secs,
        as_of_micros: step::fork_time(as_of_micros, valid_time_micros)
            .ok_or_else(|| rtdb_wire::grpc::invalid_request_status("A fork takes system time"))?,
    })
}

fn restore_request(
    name: String, as_of_micros: i64, statement: r::RestoreStatement,
) -> p::RestoreRequest {
    p::RestoreRequest {
        name, as_of_micros, database_id: id(statement.restored), basis: Some(restore_basis(statement.basis)),
    }
}

fn declare_loss_request(
    name: String, keepers: Vec<String>, terminated: Vec<String>, statement: String, confirmed: bool, retry_key: [u8; 32],
) -> p::DeclareLossRequest {
    p::DeclareLossRequest {
        name, loss: Some(p::LostKeepers { keepers, terminated, statement, confirmed }),
        retry_key: retry_key.to_vec(),
    }
}

fn raise_stale_work_bound_request(
    founder: Db, expected_revision: std::num::NonZeroU64, bound_micros: u64, retry_key: [u8; 32],
) -> p::RaiseBoundRequest {
    p::RaiseBoundRequest {
        founder: id(founder), expected_revision: expected_revision.get(), bound_micros, retry_key: retry_key.to_vec(),
    }
}

fn settle_member_request(
    pool: Pool, node: r::NodeId, instance: Uuid, because: String,
) -> p::SettleMemberRequest {
    p::SettleMemberRequest {
        pool: pool.0, node: node.0, instance: instance.as_bytes().to_vec(), because,
    }
}

/// Each route sends one typed unary request and checks the corresponding reply envelope.
macro_rules! operator_calls {
    ($client:ident, $request:ident, $( $variant:pat => $method:ident($body:expr) ),+ $(,)?) => {
        step::unary_reply(match $request {
            $( $variant => $client.$method($body).await?.into_inner().decode_reply(), )+
        }).map_err(|()| Status::data_loss("Malformed operator reply"))
    };
}

pub(super) async fn send(client: &mut OperatorClient<Channel>, request: Request) -> Result<Reply, Status> {
    operator_calls!(client, request,
        Request::Create { name, pool, statement, window_secs, stale_work_bound_micros } =>
            create(create_request(name, pool, statement, window_secs, stale_work_bound_micros)),
        Request::Drop { name, database_id, expected_version, quarantine_digest, owed_counters_abandoned } =>
            drop_database(drop_database_request(name, database_id, expected_version, quarantine_digest, owed_counters_abandoned)),
        Request::Fork { parent, child, as_of_micros, valid_time_micros, window_secs } => fork(fork_request(parent, child, as_of_micros, valid_time_micros, window_secs)?),
        Request::Restore { name, as_of_micros, statement } => restore(restore_request(name, as_of_micros, statement)),
        Request::Move { name, to_pool } =>
            move_pool(p::MovePoolRequest { name, to_pool: to_pool.0 }),
        Request::DeclareLoss { name, keepers, terminated, statement, confirmed, retry_key } =>
            declare_loss(declare_loss_request(name, keepers, terminated, statement, confirmed, retry_key)),
        Request::Route { name, pool } =>
            route(p::RouteRequest { name, pool: pool.0 }),
        Request::SetHistoryWindow { name, window_secs } =>
            set_history_window(p::SetHistoryWindowRequest { name, window_secs }),
        Request::RestorePoints { name } => restore_points(p::NameRequest { name }),
        Request::Resolve { name } => resolve(p::NameRequest { name }),
        Request::ReadStaleWorkBound { founder } =>
            read_stale_work_bound(p::FounderRequest { founder: id(founder) }),
        Request::RaiseStaleWorkBound { founder, expected_revision, bound_micros, retry_key } =>
            raise_stale_work_bound(raise_stale_work_bound_request(founder, expected_revision, bound_micros, retry_key)),
        Request::RotateFounderTrust { expected_revision, roots_der } =>
            rotate_founder_trust(p::RotateTrustRequest {
                expected_revision: expected_revision.get(), roots_der,
            }),
        Request::ReadQuarantine { name } => read_quarantine(p::NameRequest { name }),
        Request::ReadLostErases { name } => read_lost_erases(p::NameRequest { name }),
        Request::AcceptQuarantine { name, db, seal } =>
            accept_quarantine(p::AcceptQuarantineRequest { name, database_id: id(db), seal }),
        Request::PoolSigner { name, pool } =>
            pool_signer(p::PoolSignerRequest { name, pool: pool.0 }),
        Request::Members { pool } => members(p::MembersRequest { pool: pool.map(|v| v.0) }),
        Request::SettleMember { pool, node, instance, because } =>
            settle_member(settle_member_request(pool, node, instance, because)),
        Request::ReadPoolKek { pool } => read_pool_kek(p::PoolRequest { pool: pool.0 }),
        Request::RotatePoolKek { pool, replaces } =>
            rotate_pool_kek(p::RotatePoolKekRequest { pool: pool.0, replaces }),
        Request::SetAccount { account, expected_revision, state } =>
            set_account(p::SetAccountRequest {
                account, expected_revision, open: Some(state == CellAccountState::Open),
            }),
        Request::ListAccounts { after, limit } =>
            list_accounts(p::ListAccountsRequest { after, limit }),
        Request::ReadStoreAdmission {} => read_store_admission(p::Empty {}),
        Request::SetStoreAdmission { expected_generation, revisions } =>
            set_store_admission(p::SetStoreAdmissionRequest {
                expected_generation, revisions: revisions.iter().map(str::to_owned).collect(),
            }),
    )
}

pub trait Answer: Sized {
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
        let (key, result) = match reply {
            Reply::AccountRecorded { account, record } => (account, Ok(record)),
            Reply::AccountMoved { account, current } => (account, Err(current)),
            _ => return None,
        };
        let (recorded, record) = step::edit_reply(result);
        Some(Self { current: record.map(|v| account(key.clone(), v)), account: key, moved: !recorded })
    }
    fn decode_reply(self) -> Option<Reply> {
        let account = self.account;
        let current = optional(self.current, |v| Some((v.account == account, cell_account(v)?)))?;
        Some(match step::account_edit(self.moved, current)? {
            Ok(record) => Reply::AccountRecorded { account, record },
            Err(current) => Reply::AccountMoved { account, current },
        })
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
            let previous = accounts.insert(v.account.clone(), cell_account(v)?);
            step::first_account(previous)?;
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
    use rtdb_cell_registers::admin::QuarantineIncident;

    use super::{Answer, Db, Reply, Uuid, p};

    #[test]
    fn a_fork_cannot_drop_a_valid_time_even_at_zero() {
        assert_eq!(super::step::fork_time(None, None), Some(None));
        assert_eq!(super::step::fork_time(Some(-1), None), Some(Some(-1)));
        assert_eq!(super::step::fork_time(Some(4), Some(0)), None);
    }

    #[test]
    fn recorded_accounts_require_the_named_record_and_pages_reject_duplicates() {
        let record = p::Account { account: "alpha".into(), revision: 1, open: Some(false) };
        let edit = p::AccountEdit { account: "alpha".into(), moved: false, current: Some(record.clone()) };
        for reply in [
            edit.clone(),
            p::AccountEdit { moved: true, ..edit.clone() },
            p::AccountEdit { moved: true, current: None, ..edit.clone() },
        ] {
            let decoded = reply.clone().decode_reply().unwrap();
            assert_eq!(p::AccountEdit::encode_reply(decoded), Some(reply));
        }
        assert!(matches!(edit.clone().decode_reply(), Some(Reply::AccountRecorded { .. })));
        assert!(p::AccountEdit { account: "beta".into(), ..edit.clone() }.decode_reply().is_none());
        assert!(p::AccountEdit { current: None, ..edit.clone() }.decode_reply().is_none());
        let moved = p::AccountEdit { current: None, moved: true, ..edit };
        assert!(matches!(moved.decode_reply(), Some(Reply::AccountMoved { current: None, .. })));
        let duplicate = p::Accounts { accounts: vec![record.clone(), record], next_after: None };
        assert!(duplicate.decode_reply().is_none());
    }

    #[test]
    fn absent_and_invalid_optional_ids_are_distinct() {
        assert_eq!(super::optional(None, super::db), Some(None));
        assert_eq!(super::optional(Some(vec![0; 16]), super::db), None);
        assert_eq!(super::optional(Some(vec![1; 15]), super::db), None);
        let id = Uuid::from_u128(17);
        assert_eq!(super::optional(Some(id.as_bytes().to_vec()), super::db), Some(Some(Db(id))));
    }

    #[test]
    fn operator_quarantine_tells_the_writer_that_met_the_fault() {
        let incident = QuarantineIncident { writer_epoch: 6, fault: "rtdb/log-regressed".into(), verified_through: Some(12) };
        let reply = || Reply::Quarantine {
            db: Db(Uuid::from_u128(17)), head_version: 41, writer_epoch: 7, digest: Some([9; 32]), incident: Some(incident.clone()),
        };
        let answer = p::QuarantineResult::encode_reply(reply()).unwrap();
        let Some(Reply::Quarantine { incident: Some(read), .. }) = answer.decode_reply() else { panic!("missing incident") };
        assert_eq!(read, incident);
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
