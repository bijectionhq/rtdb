//! For whom a node asks Control about a retry key, and what Control tells it.

use rtdb_cell_registers::records::{Pool, ReceiptBirth, ReceiptBirthOwner, birth_not_admitted, unknown_birth};
use rtdb_domain::{names::CellName, tenant::{TenantMember, PrincipalIdentity}};
use rtdb_trust::trust_roots::DatabaseSession;
use {rtdb_value::error::Result, rtdb_domain::retry_identity::BoundedIdentity};
use serde::{Deserialize, Serialize};

use super::{
    desk::LifecycleDesk,
    key_answer::{BindingRead, Inquiry, KeyAnswer, KeyAsker, inquiry, key_answer, may_bind},
    placed_caller::{SignedToken, TokenVerifier},
};

/// The caller whose key a node asks about. The chain is no signature over the question: a node that has served a caller can
/// ask about the caller's keys, and bind them, until the leaf of the chain expires.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum KeyCaller {
    /// The holder of a capability chain. Control takes the actor from the chain that it verifies.
    Member { subject_key: [u8; 32], signed_token: SignedToken },
    /// An account that proved itself to the node. No signature of it reaches Control, so it is the word of the node.
    Account(PrincipalIdentity),
}

impl KeyCaller {
    /// `None` where `member` is no stable actor of `realm`, or a key that shows no chain.
    pub fn of(realm: &CellName, member: TenantMember<'_>, capability: Option<&DatabaseSession>) -> Option<Self> {
        match PrincipalIdentity::from_member(realm, member)? {
            PrincipalIdentity::CapabilityKey { .. } => capability.map(|grant| Self::Member {
                subject_key: grant.subject_key(), signed_token: grant.signed_token().to_vec().into(),
            }),
            account @ (PrincipalIdentity::Local { .. } | PrincipalIdentity::Oidc { .. }) => Some(Self::Account(account)),
        }
    }
}

/// The owner of a retry key as Control knows it.
pub(crate) struct KeyHolder {
    owner: ReceiptBirthOwner,
    /// `None` for an account, which is the word of the node.
    grant: Option<DatabaseSession>,
}

impl KeyHolder {
    pub(crate) fn owner(&self) -> &ReceiptBirthOwner { &self.owner }

    /// Refuses to bind the key to a database that the chain does not cover.
    pub(crate) fn require_covered(&self, birth: &ReceiptBirth) -> Result<()> {
        let coverage = self.grant.as_ref()
            .map(|grant| grant.covers_database(birth.database().0.into_bytes(), birth.feed_key()));
        if may_bind(coverage) { Ok(()) } else { Err(birth_not_admitted()) }
    }
}

impl LifecycleDesk {
    /// The owner of `key`, for the caller that a node names. A refusal says nothing of the key.
    pub(crate) async fn key_holder(&self, caller: KeyCaller, key: BoundedIdentity, judge: TokenVerifier<'_>) -> Result<KeyHolder> {
        match caller {
            KeyCaller::Member { subject_key, signed_token } => {
                let grant = judge.admit(&signed_token, subject_key).await?;
                let member = grant.tenant_member_key().ok_or_else(birth_not_admitted)?;
                let actor = PrincipalIdentity::CapabilityKey { cell: CellName::try_from(self.cell().as_str().to_owned())?, key_digest: member };
                self.require_unrevoked(&grant, &actor, member, judge.wall).await?;
                Ok(KeyHolder { owner: ReceiptBirthOwner::new(actor, key), grant: Some(grant) })
            }
            KeyCaller::Account(PrincipalIdentity::CapabilityKey { .. }) => Err(birth_not_admitted()),
            KeyCaller::Account(account @ (PrincipalIdentity::Local { .. } | PrincipalIdentity::Oidc { .. })) =>
                Ok(KeyHolder { owner: ReceiptBirthOwner::new(account, key), grant: None }),
        }
    }

    /// The binding that a node of `pool` is told. One that it may not hear of answers like one that cannot be established.
    pub(crate) async fn told_birth(&self, holder: &KeyHolder, pool: &Pool, birth: Option<ReceiptBirth>) -> Result<Option<ReceiptBirth>> {
        let answer = match inquiry(holder.grant.is_some(), birth.as_ref()) {
            Inquiry::Answer(answer) => answer,
            Inquiry::LastPool(bound) => {
                let here = self.records().last_pool(self.cell(), bound.database()).await?.as_ref() == Some(pool);
                key_answer(KeyAsker::Stated, BindingRead::Bound { here })
            }
        };
        match answer {
            KeyAnswer::Unbound | KeyAnswer::Told => Ok(birth),
            KeyAnswer::Unknown => Err(unknown_birth()),
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_cell_registers::records::NamedRecord;
    use rtdb_history::attachment::tenant_access::TenantAccess;
    use rtdb_domain::tenant::AccountIncarnation;
    use rtdb_history::lineage::BirthStatement;
    use rtdb_store::register::Db;
    use rtdb_trust::{access::Access, capability::Coverage};
    use rtdb_storage_encoding::id::Place;
    use rtdb_value::{error::Kind, timestamp::Timestamp};
    use uuid::Uuid;

    use super::*;
    use crate::lifecycle::placed_caller::tests::{Fixture, HOLDER, over};

    const OTHER: [u8; 32] = [9; 32];

    fn key() -> BoundedIdentity { BoundedIdentity::new(Timestamp(3_600_000_000), [1; 32]).unwrap() }

    fn member(fixture: &Fixture, holder: [u8; 32], coverage: Coverage, lives_micros: i64) -> KeyCaller {
        let proof = fixture.proof(holder, coverage, Access::READ, lives_micros);
        KeyCaller::Member { subject_key: proof.subject_key, signed_token: proof.signed_token }
    }

    fn account(fixture: &Fixture) -> PrincipalIdentity {
        PrincipalIdentity::Local { realm: fixture.realm(), subject: "ada".into(), incarnation: AccountIncarnation::from_bytes([1; 16]) }
    }

    async fn born(fixture: &Fixture, id: u128, pool: &Pool, access: TenantAccess) -> ReceiptBirth {
        let database = Db(Uuid::from_u128(id));
        let name = format!("orders-{id}");
        let mut birth = NamedRecord::new(name.as_str(), BirthStatement::new([0x5a; 32]).unwrap());
        birth.birth_access = Some(access);
        let records = fixture.desk.records();
        records.create_named(fixture.desk.cell(), database, &birth).await.unwrap().applied().unwrap();
        records.claim_route(fixture.desk.cell(), &name, pool, database, false).await.unwrap();
        ReceiptBirth::new(database, database.0.as_bytes().to_vec(), 7, [1; 32], Place::Home).unwrap()
    }

    async fn ask(fixture: &Fixture, pool: &Pool, caller: KeyCaller) -> Result<Option<ReceiptBirth>> {
        let desk = &fixture.desk;
        let holder = desk.key_holder(caller, key(), fixture.judge_of(pool)).await?;
        let birth = desk.records().receipt_birth(desk.cell(), holder.owner()).await?;
        desk.told_birth(&holder, pool, birth).await
    }

    async fn bind(fixture: &Fixture, holder: &KeyHolder, pool: &Pool, birth: &ReceiptBirth) -> ReceiptBirth {
        let desk = &fixture.desk;
        desk.records().bind_receipt_birth(desk.cell(), holder.owner().clone(), birth.clone(), pool, Timestamp(0)).await.unwrap()
    }

    #[test]
    fn only_a_stated_bound_key_needs_a_pool_read() {
        for proved in [true, false] {
            assert!(matches!(inquiry(proved, None::<u8>), Inquiry::Answer(KeyAnswer::Unbound)));
        }
        assert!(matches!(inquiry(true, Some(7)), Inquiry::Answer(KeyAnswer::Told)));
        assert!(matches!(inquiry(false, Some(7)), Inquiry::LastPool(7)));
    }

    #[tokio::test]
    async fn a_node_opens_and_binds_the_key_of_a_member_only_with_a_live_chain_of_that_member() {
        let fixture = Fixture::new().await;
        let pool = fixture.pool.clone();
        let birth = born(&fixture, 1, &pool, TenantAccess::restricted(fixture.audience(), Default::default())).await;
        let live = || member(&fixture, HOLDER, Coverage::Cell, 60_000_000);
        assert_eq!(ask(&fixture, &pool, live()).await.unwrap(), None);
        let holder = fixture.desk.key_holder(live(), key(), fixture.judge_of(&pool)).await.unwrap();
        bind(&fixture, &holder, &pool, &birth).await;
        assert_eq!(ask(&fixture, &pool, live()).await.unwrap(), Some(birth.clone()));
        // The chain opens its holder's binding for the node of any pool that admits it, and says nothing of somebody else's.
        assert_eq!(ask(&fixture, &Pool::new("p2"), live()).await.unwrap(), Some(birth));
        assert_eq!(ask(&fixture, &pool, member(&fixture, OTHER, Coverage::Cell, 60_000_000)).await.unwrap(), None);

        let KeyCaller::Member { signed_token, .. } = live() else { unreachable!() };
        for refused in [
            member(&fixture, HOLDER, Coverage::Cell, -1),
            KeyCaller::Member { subject_key: OTHER, signed_token },
            KeyCaller::Member { subject_key: HOLDER, signed_token: Vec::new().into() },
            KeyCaller::Account(fixture.actor(HOLDER)),
        ] {
            assert!(ask(&fixture, &pool, refused).await.is_err());
        }
    }

    #[tokio::test]
    async fn a_chain_binds_no_key_to_a_database_that_it_does_not_cover() {
        let fixture = Fixture::new().await;
        let birth = born(&fixture, 1, &fixture.pool, TenantAccess::restricted(fixture.audience(), Default::default())).await;
        for (covered, id) in [(true, 1), (false, 2)] {
            let coverage = over(Db(Uuid::from_u128(id)), birth.feed_key());
            let caller = member(&fixture, HOLDER, coverage, 60_000_000);
            let holder = fixture.desk.key_holder(caller, key(), fixture.judge_of(&fixture.pool)).await.unwrap();
            let judged = holder.require_covered(&birth);
            assert_eq!(judged.is_ok(), covered);
            assert!(judged.err().is_none_or(|refused| refused.prior_use_unknown()));
        }
    }

    #[tokio::test]
    async fn the_word_of_a_node_opens_only_bindings_of_its_own_pool() {
        let fixture = Fixture::new().await;
        let (here, elsewhere) = (fixture.pool.clone(), Pool::new("p2"));
        let caller = || KeyCaller::Account(account(&fixture));
        let access = TenantAccess::for_local(fixture.realm(), "ada", AccountIncarnation::from_bytes([1; 16])).unwrap();
        let birth = born(&fixture, 1, &here, access).await;
        assert_eq!(ask(&fixture, &elsewhere, caller()).await.unwrap(), None);
        let holder = fixture.desk.key_holder(caller(), key(), fixture.judge_of(&here)).await.unwrap();
        assert!(holder.require_covered(&birth).is_ok());
        let realm = fixture.realm();
        let claimed = TenantMember::CapabilityKey { cell: &realm, key_digest: HOLDER };
        assert_eq!(KeyCaller::of(&realm, claimed, None), None);
        bind(&fixture, &holder, &here, &birth).await;
        assert_eq!(ask(&fixture, &here, caller()).await.unwrap(), Some(birth));
        let hidden = ask(&fixture, &elsewhere, caller()).await.unwrap_err();
        assert!(hidden.prior_use_unknown());
        assert!(matches!(hidden.kind, Kind::Unavailable(_)));
    }
}
