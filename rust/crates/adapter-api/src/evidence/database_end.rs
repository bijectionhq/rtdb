//! What a pool states of how a database ended.
//!
//! The statement shows that a holder of the pool's key said so in answer to one request. It is no permission to delete: a key
//! can leak, a node can read wrongly, and the decision can be wrong. Whoever deletes data because a database ended also reads
//! the End on the head of the database, with credentials of its own and without asking any pool or node.

use rtdb_crypto::cbor::{Reader, Writer};
use rtdb_crypto::signed::{Signable, Signed, SigningDomain};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_value::{
    end_order::{DropOrdered, EndOrder},
    error::{Anomaly, Code, IncorrectKind, Kind, Result},
    record_field::fixed,
    timestamp::Timestamp,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{database_end_step, observation::{Asked, Stale}, pool_step};

pub const DATABASE_END_INVALID: Code = Code::new("rtdb.adapter/database-end-invalid", Kind::Incorrect(IncorrectKind::Invalid));
/// The statement is signed as it must be, and it answers another request or is too old. The caller asks again.
pub const DATABASE_END_NOT_CURRENT: Code = Code::new("rtdb.adapter/database-end-not-current", Kind::Incorrect(IncorrectKind::Invalid));

/// The highest position that a lost database and its successor share, and the time of its last batch at or below it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SharedCut {
    pub position: u64,
    pub time: Option<Timestamp>,
}

/// How a database ended. A fact that nobody recorded is `None`.
pub type StatedCause = pool_step::EndCause<Timestamp, DropOrdered, Uuid, SharedCut>;

/// One statement of `pool`, and no more than that. The End itself is on the head of the database.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EndStatedByPool {
    pub cell: String,
    /// The pool that answered and signed. It need not be the pool of the database.
    pub pool: String,
    pub database: Uuid,
    /// [`birth_key_digest`] of the key that the database was born with.
    pub birth_key_digest: [u8; 32],
    pub cause: StatedCause,
    /// The version of the head that holds the End.
    pub head_version: u64,
    /// The last position of the database.
    pub position: u64,
    /// When the control process recorded the end, by its own clock. `None` until the database was disposed of.
    pub recorded_at: Option<Timestamp>,
    pub challenge: [u8; 32],
    /// The signer's clock, read before anything of the database.
    pub observed_at: Timestamp,
}

/// Tells one birth of an id from another. The key is the id itself wherever the creator named none, so the digest hides
/// nothing and proves nothing about who asks.
pub fn birth_key_digest(database: Uuid, birth_key: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.cell.v1/database-end/birth-key/v1\0");
    digest.update(database.as_bytes());
    digest.update(birth_key);
    digest.finalize().into()
}

#[derive(Debug, PartialEq, Eq)]
struct DatabaseEnd {
    signer_version: u64,
    stated: EndStatedByPool,
}

impl Signable for DatabaseEnd {
    const DOMAIN: SigningDomain = SigningDomain::DatabaseEnd;
    const MAX_PAYLOAD_BYTES: usize = 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let Self { signer_version, stated } = self;
        let (cause, unreadable_by, dropped_at, ordered, successor, shared) = pool_step::write_end(stated.cause);
        super::cbor(|out| {
            out.array(database_end_step::statement_items()).str(&stated.cell).str(&stated.pool).u64(*signer_version)
                .bytes(stated.database.as_bytes()).bytes(&stated.birth_key_digest).u8(cause)
                .u64(stated.head_version).u64(stated.position);
            for time in database_end_step::drop_times(unreadable_by, dropped_at) {
                put_time(out, time);
            }
            match ordered {
                None => { out.null(); }
                Some(DropOrdered::ByNobody) => { out.bool(false); }
                Some(DropOrdered::By(order)) => { out.bytes(order.bytes()); }
            }
            put_time(out, stated.recorded_at);
            match successor { Some(successor) => out.bytes(successor.as_bytes()), None => out.null() };
            match shared {
                Some(SharedCut { position, time }) => {
                    let (items, position, time) = database_end_step::write_shared(position, time);
                    out.array(items).u64(position);
                    put_time(out, time);
                }
                None => { out.null(); }
            }
            out.bytes(&stated.challenge).i64(stated.observed_at.0)
        })
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes);
        if !database_end_step::is_statement(input.array()?) { return None; }
        let cell = input.str()?.to_owned();
        let pool = input.str()?.to_owned();
        let signer_version = input.u64()?;
        let database = Uuid::from_bytes(fixed(input.bytes()?)?);
        let birth_key_digest = fixed(input.bytes()?)?;
        let cause = input.u8()?;
        let (head_version, position) = (input.u64()?, input.u64()?);
        let unreadable_by = or_null(&mut input, time)?;
        let dropped_at = or_null(&mut input, time)?;
        let ordered = or_null(&mut input, drop_ordered)?;
        let recorded_at = or_null(&mut input, time)?;
        let successor = or_null(&mut input, |input| fixed(input.bytes()?).map(Uuid::from_bytes))?;
        let shared = or_null(&mut input, |input| {
            let (position, time) = database_end_step::read_shared(input.array()?, input.u64()?, or_null(input, time))?;
            Some(SharedCut { position, time })
        })?;
        let challenge = fixed(input.bytes()?)?;
        let observed_at = time(&mut input)?;
        let cause = pool_step::read_end((cause, unreadable_by, dropped_at, ordered, successor, shared))?;
        super::seal_step::finish_seal(input.finished(), Self { signer_version, stated: EndStatedByPool {
            cell, pool, database, birth_key_digest, cause, head_version, position, recorded_at, challenge, observed_at,
        } })
    }
}

fn drop_ordered(input: &mut Reader<'_>) -> Option<DropOrdered> {
    use database_end_step::OrderItem;
    match database_end_step::order_item(input.bool())? {
        OrderItem::ByNobody => Some(DropOrdered::ByNobody),
        OrderItem::ReadDigest => Some(DropOrdered::By(EndOrder::named(fixed(input.bytes()?)?))),
    }
}

fn put_time(out: &mut Writer, time: Option<Timestamp>) {
    match time { Some(Timestamp(micros)) => out.i64(micros), None => out.null() };
}

fn time(input: &mut Reader<'_>) -> Option<Timestamp> { input.i64().map(Timestamp) }

fn or_null<'b, T>(
    input: &mut Reader<'b>, read: impl FnOnce(&mut Reader<'b>) -> Option<T>,
) -> Option<Option<T>> {
    use database_end_step::Field;
    database_end_step::nullable(if input.absent()? { Field::Null } else { Field::Present(read(input)) })
}

/// Signs `stated` with the signer of its pool. The answer is a complete COSE_Sign1 envelope, which can be kept and shown later.
pub fn sign_database_end(stated: EndStatedByPool, signer: &PoolSigner) -> Result<Vec<u8>> {
    Ok(Signed::sign(&DatabaseEnd { signer_version: signer.version(), stated }, signer)?.into_bytes())
}

/// The birth of a database that a statement has to be about.
#[derive(Clone, Copy, Debug)]
pub struct AskedDatabase<'a> {
    pub database: Uuid,
    /// The feed key of the birth, and the 16 bytes of the id where the creator named none.
    pub birth_key: &'a [u8],
}

/// Verifies that the pool signer of `slot` stated this end for `cell` and `pool`, about `about`, in answer to `asked` and
/// within its limits of time.
///
/// The result says what `pool` states. It does not permit a deletion: the End on the head of the database is still to be read,
/// at the version and position that the statement names, by a way that asks no pool and no node.
pub fn verify_end_stated_by_pool(
    signed: &[u8], cell: &str, pool: &str, slot: &PoolSignerSlot, about: AskedDatabase<'_>, asked: &Asked,
) -> Result<EndStatedByPool> {
    let stated = stated_about(signed, cell, pool, slot, about)?;
    asked.judge(Some(&stated.challenge), Some(stated.observed_at)).map_err(not_current)?;
    Ok(stated)
}

/// A kept statement whose signature and subject hold. It shows that a holder of the key signed `stated_then`, and no more.
///
/// It does not show that the statement answered a request of whoever holds it now, nor when it was signed: its time is the
/// word of the signer, and a key that leaked later can sign an earlier time. It does not show that the key is still the
/// key of the pool. And like a fresh statement it does not permit a deletion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeptEndStatement {
    pub stated_then: EndStatedByPool,
}

/// Verifies a statement that the caller kept, however old it is. `slot` is the key and version that the caller kept with it,
/// because the pool changes its key and `Cell/GrantRoots` tells only the present one.
///
/// The first check of an answer is [`verify_end_stated_by_pool`], which also judges its challenge and its age.
pub fn verify_kept_end_statement(
    signed: &[u8], cell: &str, pool: &str, slot: &PoolSignerSlot, about: AskedDatabase<'_>,
) -> Result<KeptEndStatement> {
    Ok(KeptEndStatement { stated_then: stated_about(signed, cell, pool, slot, about)? })
}

/// What the signer of `slot` stated for `cell` and `pool` about this birth of the database, at any time.
fn stated_about(signed: &[u8], cell: &str, pool: &str, slot: &PoolSignerSlot, about: AskedDatabase<'_>) -> Result<EndStatedByPool> {
    let DatabaseEnd { signer_version, stated } = Signed::<DatabaseEnd>::from_bytes(signed)?.verify(slot.key())?;
    if !pool_step::in_scope(stated.cell == cell, stated.pool == pool, signer_version, slot.version()) {
        return Err(invalid("The statement names another cell, pool or version of the signer"));
    }
    if !database_end_step::names_birth(
        stated.database == about.database, stated.birth_key_digest == birth_key_digest(about.database, about.birth_key),
    ) {
        return Err(invalid("The statement is about another database or another birth of it"));
    }
    Ok(stated)
}

fn invalid(what: &'static str) -> Anomaly { Anomaly::from_code(DATABASE_END_INVALID, what) }

fn not_current(stale: Stale) -> Anomaly {
    Anomaly::from_code(DATABASE_END_NOT_CURRENT, match stale {
        Stale::Unanswered | Stale::OtherChallenge => "The statement of the end answers another request",
        Stale::Undated | Stale::TooOld => "The statement of the end was made too long ago",
        Stale::Ahead => "The statement of the end has a time too far ahead of this clock",
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lost_statement_preserves_null_and_zero_times_and_refuses_a_malformed_shared_cut() {
        for time in [None, Some(Timestamp(0)), Some(Timestamp(i64::MIN))] {
            let statement = DatabaseEnd {
                signer_version: 1,
                stated: EndStatedByPool {
                    cell: "cell".into(), pool: "pool".into(), database: Uuid::from_u128(1),
                    birth_key_digest: [2; 32],
                    cause: StatedCause::Lost {
                        successor: Uuid::from_u128(3),
                        shared: Some(SharedCut { position: 11, time }),
                    },
                    head_version: 12, position: 13, recorded_at: None, challenge: [4; 32], observed_at: Timestamp(100),
                },
            };
            let mut bytes = statement.encode_cbor();
            assert_eq!(DatabaseEnd::decode_cbor(&bytes).as_ref(), Some(&statement));
            bytes.push(0);
            assert_eq!(DatabaseEnd::decode_cbor(&bytes), None);
            assert_eq!(bytes.pop(), Some(0));
            let at = bytes.windows(2).position(|prefix| prefix == [0x82, 11]).expect("shared cut");
            bytes[at] = 0x81;
            assert_eq!(DatabaseEnd::decode_cbor(&bytes), None);
            bytes[at] = 0x82;
            bytes[at + 2] = 0xf5;
            assert_eq!(DatabaseEnd::decode_cbor(&bytes), None);
        }
    }

    #[test]
    fn a_malformed_non_null_time_is_not_an_absent_time() {
        assert_eq!(or_null(&mut Reader::new(&[0xf6]), time), Some(None));
        assert_eq!(or_null(&mut Reader::new(&[0]), time), Some(Some(Timestamp(0))));
        assert_eq!(or_null(&mut Reader::new(&[0xf5]), time), None);
        assert_eq!(or_null(&mut Reader::new(&[0x1b, 1]), time), None);
        assert_eq!(or_null(&mut Reader::new(&[]), time), None);
    }

    #[test]
    fn a_drop_order_requires_false_or_the_complete_digest() {
        assert_eq!(drop_ordered(&mut Reader::new(&[0xf4])), Some(DropOrdered::ByNobody));
        assert_eq!(drop_ordered(&mut Reader::new(&[0xf5])), None);
        assert_eq!(drop_ordered(&mut Reader::new(&[0x41, 0])), None);
        let digest = [7; 32];
        let bytes = super::super::cbor(|writer| writer.bytes(&digest));
        assert_eq!(drop_ordered(&mut Reader::new(&bytes)), Some(DropOrdered::By(EndOrder::named(digest))));
    }

    #[test]
    fn end_tags_reject_foreign_fields_and_loss_requires_a_successor() {
        let successor = Some(Uuid::from_u128(77));
        let shared = Some(SharedCut { position: 0, time: None });
        for fields in [
            (0, None, None, None, None, None),
            (1, None, None, None, successor, None),
            (1, None, None, None, None, shared),
            (2, Some(Timestamp(0)), None, None, None, None),
            (2, None, None, Some(DropOrdered::ByNobody), None, None),
            (3, None, None, None, None, shared),
            (3, None, Some(Timestamp(0)), None, successor, shared),
            (4, None, None, None, successor, shared),
        ] {
            assert_eq!(pool_step::read_end(fields), None);
        }
    }
}
