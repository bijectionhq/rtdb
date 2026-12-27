//! The pool signer's statement over one answer that is not rows.
//!
//! A page of the pool feed is stated in the same form.
//!
//! One form serves every such answer: a COSE_Sign1 envelope by the pool signer of the database's pool, under one domain,
//! naming the signer's activation and three digests: the kind of answer with its cell and pool, what was asked, and the
//! whole answer with the evidence of its cut. The kind separates answers, so a statement about one never opens another.
//!
//! It binds the serving node to its words. That those words are the database's true state is not shown by it.
//! The statement does not expire: it is evidence for as long as the activation's key is known.

use bytes::Bytes;
use rtdb_crypto::cbor::Reader;
use prost::Message;
use rtdb_crypto::signed::{Signable, Signed, SigningDomain};
use rtdb_history::certificate::Invalid;
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_value::error::Result;
use sha2::{Digest as _, Sha256};

use super::cut::judge::{AnswerClaim, answers};
use crate::{cell::v1 as cell, data::v1 as proto};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer_step;

/// The kinds of answer a pool signer states.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    PendingErase,
    UnprovenErase,
    PinRegister,
    GlobalGenerations,
    Transitions,
    PoolWatch,
}

impl Kind {
    const fn name(self) -> &'static [u8] {
        match self {
            Self::PendingErase => b"pending-erase",
            Self::UnprovenErase => b"unproven-erase",
            Self::PinRegister => b"pin-register",
            Self::Transitions => b"transitions/v1",
            Self::GlobalGenerations => b"global-generations",
            Self::PoolWatch => b"pool-watch",
        }
    }
}

/// The cell and pool an answer comes from.
#[derive(Clone, Copy, Debug)]
pub struct Origin<'a> {
    pub cell: &'a str,
    pub pool: &'a str,
}

impl Signable for AnswerClaim {
    const DOMAIN: SigningDomain = SigningDomain::Answer;
    const MAX_PAYLOAD_BYTES: usize = 256;

    fn encode_cbor(&self) -> Vec<u8> {
        super::cbor(|b| b.array(answer_step::claim_items()).u64(self.activation).bytes(&self.scope).bytes(&self.subject).bytes(&self.content))
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        if !answer_step::is_claim(decoder.array()?) { return None; }
        let activation = decoder.u64()?;
        let mut digest = || -> Option<[u8; 32]> { rtdb_value::record_field::fixed(decoder.bytes()?) };
        let (scope, subject, content) = (digest()?, digest()?, digest()?);
        decoder.finished().then_some(Self { activation, scope, subject, content })
    }
}

/// The digest of `parts`, each length-prefixed.
pub(super) fn digest<'a>(parts: impl IntoIterator<Item = &'a [u8]>) -> [u8; 32] {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update(answer_step::part_word(part.len()).to_be_bytes());
        hash.update(part);
    }
    hash.finalize().into()
}

/// One answer as its statement binds it.
struct Stated {
    kind: Kind,
    subject: [u8; 32],
    content: [u8; 32],
}

impl Stated {
    fn claim(&self, origin: Origin<'_>, activation: u64) -> AnswerClaim {
        let scope = digest([self.kind.name(), origin.cell.as_bytes(), origin.pool.as_bytes()]);
        AnswerClaim { activation, scope, subject: self.subject, content: self.content }
    }

    fn sign(&self, origin: Origin<'_>, signer: &PoolSigner) -> Result<Bytes> {
        Ok(Bytes::from(Signed::sign(&self.claim(origin, signer.version()), signer)?.into_bytes()))
    }

    fn verify(&self, seal: &[u8], origin: Origin<'_>, slot: &PoolSignerSlot) -> Result<()> {
        let signed = Signed::<AnswerClaim>::from_bytes(seal)?.verify(slot.key())?;
        if answers(&signed, &self.claim(origin, slot.version())) { Ok(()) } else { Err(Invalid::Ack.anomaly()) }
    }
}

fn unsealed(evidence: &proto::AnswerEvidence) -> proto::AnswerEvidence {
    proto::AnswerEvidence { seal: Bytes::new(), ..evidence.clone() }
}

fn pending(database: &[u8], erasure: &[u8], pending: &proto::ErasePending) -> Stated {
    let answer = proto::ErasePending { evidence: pending.evidence.as_ref().map(unsealed), ..pending.clone() };
    Stated {
        kind: Kind::PendingErase, subject: digest([database, erasure]), content: digest([answer.encode_to_vec().as_slice()]),
    }
}

fn unproven(database: &[u8], erasure: &[u8], unproven: &proto::EraseUnproven) -> Stated {
    let answer = proto::EraseUnproven { evidence: unproven.evidence.as_ref().map(unsealed), ..unproven.clone() };
    Stated {
        kind: Kind::UnprovenErase, subject: digest([database, erasure]), content: digest([answer.encode_to_vec().as_slice()]),
    }
}

fn register(
    database: &[u8], accounts: &[proto::PinAccount], register: &proto::PinRegister, evidence: &proto::AnswerEvidence,
) -> Stated {
    let asked = accounts.iter().map(Message::encode_to_vec).collect::<Vec<_>>();
    Stated {
        kind: Kind::PinRegister,
        subject: digest(std::iter::once(database).chain(asked.iter().map(Vec::as_slice))),
        content: digest([register.encode_to_vec().as_slice(), unsealed(evidence).encode_to_vec().as_slice()]),
    }
}

fn transitions(request: &proto::ObserveTransitionsRequest, reply: &proto::ObserveTransitionsReply) -> Stated {
    Stated {
        kind: Kind::Transitions,
        subject: digest([request.encode_to_vec().as_slice()]),
        content: digest([reply.observation.as_ref()]),
    }
}

/// Binds the selection, database, writer epoch and caller's fresh nonce.
pub fn seal_transitions(
    reply: &mut proto::ObserveTransitionsReply, request: &proto::ObserveTransitionsRequest,
    origin: Origin<'_>, signer: &PoolSigner,
) -> Result<()> {
    reply.seal = transitions(request, reply).sign(origin, signer)?;
    Ok(())
}

pub fn verify_transitions(
    reply: &proto::ObserveTransitionsReply, request: &proto::ObserveTransitionsRequest,
    origin: Origin<'_>, slot: &PoolSignerSlot,
) -> Result<()> {
    transitions(request, reply).verify(&reply.seal, origin, slot)
}

fn generations(database: &[u8], at: Option<u64>, records: &[proto::GlobalRef], reply: &proto::ReadGlobalGenerationsReply) -> Stated {
    let at = at.map_or_else(Vec::new, |at| at.to_be_bytes().to_vec());
    let asked = records.iter().map(Message::encode_to_vec).collect::<Vec<_>>();
    let answer = proto::ReadGlobalGenerationsReply { seal: Bytes::new(), ..reply.clone() };
    Stated {
        kind: Kind::GlobalGenerations,
        subject: digest([database, at.as_slice()].into_iter().chain(asked.iter().map(Vec::as_slice))),
        content: digest([answer.encode_to_vec().as_slice()]),
    }
}

/// The digest of the intervals a feed reader registered or a page covers.
pub(super) fn selection(intervals: &[proto::FeedKeyInterval]) -> [u8; 32] {
    let encoded = intervals.iter().map(Message::encode_to_vec).collect::<Vec<_>>();
    digest(encoded.iter().map(Vec::as_slice))
}

fn pool_watch(page: &cell::PoolWatchPage, registered: &[proto::FeedKeyInterval], owner_counters: bool) -> Stated {
    let answer = cell::PoolWatchPage { seal: Bytes::new(), ..page.clone() };
    Stated {
        kind: Kind::PoolWatch,
        subject: digest([selection(registered).as_slice(), &[answer_step::counters_byte(owner_counters)]]),
        content: digest([answer.encode_to_vec().as_slice()]),
    }
}

/// Signs `page` as the changes of the `registered` intervals after its start and through its position.
pub fn seal_pool_page(
    page: &mut cell::PoolWatchPage, registered: &[proto::FeedKeyInterval], owner_counters: bool, origin: Origin<'_>, signer: &PoolSigner,
) -> Result<()> {
    page.seal = pool_watch(page, registered, owner_counters).sign(origin, signer)?;
    Ok(())
}

pub(super) fn verify_pool_page(
    page: &cell::PoolWatchPage, registered: &cell::PoolWatchRequest, origin: Origin<'_>, slot: &PoolSignerSlot,
) -> Result<()> {
    pool_watch(page, &registered.intervals, registered.owner_counters).verify(&page.seal, origin, slot)
}

/// Signs `answer`, the pending status of `erasure` in `database`, which already carries its cut's evidence.
pub fn seal_pending(
    answer: &mut proto::ErasePending, database: &[u8], erasure: &[u8], origin: Origin<'_>, signer: &PoolSigner,
) -> Result<()> {
    let seal = pending(database, erasure, answer).sign(origin, signer)?;
    answer.evidence.as_mut().ok_or_else(|| Invalid::Malformed.anomaly())?.seal = seal;
    Ok(())
}

pub(super) fn verify_pending(
    answer: &proto::ErasePending, database: &[u8], erasure: &[u8], origin: Origin<'_>, slot: &PoolSignerSlot,
) -> Result<()> {
    let evidence = answer.evidence.as_ref().ok_or_else(|| Invalid::Malformed.anomaly())?;
    pending(database, erasure, answer).verify(&evidence.seal, origin, slot)
}

/// Signs `answer`, which says that `erasure` was carried out and which lines of its receipt have no proof. It already carries its
/// cut's evidence.
pub fn seal_unproven(
    answer: &mut proto::EraseUnproven, database: &[u8], erasure: &[u8], origin: Origin<'_>, signer: &PoolSigner,
) -> Result<()> {
    let seal = unproven(database, erasure, answer).sign(origin, signer)?;
    answer.evidence.as_mut().ok_or_else(|| Invalid::Malformed.anomaly())?.seal = seal;
    Ok(())
}

pub(super) fn verify_unproven(
    answer: &proto::EraseUnproven, database: &[u8], erasure: &[u8], origin: Origin<'_>, slot: &PoolSignerSlot,
) -> Result<()> {
    let evidence = answer.evidence.as_ref().ok_or_else(|| Invalid::Malformed.anomaly())?;
    unproven(database, erasure, answer).verify(&evidence.seal, origin, slot)
}

/// Signs the register of `database` as answered to `accounts`, with `evidence` of the cut it was counted at.
pub fn seal_register(
    evidence: &mut proto::AnswerEvidence, answer: &proto::PinRegister, database: &[u8], accounts: &[proto::PinAccount],
    origin: Origin<'_>, signer: &PoolSigner,
) -> Result<()> {
    evidence.seal = register(database, accounts, answer, evidence).sign(origin, signer)?;
    Ok(())
}

pub(super) fn verify_register(
    evidence: &proto::AnswerEvidence, answer: &proto::PinRegister, database: &[u8], accounts: &[proto::PinAccount],
    origin: Origin<'_>, slot: &PoolSignerSlot,
) -> Result<()> {
    register(database, accounts, answer, evidence).verify(&evidence.seal, origin, slot)
}

/// Signs `reply` as the answer to `records` of `database` at `at`.
pub fn seal_generations(
    reply: &mut proto::ReadGlobalGenerationsReply, database: &[u8], at: Option<u64>, records: &[proto::GlobalRef],
    origin: Origin<'_>, signer: &PoolSigner,
) -> Result<()> {
    reply.seal = generations(database, at, records, reply).sign(origin, signer)?;
    Ok(())
}

pub(super) fn verify_generations(
    reply: &proto::ReadGlobalGenerationsReply, request: &proto::ReadGlobalGenerationsRequest, origin: Origin<'_>, slot: &PoolSignerSlot,
) -> Result<()> {
    generations(&request.database_id, request.at, &request.records, reply).verify(&reply.seal, origin, slot)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORIGIN: Origin<'static> = Origin { cell: "cell", pool: "pool" };

    #[test]
    fn transitions_are_specific_to_the_birth_selection_challenge_and_reply() {
        let signer = PoolSigner::new(1, &[7; 32]);
        let request = proto::ObserveTransitionsRequest {
            database: "db".into(), database_id: Bytes::from_static(&[1; 16]), writer_epoch: Some(5),
            selection: Bytes::from_static(b"selection"), nonce: Bytes::from_static(&[3; 32]),
        };
        let mut reply = proto::ObserveTransitionsReply {
            observation: Bytes::from_static(b"observation"), ..Default::default()
        };
        seal_transitions(&mut reply, &request, ORIGIN, &signer).unwrap();
        let verify = |r: &proto::ObserveTransitionsRequest| verify_transitions(&reply, r, ORIGIN, &signer.slot());
        verify(&request).unwrap();
        for other in [
            proto::ObserveTransitionsRequest { database_id: Bytes::from_static(&[2; 16]), ..request.clone() },
            proto::ObserveTransitionsRequest { nonce: Bytes::from_static(&[4; 32]), ..request.clone() },
            proto::ObserveTransitionsRequest { selection: Bytes::from_static(b"different"), ..request.clone() },
            proto::ObserveTransitionsRequest { writer_epoch: Some(6), ..request.clone() },
        ] { assert!(verify(&other).is_err()); }
        reply.observation = Bytes::from_static(b"changed");
        assert!(verify_transitions(&reply, &request, ORIGIN, &signer.slot()).is_err());
    }

    #[test]
    fn a_statement_opens_only_its_own_answer_question_scope_and_signer() {
        let signer = PoolSigner::new(1, &[7; 32]);
        let slot = signer.slot();
        let cut = proto::Cut { database_id: Bytes::from_static(&[6; 16]), position: Some(5), time_micros: Some(100) };
        let mut answer = proto::ErasePending {
            erased: Some(cut.clone()), erase_by_micros: 9, target_micros: 8, family_masked: true,
            evidence: Some(proto::AnswerEvidence { cut: Some(cut), ..Default::default() }), ..Default::default()
        };
        seal_pending(&mut answer, &[6; 16], &[1; 16], ORIGIN, &signer).unwrap();
        verify_pending(&answer, &[6; 16], &[1; 16], ORIGIN, &slot).unwrap();

        assert!(verify_pending(&answer, &[6; 16], &[2; 16], ORIGIN, &slot).is_err(), "another erase");
        assert!(verify_pending(&answer, &[7; 16], &[1; 16], ORIGIN, &slot).is_err(), "another database");
        assert!(verify_pending(&answer, &[6; 16], &[1; 16], Origin { pool: "elsewhere", ..ORIGIN }, &slot).is_err());
        assert!(verify_pending(&answer, &[6; 16], &[1; 16], Origin { cell: "elsewhere", ..ORIGIN }, &slot).is_err());
        assert!(verify_pending(&answer, &[6; 16], &[1; 16], ORIGIN, &PoolSigner::new(2, &[7; 32]).slot()).is_err(), "another activation");
        assert!(verify_pending(&answer, &[6; 16], &[1; 16], ORIGIN, &PoolSigner::new(1, &[8; 32]).slot()).is_err(), "another key");
        let changed = proto::ErasePending { family_masked: false, ..answer.clone() };
        assert!(verify_pending(&changed, &[6; 16], &[1; 16], ORIGIN, &slot).is_err());
        let changed = proto::ErasePending { requested_micros: Some(3), ..answer.clone() };
        assert!(verify_pending(&changed, &[6; 16], &[1; 16], ORIGIN, &slot).is_err(), "nobody adds when the erasure was asked for");
        let mut moved = answer.clone();
        moved.evidence.as_mut().unwrap().cut.as_mut().unwrap().position = Some(6);
        assert!(verify_pending(&moved, &[6; 16], &[1; 16], ORIGIN, &slot).is_err(), "the statement binds its cut");
    }

    #[test]
    fn an_unproven_statement_binds_its_missing_lines_and_never_opens_as_pending() {
        use proto::erase_unproven::{Line, line::Kind as Missing};
        let signer = PoolSigner::new(1, &[7; 32]);
        let slot = signer.slot();
        let cut = proto::Cut { database_id: Bytes::from_static(&[6; 16]), position: Some(5), time_micros: Some(50) };
        let line = |kind: Missing| Line { kind: kind as i32, ..Default::default() };
        let mut answer = proto::EraseUnproven {
            erased: Some(cut.clone()), erase_by_micros: 9, target_micros: 8, missing: vec![line(Missing::Audit), line(Missing::Routers)],
            evidence: Some(proto::AnswerEvidence { cut: Some(cut), ..Default::default() }), ..Default::default()
        };
        seal_unproven(&mut answer, &[6; 16], &[1; 16], ORIGIN, &signer).unwrap();
        verify_unproven(&answer, &[6; 16], &[1; 16], ORIGIN, &slot).unwrap();

        let fewer = proto::EraseUnproven { missing: vec![line(Missing::Audit)], ..answer.clone() };
        assert!(verify_unproven(&fewer, &[6; 16], &[1; 16], ORIGIN, &slot).is_err(), "nobody takes a missing line away");
        let copies = proto::EraseUnproven { held: Some(1), ..answer.clone() };
        assert!(verify_unproven(&copies, &[6; 16], &[1; 16], ORIGIN, &slot).is_err(), "nobody hides or adds copies under a hold");
        let remains = proto::EraseUnproven {
            may_remain: vec![proto::erase_unproven::MayRemain { database_id: Bytes::from_static(&[7; 16]), since_micros: 4 }], ..answer.clone()
        };
        assert!(verify_unproven(&remains, &[6; 16], &[1; 16], ORIGIN, &slot).is_err(), "nobody hides or adds files that may remain");
        assert!(verify_unproven(&answer, &[6; 16], &[2; 16], ORIGIN, &slot).is_err(), "another erase");
        let pending = proto::ErasePending {
            erased: answer.erased.clone(), erase_by_micros: 9, target_micros: 8, evidence: answer.evidence.clone(), ..Default::default()
        };
        assert!(verify_pending(&pending, &[6; 16], &[1; 16], ORIGIN, &slot).is_err());
    }

    #[test]
    fn a_register_statement_binds_the_accounts_it_was_asked_about() {
        let signer = PoolSigner::new(1, &[7; 32]);
        let slot = signer.slot();
        let account = |holder: &'static [u8]| proto::PinAccount { holder: Bytes::from_static(holder), quota: Some(4) };
        let answer = proto::PinRegister::default();
        let mut evidence = proto::AnswerEvidence::default();
        seal_register(&mut evidence, &answer, &[6; 16], &[account(b"orders")], ORIGIN, &signer).unwrap();
        verify_register(&evidence, &answer, &[6; 16], &[account(b"orders")], ORIGIN, &slot).unwrap();
        assert!(verify_register(&evidence, &answer, &[6; 16], &[account(b"other")], ORIGIN, &slot).is_err());
        assert!(verify_register(&evidence, &answer, &[6; 16], &[], ORIGIN, &slot).is_err());
    }
}
