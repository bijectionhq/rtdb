//! The production family state a family head's state root commits, its regional material, and the committed recovery
//! evidence opened from it.
//!
//! A family state is canonical CBOR: every issuer's newest mark at the revision, the retirement effects the revision
//! introduces, and the closures it applied, each chaining from the predecessor's mark of its issuer.
//! The header's state root is the domain-separated SHA-256 of those exact bytes.
//! Each region holds the family's material in its own medium as create-only, content-addressed objects: the header
//! under its digest, the state under its root, and each closure under its issuer and the mark it produces, so a
//! closure interval is opened by walking back from the committed target mark to the base mark.
//! Material is immutable: an object is created once and counts only if it holds exactly the expected bytes.
//! A closure's effect is one family erase by unit ([`FamilyEraseEffect`]): what every other member of the family owes a
//! resolution of its own history, and what a regional replacement applies before it serves.

use rtdb_value::error::public;
use std::{collections::BTreeSet, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use bijection_object_store::{Bucket, Condition, RegisterError};
use rtdb_crypto::cbor::{Reader, Writer};
use {rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
}, rtdb_storage_encoding::ordered_hex::hex_bytes};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_keys::errors::KEY_HOME;
use rtdb_recovery_proof::{ClosureLink, IssuerMark, cose::{array, decode_mark, fixed, list}};
use crate::family_head::recovery::{ClosureReplay, CommittedRecoveryState, fault};
use crate::{
    family_head::{AdvanceOutcome, FamilyAddress, FamilyHead, FamilyHeader, FamilyMaterial, FamilyMaterialRead, FamilyWitness, ResolvedPreparation},
};
use rtdb_recovery_proof::HeadIdentity;

const STATE_DOMAIN: &str = "rtdb/recovery/family-state/v2";
const STATE_ROOT: &[u8] = b"rtdb.family-state-root/v2\0";
const CLOSURE_DOMAIN: &str = "rtdb/recovery/family-closure/v1";
const ERASE_EFFECT_DOMAIN: &str = "rtdb/recovery/family-erase/v1";
const FOUNDING: &[u8] = b"rtdb.family-founding/v1\0";
const ROOT: &str = "family/v1";

/// The effect of one family closure: an erase by unit its issuer committed, as the issuer's erase ledger entry records
/// it (`rtdb_erase_ledger::erase_ledger::Entry`). The issuer and its position are the closure link's.
/// It carries what a member that never read the issuer's ledger needs to hold the closure and owe its resolution: the
/// erase's admission time and the in-flight bound recorded with it, which give the units' in-flight deadline, the legal
/// deadline `erase_by`, and the digests of the units it closed (`rtdb_storage_encoding::key_id::KeyId`), never empty.
/// It holds no plaintext unit and no subject.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FamilyEraseEffect {
    pub t_e: Timestamp,
    pub erase_by: Timestamp,
    pub inflight_micros: u64,
    pub units: BTreeSet<[u8; 32]>,
}

impl FamilyEraseEffect {
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.check()?;
        let mut out = Writer::new();
        self.write(&mut out);
        Ok(out.finish())
    }

    /// The effect `bytes` encode, refusing any other bytes, so a closure's digest names exactly one erase.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut input = Reader::new(bytes);
        let effect = Self::read(&mut input)
            .filter(|_| input.finished())
            .ok_or_else(|| fault("A family erase effect is not canonical"))?;
        effect.check()?;
        Ok(effect)
    }

    fn check(&self) -> Result<()> {
        if self.units.is_empty() || self.t_e == Timestamp::MIN || self.erase_by < self.t_e || self.inflight_micros == 0 {
            return Err(fault("A family erase effect needs its units, its admission time and its deadlines"));
        }
        Ok(())
    }

    fn write(&self, out: &mut Writer) {
        out.array(5)
            .str(ERASE_EFFECT_DOMAIN)
            .i64(self.t_e.0)
            .i64(self.erase_by.0)
            .u64(self.inflight_micros)
            .array(self.units.len() as u64);
        for unit in &self.units {
            out.bytes(unit);
        }
    }

    fn read(input: &mut Reader<'_>) -> Option<Self> {
        array(input, 5)?;
        (input.str()? == ERASE_EFFECT_DOMAIN).then_some(())?;
        let t_e = Timestamp(input.i64()?);
        let erase_by = Timestamp(input.i64()?);
        let inflight_micros = input.u64()?;
        let units = list(input, fixed::<32>)?;
        // Canonical: strictly ascending, as the set keeps them.
        units.is_sorted_by(|a, b| a < b).then_some(())?;
        Some(Self { t_e, erase_by, inflight_micros, units: units.into_iter().collect() })
    }
}

/// One closure a revision applied: its chain link and the exact effect bytes whose digest the link names.
/// Only [`Self::erase`] and a checked decode make one, so the link and the bytes agree.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FamilyClosure {
    link: ClosureLink,
    effect: Vec<u8>,
}

impl FamilyClosure {
    pub fn link(&self) -> &ClosureLink { &self.link }

    /// The closure continuing `before` with `erase`, its issuer's erase by unit at `position`.
    pub fn erase(before: IssuerMark, position: u64, erase: &FamilyEraseEffect) -> Result<Self> {
        let effect = erase.encode()?;
        let closure = Self { link: ClosureLink { before, position, effect: Sha256::digest(&effect).into() }, effect };
        closure.check()?;
        Ok(closure)
    }

    fn check(&self) -> Result<IssuerMark> {
        if <[u8; 32]>::from(Sha256::digest(&self.effect)) != self.link.effect || self.link.before.issuer.is_nil() {
            return Err(fault("A family closure's bytes disagree with its link"));
        }
        FamilyEraseEffect::decode(&self.effect)?;
        self.link.after()
    }

    fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Writer::new();
        write_closure(&mut out, self);
        Ok(out.finish())
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let mut input = Reader::new(bytes);
        let closure = (|| {
            array(&mut input, 2)?;
            (input.str()? == CLOSURE_DOMAIN).then_some(())?;
            read_closure(&mut input)
        })()
        .filter(|_| input.finished())
        .ok_or_else(|| fault("A family closure is not canonical"))?;
        closure.check()?;
        Ok(closure)
    }
}

fn write_closure(out: &mut Writer, closure: &FamilyClosure) {
    out.array(2).str(CLOSURE_DOMAIN);
    write_link(out, closure)
}

fn write_link(out: &mut Writer, closure: &FamilyClosure) {
    let before = closure.link.before;
    out.array(3);
    out.array(3).bytes(before.issuer.as_bytes()).u64(before.position).bytes(&before.chain);
    out.u64(closure.link.position).bytes(&closure.effect);
}

fn read_closure(input: &mut Reader<'_>) -> Option<FamilyClosure> {
    array(input, 3)?;
    let before = decode_mark(input)?;
    let position = input.u64()?;
    let effect = input.bytes()?.to_vec();
    Some(FamilyClosure { link: ClosureLink { before, position, effect: Sha256::digest(&effect).into() }, effect })
}

/// The state one family revision commits. It begins at [`Self::genesis`], and [`Self::successor`] or a checked decode makes
/// every other, so its marks are those of the closures that the chain applied.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct FamilyState {
    /// Every issuer's newest mark at this revision, strictly ordered by issuer.
    issuer_marks: Vec<IssuerMark>,
    /// The retirement effects this revision introduces, strictly ordered.
    retired_effects: Vec<[u8; 32]>,
    /// The closures this revision applied, ordered by issuer and then position.
    closures: Vec<FamilyClosure>,
    /// The prepared source effects this revision registers, together with the exact seal operation in its header.
    source_registration: Option<[u8; 32]>,
}

impl FamilyState {
    pub fn issuer_marks(&self) -> &[IssuerMark] { &self.issuer_marks }
    pub fn retired_effects(&self) -> &[[u8; 32]] { &self.retired_effects }
    pub fn closures(&self) -> &[FamilyClosure] { &self.closures }
    pub fn source_registration(&self) -> Option<[u8; 32]> { self.source_registration }

    /// This state, registering the prepared source effects that `digest` names.
    pub(in crate::family_head) fn registering(self, digest: [u8; 32]) -> Self {
        Self { source_registration: Some(digest), ..self }
    }

    /// Whether this revision applied the closure of `issuer` at `position` with exactly these effect bytes.
    pub(in crate::family_head) fn applied(&self, issuer: Uuid, position: u64, effect: &[u8]) -> bool {
        self.closures.iter().any(|closure| {
            closure.link.before.issuer == issuer && closure.link.position == position && closure.effect.as_slice() == effect
        })
    }

    /// Whether this revision applied exactly `closures` and introduced exactly `retired_effects`, in whatever order they are
    /// given, and registered no source.
    fn introduced(&self, closures: &[FamilyClosure], retired_effects: &[[u8; 32]]) -> bool {
        self.source_registration.is_none()
            && self.closures.len() == closures.len() && closures.iter().all(|closure| self.closures.contains(closure))
            && self.retired_effects.iter().collect::<BTreeSet<_>>() == retired_effects.iter().collect::<BTreeSet<_>>()
    }

    /// The state a family is founded with: no issuer has closed anything and nothing is retired.
    pub fn genesis() -> Self {
        Self::default()
    }

    /// The state after `previous` that applies `closures` in order and introduces `retired_effects`.
    /// Each closure must continue its issuer's chain exactly from `previous` or from the closure before it.
    pub fn successor(previous: &Self, closures: Vec<FamilyClosure>, mut retired_effects: Vec<[u8; 32]>) -> Result<Self> {
        let mut marks = previous.issuer_marks.iter().map(|mark| (mark.issuer, *mark)).collect::<std::collections::BTreeMap<_, _>>();
        let mut ordered = closures;
        ordered.sort_by_key(|closure| (closure.link.before.issuer, closure.link.position));
        for closure in &ordered {
            let issuer = closure.link.before.issuer;
            let current = super::witness_step::closure_base(marks.get(&issuer).copied(), IssuerMark { issuer, position: 0, chain: [0; 32] });
            if closure.link.before != current {
                return Err(fault("A family closure does not continue its issuer's committed chain"));
            }
            marks.insert(issuer, closure.check()?);
        }
        retired_effects.sort_unstable();
        retired_effects.dedup();
        let state = Self {
            issuer_marks: marks.into_values().collect(), retired_effects, closures: ordered, source_registration: None,
        };
        state.check()?;
        Ok(state)
    }

    pub(in crate::family_head) fn issuer_mark(&self, issuer: Uuid) -> IssuerMark {
        self.issuer_marks.binary_search_by_key(&issuer, |mark| mark.issuer).ok()
            .and_then(|index| self.issuer_marks.get(index).copied())
            .unwrap_or(IssuerMark { issuer, position: 0, chain: [0; 32] })
    }

    fn check_closure_chain(&self) -> Result<(bool, std::collections::BTreeMap<Uuid, IssuerMark>)> {
        let mut newest = std::collections::BTreeMap::new();
        for closure in &self.closures {
            let after = closure.check()?;
            let prev = newest.insert(after.issuer, after);
            let ok = super::witness_step::closure_chain_continues(
                prev.is_some(),
                prev.is_some_and(|previous: IssuerMark| previous == closure.link.before),
            );
            if !ok {
                return Ok((false, newest));
            }
        }
        Ok((true, newest))
    }

    fn check(&self) -> Result<()> {
        let order_valid = super::witness_step::family_state_order_valid(
            self.issuer_marks.is_sorted_by(|a, b| a.issuer < b.issuer),
            self.issuer_marks.iter().any(|mark| mark.issuer.is_nil()),
            self.retired_effects.is_sorted_by(|a, b| a < b),
            self.closures.is_sorted_by(|a, b| {
                (a.link.before.issuer, a.link.position) < (b.link.before.issuer, b.link.position)
            }),
        );
        let (chain_valid, newest) = if order_valid {
            self.check_closure_chain()?
        } else {
            (false, std::collections::BTreeMap::new())
        };
        let marks_ok = newest.values().all(|after| self.issuer_marks.contains(after));
        Self::state_result(super::witness_step::family_state_verdict(order_valid, chain_valid, marks_ok))
    }

    fn state_result(verdict: super::witness_step::FamilyStateVerdict) -> Result<()> {
        match verdict {
            super::witness_step::FamilyStateVerdict::InvalidOrder => Err(fault("A family state has invalid ordering")),
            super::witness_step::FamilyStateVerdict::BrokenChain => Err(fault("A family state's closures do not chain within their issuer")),
            super::witness_step::FamilyStateVerdict::MarkMismatch => Err(fault("A family state's marks disagree with the closures it applied")),
            super::witness_step::FamilyStateVerdict::Valid => Ok(()),
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        self.check()?;
        let mut out = Writer::new();
        self.write(&mut out);
        Ok(out.finish())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut input = Reader::new(bytes);
        let state = Self::read(&mut input)
            .filter(|_| input.finished())
            .ok_or_else(|| fault("A family state is not canonical"))?;
        state.check()?;
        Ok(state)
    }

    /// The root a family header commits for exactly these bytes.
    pub fn root_of(bytes: &[u8]) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(STATE_ROOT);
        digest.update(bytes);
        digest.finalize().into()
    }

    pub fn root(&self) -> Result<[u8; 32]> {
        Ok(Self::root_of(&self.encode()?))
    }

    /// What recovery reads at this revision: every issuer's mark and the retirements the revision introduced.
    pub fn recovery_state(&self) -> CommittedRecoveryState {
        CommittedRecoveryState {
            issuer_marks: self.issuer_marks.iter().map(|mark| (mark.issuer, *mark)).collect(),
            retired_effects: self.retired_effects.clone(),
        }
    }

    fn write(&self, out: &mut Writer) {
        out.array(5).str(STATE_DOMAIN).array(self.issuer_marks.len() as u64);
        for mark in &self.issuer_marks {
            out.array(3).bytes(mark.issuer.as_bytes()).u64(mark.position).bytes(&mark.chain);
        }
        out.array(self.retired_effects.len() as u64);
        for effect in &self.retired_effects {
            out.bytes(effect);
        }
        self.write_closures(out);
    }

    fn write_closures(&self, out: &mut Writer) {
        out.array(self.closures.len() as u64);
        for closure in &self.closures {
            write_link(out, closure);
        }
        match self.source_registration {
            Some(digest) => out.bytes(&digest),
            None => out.null(),
        };
    }

    fn read(input: &mut Reader<'_>) -> Option<Self> {
        array(input, 5)?;
        (input.str()? == STATE_DOMAIN).then_some(())?;
        Some(Self {
            issuer_marks: list(input, decode_mark)?,
            retired_effects: list(input, fixed::<32>)?,
            closures: list(input, read_closure)?,
            source_registration: if input.absent()? {
                None
            } else {
                Some(fixed::<32>(input)?)
            },
        })
    }
}

/// One region's recovery medium: create-only objects, read back exactly.
/// An empty object is a tombstone and is never served.
#[derive(Clone)]
pub struct RegionalMedium {
    region: String,
    bucket: Arc<dyn Bucket>,
}

impl RegionalMedium {
    pub fn new(region: String, bucket: Arc<dyn Bucket>) -> Result<Self> {
        if region.is_empty() {
            return Err(fault("A regional recovery medium needs its region"));
        }
        Ok(Self { region, bucket })
    }

    pub fn region(&self) -> &str {
        &self.region
    }

    async fn confirm_exact(&self, key: &str, bytes: &[u8]) -> Result<()> {
        use super::witness_step::{immutable_create_step, ImmutableCreateOutcome};
        let stored = self.read(key).await?;
        match immutable_create_step(stored.is_some(), stored.as_deref() == Some(bytes)) {
            ImmutableCreateOutcome::Matched => Ok(()),
            ImmutableCreateOutcome::Diverged => Err(fault("A regional recovery object holds other bytes")),
            ImmutableCreateOutcome::Missing => Err(unavailable(&self.region, key, &RegisterError::Ambiguous)),
        }
    }

    /// Create `bytes` at `key` once. A put that lost or whose outcome is unknown counts only if the object now holds
    /// exactly these bytes.
    pub async fn create_exact(&self, key: &str, bytes: &[u8]) -> Result<()> {
        if bytes.is_empty() {
            return Err(fault("A regional recovery object cannot be empty"));
        }
        match self.bucket.put_if(key, Bytes::copy_from_slice(bytes), Condition::Absent).await {
            Ok(_) => Ok(()),
            Err(RegisterError::Lost | RegisterError::Ambiguous) => self.confirm_exact(key, bytes).await,
            Err(error) => Err(unavailable(&self.region, key, &error)),
        }
    }

    /// Create `bytes` at `key` unless an object already holds the name; the caller settles by reading back.
    pub async fn create(&self, key: &str, bytes: &[u8]) -> Result<()> {
        match self.bucket.put_if(key, Bytes::copy_from_slice(bytes), Condition::Absent).await {
            Ok(_) => Ok(()),
            Err(RegisterError::Lost) => Err(fault("A regional recovery object already holds this name")),
            Err(error) => Err(unavailable(&self.region, key, &error)),
        }
    }

    /// The exact bytes at `key`, or `None` when nothing was ever created there.
    pub async fn read(&self, key: &str) -> Result<Option<Vec<u8>>> {
        match self.bucket.get(key).await.map_err(|error| unavailable(&self.region, key, &error))? {
            Some((bytes, _)) if bytes.is_empty() => Err(Anomaly::from_code(
                public::MISSING_OBJECT.code(), "A regional recovery object was retired",
            )),
            Some((bytes, _)) => Ok(Some(bytes.to_vec())),
            None => Ok(None),
        }
    }

    /// The exact bytes at `key`; an absent object is definitively missing.
    pub async fn require(&self, key: &str) -> Result<Vec<u8>> {
        self.read(key).await?.ok_or_else(|| Anomaly::from_code(
            public::MISSING_OBJECT.code(), "A required regional recovery object is missing",
        ))
    }
}

fn unavailable(region: &str, key: &str, error: &RegisterError) -> Anomaly {
    Anomaly::from_code(KEY_HOME, format!("Regional recovery medium {region} did not settle {key}: {error:?}"))
}

/// One region's family material: the production [`FamilyMaterial`] and [`FamilyMaterialRead`].
pub struct RegionalFamilyMaterial {
    medium: RegionalMedium,
}

impl RegionalFamilyMaterial {
    pub fn new(medium: RegionalMedium) -> Self {
        Self { medium }
    }

    fn family_key(family: &FamilyAddress, kind: &str, digest: &[u8; 32]) -> String {
        format!("{ROOT}/{}/{}/{kind}/{}", family.domain, family.founder.simple(), hex_bytes(digest))
    }

    fn closure_key(after: IssuerMark) -> String {
        format!("{ROOT}/closures/{}/{:016x}-{}", after.issuer.simple(), after.position, hex_bytes(&after.chain))
    }

    /// Create the state's closures and then the state itself, before any header names its root.
    pub async fn stage(&self, family: &FamilyAddress, state: &FamilyState) -> Result<[u8; 32]> {
        for closure in &state.closures {
            let after = closure.check()?;
            self.medium.create_exact(&Self::closure_key(after), &closure.encode()?).await?;
        }
        let bytes = state.encode()?;
        let root = FamilyState::root_of(&bytes);
        self.medium.create_exact(&Self::family_key(family, "state", &root), &bytes).await?;
        Ok(root)
    }

    /// The committed state under `root`, checked against it.
    pub async fn state(&self, family: &FamilyAddress, root: [u8; 32]) -> Result<FamilyState> {
        let bytes = self.medium.require(&Self::family_key(family, "state", &root)).await?;
        if FamilyState::root_of(&bytes) != root {
            return Err(fault("Regional family state disagrees with its committed root"));
        }
        FamilyState::decode(&bytes)
    }

    /// The closures from `base` to `target` of one issuer, in chain order, opened by walking back from `target`.
    pub async fn closure_interval(&self, base: IssuerMark, target: IssuerMark) -> Result<Vec<ClosureReplay>> {
        if !super::witness_step::closure_interval_valid(base.issuer == target.issuer, base.position, target.position) {
            return Err(fault("A closure interval names two issuers or runs backwards"));
        }
        let mut interval = Vec::new();
        let mut current = target;
        while current != base {
            if current.position <= base.position {
                return Err(fault("A closure interval does not reach its base mark"));
            }
            let closure = self.open_closure(current).await?;
            current = closure.link.before;
            interval.push(ClosureReplay { link: closure.link, effect: closure.effect });
        }
        interval.reverse();
        Ok(interval)
    }

    async fn open_closure(&self, current: IssuerMark) -> Result<FamilyClosure> {
        let closure = FamilyClosure::decode(&self.medium.require(&Self::closure_key(current)).await?)?;
        if closure.link.after()? != current {
            return Err(fault("A stored closure does not produce the mark it is named by"));
        }
        Ok(closure)
    }
}

#[async_trait]
impl FamilyMaterialRead for RegionalFamilyMaterial {
    fn region(&self) -> &str {
        self.medium.region()
    }

    async fn read_registration(&self, certificate: &str) -> Result<Vec<u8>> {
        self.medium.require(&super::custody::RegionalCustody::registration_key(certificate)).await
    }

    async fn read_header(&self, family: &FamilyAddress, head: rtdb_recovery_proof::HeadIdentity) -> Result<Vec<u8>> {
        let bytes = self.medium.require(&Self::family_key(family, "header", &head.digest)).await?;
        let header = FamilyHeader::open(family, head, &bytes)?;
        self.state(family, header.state_root()).await?;
        Ok(bytes)
    }
}

#[async_trait]
impl FamilyMaterial for RegionalFamilyMaterial {
    async fn registered_shipments(&self) -> Result<Vec<(String, rtdb_recovery_proof::CertificateBody)>> {
        let prefix = rtdb_recovery_proof::REGISTRATION_PREFIX;
        let keys = self.medium.bucket.list(prefix).await.map_err(|error| unavailable(self.region(), prefix, &error))?;
        let mut records = Vec::with_capacity(keys.len());
        for (key, _) in keys {
            let bytes = self.medium.require(&key).await?;
            records.push(super::custody::open_registration(&key, &bytes)?);
        }
        Ok(records)
    }

    /// The state must be staged first; the header is then created under its digest.
    async fn prepare(&self, header: &FamilyHeader) -> Result<()> {
        self.state(header.family(), header.state_root()).await?;
        let key = Self::family_key(header.family(), "header", &header.identity().digest);
        self.medium.create_exact(&key, &header.encode()).await
    }

    /// Material is immutable and content-addressed, and a header that lost its compare is never read: the witness
    /// names only committed digests. This owner reclaims nothing.
    async fn settle(&self, _preparation: &ResolvedPreparation<'_>) -> Result<()> {
        Ok(())
    }
}

/// The production family-head owner: founds and advances families over the recovery witness and both regions'
/// material.
pub struct FamilyHeads {
    witness: Arc<dyn FamilyWitness>,
    serving: Arc<RegionalFamilyMaterial>,
    recovery: Arc<RegionalFamilyMaterial>,
}

impl FamilyHeads {
    pub fn new(
        witness: Arc<dyn FamilyWitness>, serving: Arc<RegionalFamilyMaterial>, recovery: Arc<RegionalFamilyMaterial>,
    ) -> Result<Self> {
        if serving.region() == recovery.region() {
            return Err(fault("Family heads need two regional placements"));
        }
        Ok(Self { witness, serving, recovery })
    }

    pub fn head(&self, family: FamilyAddress) -> Result<FamilyHead> {
        FamilyHead::new(family, self.witness.clone(), self.serving.clone(), self.recovery.clone())
    }

    /// The family's committed head, founding it at revision one with the genesis state if the witness has none.
    /// A concurrent founder's winning revision is adopted.
    pub async fn founded(&self, family: &FamilyAddress) -> Result<(Arc<FamilyHead>, FamilyHeader)> {
        let head = Arc::new(self.head(family.clone())?);
        if self.witness.read_index(family).await?.is_none() {
            let genesis = FamilyState::genesis();
            let root = self.stage(family, &genesis).await?;
            let header = FamilyHeader::successor(family.clone(), None, founding(family), root)?;
            head.commit(&header).await?;
        }
        let current = head.read().await?;
        Ok((head, current))
    }

    /// Commit the successor that applies `closures` and introduces `retired_effects` over the committed head.
    ///
    /// A call that repeats a committed one, in its operation, its closures and its retired effects, answers the revision of
    /// that one and commits nothing, however many revisions followed. So a caller that never read the outcome asks again.
    /// Without closures nothing but the operation tells a repeat from a new call: a new one needs an operation of its own.
    pub async fn advance(
        &self, family: &FamilyAddress, operation: [u8; 32], closures: Vec<FamilyClosure>, retired_effects: Vec<[u8; 32]>,
    ) -> Result<AdvanceOutcome> {
        let (head, current) = self.founded(family).await?;
        let previous = self.committed_state(&current).await?;
        if let Some(applied) = self.repeated(&head, &current, &previous, operation, &closures, &retired_effects).await? {
            return Ok(AdvanceOutcome::Committed(applied));
        }
        let next = FamilyState::successor(&previous, closures, retired_effects)?;
        let header = self.prepare_successor(&current, operation, &next).await?;
        head.commit(&header).await
    }

    /// The committed revision that made exactly this advance. Closures name it by the mark that they reach. Without any, each
    /// revision is read back from the tip.
    async fn repeated(
        &self, home: &FamilyHead, tip: &FamilyHeader, state: &FamilyState, operation: [u8; 32], closures: &[FamilyClosure],
        retired_effects: &[[u8; 32]],
    ) -> Result<Option<HeadIdentity>> {
        if let Some(closure) = closures.first() {
            return self.repeated_closure(home, tip, state, operation, closure, closures, retired_effects).await;
        }
        self.repeated_retirement(home, tip, operation, closures, retired_effects).await
    }

    async fn repeated_retirement(
        &self, home: &FamilyHead, tip: &FamilyHeader, operation: [u8; 32], closures: &[FamilyClosure], retired_effects: &[[u8; 32]],
    ) -> Result<Option<HeadIdentity>> {
        let mut header = tip.clone();
        loop {
            if header.operation() == operation && self.committed_state(&header).await?.introduced(closures, retired_effects) {
                return Ok(Some(header.identity()));
            }
            let Some(before) = header.predecessor() else { return Ok(None) };
            header = home.open_witnessed(before).await?;
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn repeated_closure(
        &self, home: &FamilyHead, tip: &FamilyHeader, state: &FamilyState, operation: [u8; 32],
        closure: &FamilyClosure, closures: &[FamilyClosure], retired_effects: &[[u8; 32]],
    ) -> Result<Option<HeadIdentity>> {
        let (issuer, position) = (closure.link.before.issuer, closure.link.position);
        if state.issuer_mark(issuer).position < position { return Ok(None); }
        let (header, state) = self.first_reaching(home, tip, issuer, position).await?;
        let same = header.operation() == operation && state.introduced(closures, retired_effects);
        Ok(same.then(|| header.identity()))
    }

    /// The first revision whose mark of `issuer` reaches `position`, which the one at `tip` does. Marks only advance, so
    /// the revisions between need not all be read.
    pub(in crate::family_head) async fn first_reaching(
        &self, home: &FamilyHead, tip: &FamilyHeader, issuer: Uuid, position: u64,
    ) -> Result<(FamilyHeader, FamilyState)> {
        let mut reached = (tip.clone(), self.committed_state(tip).await?);
        let mut first = 2;
        while first < reached.0.identity().revision {
            let revision = first + (reached.0.identity().revision - first) / 2;
            let identity = home.witness.committed_at(&home.family, revision).await?;
            if identity.revision != revision {
                return Err(fault("Family witness returned a different journal revision"));
            }
            let header = home.open_witnessed(identity).await?;
            let state = self.committed_state(&header).await?;
            if state.issuer_mark(issuer).position < position { first = revision + 1; } else { reached = (header, state); }
        }
        Ok(reached)
    }

    /// Stage the exact successor of the head used for admission, leaving the witness compare to the caller.
    pub(in crate::family_head) async fn prepare_successor(
        &self, current: &FamilyHeader, operation: [u8; 32], next: &FamilyState,
    ) -> Result<FamilyHeader> {
        let root = self.stage(current.family(), next).await?;
        FamilyHeader::successor(current.family().clone(), Some(current.identity()), operation, root)
    }

    /// The state the committed `header` names, from the serving region or else the recovery region. Each region checks its
    /// bytes against the root in `header`, so the fallback serves that exact state or nothing.
    pub async fn committed_state(&self, header: &FamilyHeader) -> Result<FamilyState> {
        match self.serving.state(header.family(), header.state_root()).await {
            Ok(state) => Ok(state),
            Err(_) => self.recovery.state(header.family(), header.state_root()).await,
        }
    }

    async fn stage(&self, family: &FamilyAddress, state: &FamilyState) -> Result<[u8; 32]> {
        let (serving, recovery) = futures::try_join!(self.serving.stage(family, state), self.recovery.stage(family, state))?;
        if serving != recovery {
            return Err(fault("The two regions staged different family states"));
        }
        Ok(serving)
    }
}

fn founding(family: &FamilyAddress) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(FOUNDING);
    digest.update((family.domain.as_str().len() as u64).to_be_bytes());
    digest.update(family.domain.as_str().as_bytes());
    digest.update(family.founder.as_bytes());
    digest.finalize().into()
}

#[cfg(test)]
mod tests;
