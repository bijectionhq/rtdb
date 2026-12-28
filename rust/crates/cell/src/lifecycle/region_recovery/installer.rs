//! The commissioned regional replacement installer on the partner Cell.
//!
//! Each declared loss imports a source database into exactly one replacement database, once.
//! The replacement Cell's Control registers hold that mapping: the replacement's source claim is created first. Once its id is
//! known to be free and held against every other birth, the source database's import record is created, which settles from
//! claimed to installed with the signed birth receipt. [`super::import_run`] decides the order of these acts.
//! An exact retry returns the recorded receipt, and any other fence, replacement or certified cut is refused.
//! The replacement's storage is born on the Cell's designated recovery node ([`super::partner`]); this Control owns
//! the records, the signed receipt and the admission.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod installer_step;

use std::{convert::Infallible, sync::Arc};

use async_trait::async_trait;
use rtdb_cell_records::records::ControlFamily;
use rtdb_cell_registers::records::{Cell, ControlRecords, Db, PoolReference};
use rtdb_crypto::{PublicKey, Signer};
use rtdb_effects::plan::drive;
use rtdb_history::lineage::ForkPoint;
use rtdb_recovery_proof::{
    cell::{CellRecoveryView, DeclaredLossBirth}, verified::VerifiedCellCut, failover::{Failover, SignedFailover},
    replaced::{CertifiedControl, DestroyedRegion, ReplacedRegion, SignedDestroyedRegion},
};
use rtdb_dr_recovery::family_head::recovery::image::{CertifiedImage, ImageBinding};
use rtdb_keys::keyrings::LineageKey;
use rtdb_register_schema::register::RegisterKey;
use rtdb_store::register::{CasOutcome, Expected, Register, RegisterStore, Tag, Tagged};
use rtdb_value::{error::{Anomaly, ConflictKind, Kind, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    ImportIntent,
    history::BornReplacement,
    import_run::{self, Found, Given, Told, Why},
    release_run,
};

/// The replacement's birth records in this Cell's Control.
#[async_trait]
pub trait ReplacementHistory: Send + Sync {
    /// Whether no database of this Cell has the id of `replacement` or had it.
    async fn is_free(&self, replacement: Uuid) -> Result<bool>;

    /// Reserve the route of the replacement of `intent`, once a timer stands that ends it after `images_end`. From then on no other birth is recorded under its id. A repeat finds the same
    /// reservation.
    async fn reserve(&self, intent: &ImportIntent, images_end: Timestamp) -> Result<()>;

    /// The reservation that an import holds for `replacement`, while its route is not published.
    async fn reserved(&self, replacement: Uuid) -> Result<Option<PoolReference>>;

    /// Whether the id is spent, so that no birth gets it any more.
    async fn is_spent(&self, replacement: Uuid) -> Result<bool>;

    /// Has the witness of the lost Cell give up the replacement of `order`, whose id is spent. `Some` is the replacement that it
    /// names on, and then nothing changed.
    async fn give_up(&self, order: &ReleaseOrder) -> Result<Option<Uuid>>;

    /// Give up exactly the reservation `held` of a `replacement` that no import is bound to. Idempotent.
    async fn release(&self, replacement: Uuid, held: &PoolReference) -> Result<()>;

    /// Have the designated recovery node bear `intent.replacement` as the `SucceedsLoss { lost: source, start:
    /// At(point) }` successor at the certified cut, from the source's checked image, then record the birth and
    /// re-establish its family founder. The born replacement stays unservable until [`Self::admit`].
    /// An exact retry for the same replacement, source and point returns the committed birth digest of the first.
    async fn bear(&self, intent: &ImportIntent) -> Result<[u8; 32]>;

    /// This Control as its Cell's trust history names it now. The key is that of the installer's signer.
    async fn certify(&self) -> Result<CertifiedControl>;

    /// The key of a Control of this Cell that signed earlier, checked at the trust revision it names.
    async fn certified_key(&self, control: &CertifiedControl) -> Result<PublicKey>;

    /// Sign an operator's statement that a replaced Cell is destroyed, as this Cell's Control.
    async fn sign_destroyed(&self, destroyed: DestroyedRegion) -> Result<SignedDestroyedRegion>;

    /// Let the born replacement serve once its signed receipt is durable. Idempotent.
    async fn admit(&self, source: rtdb_storage_encoding::coord::TimedCut, proof: &DeclaredLossBirth) -> Result<()>;
}

/// One birth in the designated recovery node's storage plane.
pub struct ReplacementBirth<'a> {
    pub source: Uuid,
    /// The lost Cell, whose own copies of the family no pass of this Cell can reach.
    pub lost: &'a ReplacedRegion,
    pub replacement: Uuid,
    /// The certified logical cut of the lost database, which the replacement's history begins from.
    pub point: ForkPoint,
    /// The database certificate, inventoried base and certified cut the checked image was opened against.
    pub binding: ImageBinding,
    pub image: &'a CertifiedImage,
    /// The source fork family's lineage key, which the replacement inherits under this Cell's key home.
    pub lineage: &'a LineageKey,
}

/// A signed birth receipt and the Control that signed it. An import can be retried after that Control's key was replaced,
/// so a retry checks the receipt under the key of its signer and not under its own.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InstalledBirth {
    pub proof: DeclaredLossBirth,
    pub control: CertifiedControl,
}

/// The durable record of one import, keyed by the source Cell and database.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub enum ImportRecord {
    Claimed(ImportIntent),
    Installed(InstalledBirth),
    /// An operator freed the source from the replacement of this intent, whose id was spent before its birth. The next import
    /// binds the source to another replacement.
    Released(ImportIntent),
}

/// The replacement database's one source, which never changes.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReplacementClaim {
    pub source_cell: String,
    pub source: Uuid,
    pub standing: ClaimStanding,
}

/// Whether the source may be bound to the replacement of a claim.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub enum ClaimStanding {
    /// Nobody judged the id since its route was reserved.
    Open,
    /// The id was free while its route was reserved for this import.
    Vouched,
    /// The id is used, or the source went to another replacement. No import binds it any more. `reservation` is the one that the
    /// import held then, and every attempt gives up that one alone.
    GivenBack { reservation: Option<PoolReference> },
}

impl ClaimStanding {
    fn state(&self) -> installer_step::Claim {
        match self {
            Self::Open => installer_step::Claim::Open,
            Self::Vouched => installer_step::Claim::Vouched,
            Self::GivenBack { .. } => installer_step::Claim::Returned,
        }
    }
}

impl ReplacementClaim {
    fn names(&self, intent: &ImportIntent) -> bool {
        installer_step::source_matches(self.source == intent.source, self.source_cell == intent.fence.loss.source_cell)
    }
}

impl ImportRecord {
    fn replacement(&self) -> Uuid {
        match self {
            Self::Claimed(held) | Self::Released(held) => held.replacement,
            Self::Installed(InstalledBirth { proof, .. }) => proof.binding.replacement_database,
        }
    }

    fn matches(&self, intent: &ImportIntent) -> bool {
        match self {
            Self::Claimed(held) => held == intent,
            Self::Installed(InstalledBirth { proof, .. }) =>
                proof.binding == intent.bind_birth(proof.binding.replacement_birth_digest),
            Self::Released(_) => false,
        }
    }

    fn lookup(&self, intent: &ImportIntent) -> installer_step::Lookup {
        let same = self.replacement() == intent.replacement;
        installer_step::lookup(matches!(self, Self::Released(_)), same, same && self.matches(intent))
    }

    fn installed(self) -> Option<InstalledBirth> {
        match self {
            Self::Claimed(_) | Self::Released(_) => None,
            Self::Installed(installed) => Some(installed),
        }
    }
}

/// A claim changes at most twice after it is created, so a write loses against that many others.
const CLAIM_ATTEMPTS: usize = 3;

type Heard<H> = Told<Tagged<ReplacementClaim>, Tag, H, InstalledBirth, Anomaly>;

/// Control registers of this replacement Cell for regional imports.
#[derive(Clone)]
pub struct RegionImports {
    cell: String,
    imports: Register<ImportRecord>,
    claims: Register<ReplacementClaim>,
    records: ControlRecords,
}

impl RegionImports {
    pub fn new(store: RegisterStore, cell: String) -> Self {
        let family = ControlFamily::RegionImport.declaration();
        Self { cell, imports: Register::new(store.clone(), family), claims: Register::new(store.clone(), family), records: ControlRecords::on(store) }
    }

    fn import_key(&self, source_cell: &str, source: Uuid) -> Result<RegisterKey> {
        let source = source.simple().to_string();
        self.imports.key(&self.cell, &["source", source_cell, source.as_str()])
    }

    fn claim_key(&self, replacement: Uuid) -> Result<RegisterKey> {
        let replacement = replacement.simple().to_string();
        self.claims.key(&self.cell, &["replacement", replacement.as_str()])
    }

    /// Restore follows the immutable replacement claim back to the signed Control record.
    pub async fn restore_birth(&self, birth: rtdb_history::lineage::ForkedBirth, birth_pool: &str) -> Result<DeclaredLossBirth> {
        self.open_admitted_birth(birth, birth_pool).await.map_err(Anomaly::with_prior_use_unknown)
    }

    async fn open_admitted_birth(&self, birth: rtdb_history::lineage::ForkedBirth, birth_pool: &str) -> Result<DeclaredLossBirth> {
        let replacement = birth.child().uuid();
        let claim = self.claims.read(&self.claim_key(replacement)?).await?.ok_or_else(unsettled)?.value;
        let key = self.import_key(&claim.source_cell, claim.source)?;
        let InstalledBirth { proof, .. } =
            self.imports.read(&key).await?.and_then(|record| record.value.installed()).ok_or_else(unsettled)?;
        let binding = &proof.binding;
        let point = birth.point().ok_or_else(another_import)?;
        let source = installer_step::source_matches(binding.source_database == claim.source, binding.fence.loss.source_cell == claim.source_cell);
        if !installer_step::binding_matches(binding.replacement_database == replacement, source, binding.fence.loss.replacement_cell == self.cell)
            || !installer_step::cut_matches(
                point.cut.basis.database_id() == claim.source.into_bytes(), point.cut.basis.version().0 == binding.covered_version,
                birth.imported_root() == Some(binding.replacement_birth_digest),
            )
        {
            return Err(another_import());
        }
        let db = Db(replacement);
        let cell = Cell::new(self.cell.as_str());
        let births = Register::new(self.records.store().clone(), ControlFamily::RegionImport.declaration());
        let key = BornReplacement::key(&births, &self.cell, replacement)?;
        let born = births.read(&key).await?.ok_or_else(unsettled)?.value;
        let named = self.records.named(&cell, db).await?.ok_or_else(unsettled)?.value;
        let route = self.records.read_route(&cell, db).await?.ok_or_else(unsettled)?.value;
        // A move changes placement while preserving the original incarnation.
        if !installer_step::origin_matches(born.source == claim.source, born.version == binding.covered_version, born.time == point.cut.system_time)
            || !installer_step::birth_matches(
                born.committed_birth_digest == binding.replacement_birth_digest, born.terms() == birth.terms(), named == born.named(replacement),
            )
            || !installer_step::route_matches(
                born.enrollment.pool().as_str() == birth_pool, route.database == db, route.incarnation == born.enrollment.incarnation(),
            )
        {
            return Err(another_import());
        }
        Ok(proof)
    }

    /// The import record of this intent's source database, refusing one bound to any other import.
    async fn read(&self, intent: &ImportIntent) -> Result<Option<Tagged<ImportRecord>>> {
        let current = self.imports.read(&self.import_key(&intent.fence.loss.source_cell, intent.source)?).await
            .map_err(Anomaly::with_prior_use_unknown)?;
        match current {
            Some(record) if !record.value.matches(intent) => Err(another_import()),
            current => Ok(current),
        }
    }

    /// What the source's record says to this intent. The replacement of an installed import has to be claimed for this source.
    async fn look(&self, intent: &ImportIntent) -> Result<Found<Tag, InstalledBirth>> {
        let key = self.import_key(&intent.fence.loss.source_cell, intent.source)?;
        let Some(Tagged { value, tag }) = self.imports.read(&key).await.map_err(Anomaly::with_prior_use_unknown)? else {
            return Ok(Found::Nothing);
        };
        use installer_step::Lookup;
        match value.lookup(intent) {
            Lookup::Nothing => return Ok(Found::Nothing),
            Lookup::Elsewhere => return Ok(Found::Elsewhere),
            Lookup::Otherwise => return Ok(Found::Otherwise),
            Lookup::Bound => {}
        }
        Ok(match value.installed() {
            None => Found::Bound(tag),
            Some(installed) => {
                self.require_claimed(intent).await?;
                Found::Installed(installed)
            }
        })
    }

    async fn require_claimed(&self, intent: &ImportIntent) -> Result<()> {
        let key = self.claim_key(intent.replacement)?;
        let claim = self.claims.read(&key).await.map_err(Anomaly::with_prior_use_unknown)?.ok_or_else(unsettled)?;
        if !claim.value.names(intent) { return Err(another_import().with_prior_use_unknown()); }
        Ok(())
    }

    /// Claims the replacement for the source of `intent`, or reads the claim that stands.
    async fn take<H>(&self, intent: &ImportIntent) -> Result<Heard<H>> {
        let claim = ReplacementClaim {
            source_cell: intent.fence.loss.source_cell.clone(), source: intent.source, standing: ClaimStanding::Open,
        };
        let key = self.claim_key(intent.replacement)?;
        if let CasOutcome::Applied(tag) = self.claims.create(&key, &claim).await? {
            return Ok(Told::Taken(Tagged { value: claim, tag }));
        }
        let held = self.claims.read(&key).await?.ok_or_else(unsettled)?;
        use installer_step::Take;
        Ok(match installer_step::take_claim(held.value.names(intent), held.value.standing.state()) {
            Take::OtherSource => Told::OtherSource,
            Take::TakenBack => Told::TakenBack,
            Take::Held => Told::Taken(held),
        })
    }

    async fn vouch<H>(&self, intent: &ImportIntent, claim: Tagged<ReplacementClaim>) -> Result<Heard<H>> {
        if claim.value.standing == ClaimStanding::Vouched { return Ok(Told::Vouched); }
        let key = self.claim_key(intent.replacement)?;
        let vouched = ReplacementClaim { standing: ClaimStanding::Vouched, ..claim.value };
        if let CasOutcome::Applied(_) = self.claims.cas(Expected::held(&claim.tag), &vouched).await? { return Ok(Told::Vouched); }
        match self.claims.read(&key).await?.map(|held| held.value.standing) {
            Some(ClaimStanding::Vouched) => Ok(Told::Vouched),
            Some(ClaimStanding::GivenBack { .. }) => Ok(Told::TakenBack),
            Some(ClaimStanding::Open) | None => Err(unsettled()),
        }
    }

    /// Records that no import binds the replacement any more. A claim that was vouched for ends only once the source went to
    /// another replacement, since an attempt may be about to bind it.
    async fn give_back(&self, history: &dyn ReplacementHistory, intent: &ImportIntent, why: Why) -> Result<Given> {
        let key = self.claim_key(intent.replacement)?;
        for _ in 0..CLAIM_ATTEMPTS {
            let Some(held) = self.claims.read(&key).await?.filter(|held| held.value.names(intent)) else { return Ok(Given::Nothing) };
            if let Some(result) = self.return_held(history, intent, held, why).await? { return Ok(result); }
        }
        Err(unsettled())
    }

    async fn return_held(
        &self, history: &dyn ReplacementHistory, intent: &ImportIntent, held: Tagged<ReplacementClaim>, why: Why,
    ) -> Result<Option<Given>> {
        use installer_step::Return;
        match installer_step::return_claim(held.value.standing.state(), matches!(why, Why::Elsewhere)) {
            Return::AlreadyBack => return Ok(Some(Given::Back)),
            Return::Keep => return Ok(Some(Given::Vouched)),
            Return::Release => {}
        }
        // The reservation belongs to this import only while its claim still stands.
        let reservation = history.reserved(intent.replacement).await?;
        let given = ReplacementClaim { standing: ClaimStanding::GivenBack { reservation }, ..held.value };
        Ok(match self.claims.cas(Expected::held(&held.tag), &given).await? {
            CasOutcome::Applied(_) => Some(Given::Back),
            CasOutcome::Conflict => None,
        })
    }

    /// The reservation that the claim of `intent` gave back.
    async fn given(&self, intent: &ImportIntent) -> Result<Option<PoolReference>> {
        let claim = self.claims.read(&self.claim_key(intent.replacement)?).await?.filter(|held| held.value.names(intent));
        Ok(match claim.map(|held| held.value.standing) {
            Some(ClaimStanding::GivenBack { reservation }) => reservation,
            Some(ClaimStanding::Open | ClaimStanding::Vouched) | None => None,
        })
    }

    /// Creates the source's record, or reads the one that stands. A source that was freed from another replacement is bound anew.
    async fn bind(&self, intent: &ImportIntent) -> Result<Found<Tag, InstalledBirth>> {
        let key = self.import_key(&intent.fence.loss.source_cell, intent.source)?;
        let claimed = ImportRecord::Claimed(intent.clone());
        if let CasOutcome::Applied(tag) = self.imports.create(&key, &claimed).await? {
            return Ok(Found::Bound(tag));
        }
        if let Some(Tagged { value: ImportRecord::Released(given), tag }) = self.imports.read(&key).await?
            && installer_step::rebind_allowed(given.replacement == intent.replacement)
            && let CasOutcome::Applied(tag) = self.imports.cas(Expected::held(&tag), &claimed).await?
        {
            return Ok(Found::Bound(tag));
        }
        self.look(intent).await
    }

    /// What the source's record says to an operator who frees it from the replacement of `order`.
    async fn releasable(&self, order: &ReleaseOrder) -> Result<release_run::Found<Tagged<ImportRecord>>> {
        use release_run::Found;
        let Some(record) = self.imports.read(&self.import_key(&order.source_cell, order.source)?).await? else {
            return Ok(Found::Nothing);
        };
        Ok(match &record.value {
            ImportRecord::Installed(_) => Found::Installed,
            ImportRecord::Claimed(held) if order.names(held) => Found::Open(record),
            ImportRecord::Released(held) if order.names(held) => Found::Freed(record),
            ImportRecord::Claimed(_) | ImportRecord::Released(_) => Found::Other,
        })
    }

    /// Frees the source of `record`, if that still stands. `None` says that it changed.
    async fn free(&self, record: Tagged<ImportRecord>) -> Result<Option<Tagged<ImportRecord>>> {
        let Tagged { value, tag } = record;
        let ImportRecord::Claimed(intent) = value else { return Err(unsettled()) };
        let value = ImportRecord::Released(intent);
        Ok(match self.imports.cas(Expected::held(&tag), &value).await? {
            CasOutcome::Applied(tag) => Some(Tagged { value, tag }),
            CasOutcome::Conflict => None,
        })
    }

    /// Settle the claimed record with its signed receipt, or return the receipt an earlier attempt settled.
    async fn settle(&self, intent: &ImportIntent, observed: &Tag, receipt: InstalledBirth) -> Result<InstalledBirth> {
        let key = self.import_key(&intent.fence.loss.source_cell, intent.source)?;
        let record = ImportRecord::Installed(receipt.clone());
        let outcome = self.imports.cas(Expected::held(observed.at(&key)?), &record).await;
        if matches!(outcome, Ok(CasOutcome::Applied(_))) {
            return Ok(receipt);
        }
        // A conflict or a lost response may have the same durable winner.
        // Never repeat the swap or substitute a different installed root.
        match self.read(intent).await?.and_then(|current| current.value.installed()) {
            Some(winner) if winner.proof.binding == receipt.proof.binding => Ok(winner),
            Some(_) => Err(another_import()),
            None => Err(outcome.err().unwrap_or_else(unsettled)),
        }
    }
}

/// An operator's order to free `source` from `replacement`, to which an import under the loss `operation` bound it.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseOrder {
    pub source_cell: String,
    pub operation: Uuid,
    pub source: Uuid,
    pub replacement: Uuid,
}

impl ReleaseOrder {
    fn names(&self, intent: &ImportIntent) -> bool {
        installer_step::release_matches(
            installer_step::source_matches(intent.source == self.source, intent.fence.loss.source_cell == self.source_cell),
            intent.replacement == self.replacement, intent.fence.loss.operation == self.operation,
        )
    }
}

/// Settles the signed birth separately from making it reachable through Control.
pub struct RegionalReplacementInstaller {
    imports: RegionImports,
    history: Arc<dyn ReplacementHistory>,
    signer: Arc<dyn Signer>,
}

impl RegionalReplacementInstaller {
    pub fn new(imports: RegionImports, history: Arc<dyn ReplacementHistory>, signer: Arc<dyn Signer>) -> Self {
        Self { imports, history, signer }
    }

    pub(super) async fn sign_destroyed(&self, destroyed: DestroyedRegion) -> Result<SignedDestroyedRegion> {
        self.history.sign_destroyed(destroyed).await
    }

    /// The key of this Control now.
    #[cfg(test)]
    fn control_key(&self) -> &PublicKey {
        self.signer.public_key()
    }

    /// The key that signed `proof`, or `None` where `proof` is not the receipt that this import settled with.
    pub(super) async fn signer_of(&self, intent: &ImportIntent, proof: &DeclaredLossBirth) -> Result<Option<PublicKey>> {
        match self.recorded(intent).await? {
            Some(installed) if installed.proof == *proof => Ok(Some(self.history.certified_key(&installed.control).await?)),
            _ => Ok(None),
        }
    }

    pub(super) async fn admit(
        &self, intent: &ImportIntent, cut: &VerifiedCellCut<'_>, view: &CellRecoveryView,
        digest: [u8; 32], proof: DeclaredLossBirth,
    ) -> Result<DeclaredLossBirth> {
        if proof.binding != intent.bind_birth(digest) {
            return Err(another_import());
        }
        // ImportedHistory compares the signed digest with the independently recorded birth.
        let signer = self.signer_of(intent, &proof).await?.ok_or_else(another_import)?;
        proof.verify(cut, view, &self.imports.cell, intent.replacement, digest, &signer)?;
        let certified = cut.database(intent.source)?;
        let source = rtdb_storage_encoding::coord::TimedCut {
            basis: rtdb_storage_encoding::coord::Cut::new(intent.source.into_bytes(), certified.covered_version),
            system_time: certified.covered_time,
        };
        self.history.admit(source, &proof).await?;
        Ok(proof)
    }

    #[cfg(test)]
    pub(super) async fn installed(&self, intent: &ImportIntent) -> Result<Option<DeclaredLossBirth>> {
        Ok(self.recorded(intent).await?.map(|installed| installed.proof))
    }

    async fn recorded(&self, intent: &ImportIntent) -> Result<Option<InstalledBirth>> {
        let Some(installed) = self.imports.read(intent).await?.and_then(|record| record.value.installed()) else {
            return Ok(None);
        };
        self.imports.require_claimed(intent).await?;
        Ok(Some(installed))
    }

    pub(super) async fn install(&self, intent: &ImportIntent, cut: &VerifiedCellCut<'_>) -> Result<DeclaredLossBirth> {
        let certified = cut.database(intent.source)?;
        if !certified.is_taken_over_at(intent.covered_position, intent.covered_version)
            || certified.certificate_digest != intent.database_certificate_digest
        {
            return Err(another_import());
        }
        let port = |act| async move {
            Ok::<_, Infallible>(self.import_act(intent, cut, act).await.unwrap_or_else(Told::Failed))
        };
        let Ok(end) = drive(import_run::begin(), port).await;
        end.map(|installed| installed.proof).map_err(|unfinished| not_installed(intent.replacement, unfinished))
    }

    /// Carries out one act of the import. An error says nothing of whether a write landed.
    async fn import_act(
        &self, intent: &ImportIntent, cut: &VerifiedCellCut<'_>, act: import_run::Act<Tagged<ReplacementClaim>, Tag, [u8; 32]>,
    ) -> Result<Heard<[u8; 32]>> {
        use import_run::Act;
        Ok(match act {
            Act::Look | Act::Again => Told::Found(self.imports.look(intent).await?),
            Act::Take => self.imports.take(intent).await?,
            Act::Vouch(claim) => self.imports.vouch(intent, claim).await?,
            Act::GiveBack(why) => Told::Given(self.imports.give_back(self.history.as_ref(), intent, why).await?),
            Act::Bind => Told::Found(self.imports.bind(intent).await?),
            act => self.birth_act(intent, cut, act).await?,
        })
    }

    /// Carries out an act on the replacement itself. [`Self::import_act`] takes every act on the registers of the import.
    async fn birth_act(
        &self, intent: &ImportIntent, cut: &VerifiedCellCut<'_>, act: import_run::Act<Tagged<ReplacementClaim>, Tag, [u8; 32]>,
    ) -> Result<Heard<[u8; 32]>> {
        use import_run::Act;
        let replacement = intent.replacement;
        Ok(match act {
            Act::Check => Told::Free(self.history.is_free(replacement).await?),
            Act::Reserve(claim) => {
                self.history.reserve(intent, cut.database(intent.source)?.bucket.expires_at).await?;
                Told::Reserved(claim)
            }
            Act::Vet(claim) => Told::Vetted { claim, free: self.history.is_free(replacement).await? },
            Act::Release => {
                self.release_reservation(intent).await?;
                Told::Released
            }
            Act::Bear(bound) => Told::Born { bound, born: self.history.bear(intent).await? },
            Act::Settle { bound, born } => self.settle_birth(intent, cut, bound, born).await?,
            Act::Look | Act::Again | Act::Take | Act::Vouch(_) | Act::GiveBack(_) | Act::Bind => return Err(unsettled()),
        })
    }

    /// This Control as the trust history of its Cell names it, which is under the key that it signs with.
    async fn certified(&self) -> Result<CertifiedControl> {
        let control = self.history.certify().await?;
        if control.spki != self.signer.spki() {
            return Err(Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, "The trust history names another key than that of this Control"));
        }
        Ok(control)
    }

    pub(super) fn sign_cut(&self, cut: &rtdb_recovery_proof::failover::CutObservation) -> Result<Vec<u8>> {
        rtdb_crypto::signed::Signed::sign(cut, self.signer.as_ref())?.into_detached()
    }

    pub(super) async fn sign_failover(&self, failover: Failover) -> Result<SignedFailover> {
        self.certified().await?;
        failover.sign(self.signer.as_ref())
    }

    async fn settle_birth(&self, intent: &ImportIntent, cut: &VerifiedCellCut<'_>, bound: Tag, born: [u8; 32]) -> Result<Heard<[u8; 32]>> {
        let control = self.certified().await?;
        let proof = intent.bind_birth(born).sign(cut, self.signer.as_ref())?;
        Ok(Told::Settled(self.imports.settle(intent, &bound, InstalledBirth { proof, control }).await?))
    }
}

impl RegionalReplacementInstaller {
    /// Frees the source of `order` from a replacement that can never be born, so that it can be imported under another id. `view`
    /// is the source Cell's witness. The order of the acts is [`release_run`]'s.
    pub(super) async fn release(&self, order: &ReleaseOrder) -> Result<()> {
        let port = |act| async move {
            Ok::<_, Infallible>(self.release_act(order, act).await.unwrap_or_else(release_run::Told::Failed))
        };
        let Ok(end) = drive(release_run::begin(), port).await;
        end.map_err(|unfinished| match unfinished {
            release_run::Unfinished::Refused(why) => not_released(order, why),
            release_run::Unfinished::Failed { why, wrote: false } => why,
            release_run::Unfinished::Failed { why, wrote: true } => why.with_prior_use_unknown(),
            release_run::Unfinished::Unsettled => unsettled(),
        })
    }

    /// Carries out one act of the release. An error says nothing of whether a write landed.
    async fn release_act(
        &self, order: &ReleaseOrder, act: release_run::Act<Tagged<ImportRecord>>,
    ) -> Result<release_run::Told<Tagged<ImportRecord>, Anomaly>> {
        use release_run::{Act, Told};
        Ok(match act {
            Act::Look => Told::Found(self.imports.releasable(order).await?),
            Act::Slot(record) => Told::Slot { record, spent: self.history.is_spent(order.replacement).await? },
            Act::Witness(record) => Told::Witness {
                record, names: self.history.give_up(order).await?.is_some(),
            },
            Act::Free(record) => self.imports.free(record).await?.map_or(Told::Moved, Told::Freed),
            Act::Return(record) => {
                let ImportRecord::Released(intent) = &record.value else { return Err(unsettled()) };
                self.imports.give_back(self.history.as_ref(), intent, Why::Elsewhere).await?;
                self.release_reservation(intent).await?;
                Told::Returned
            }
        })
    }

    async fn release_reservation(&self, intent: &ImportIntent) -> Result<()> {
        if let Some(held) = self.imports.given(intent).await? {
            self.history.release(intent.replacement, &held).await?;
        }
        Ok(())
    }
}

fn not_installed(replacement: Uuid, unfinished: import_run::Unfinished<Anomaly>) -> Anomaly {
    use import_run::Unfinished;
    match unfinished {
        Unfinished::Refused(Why::Used) => used_id(replacement),
        Unfinished::Refused(Why::Elsewhere) => another_import(),
        Unfinished::Overtaken => overtaken(replacement),
        Unfinished::Failed { why, wrote: false } => why,
        Unfinished::Failed { why, wrote: true } => why.with_prior_use_unknown(),
        Unfinished::Unsettled => unsettled(),
    }
}

fn not_released(order: &ReleaseOrder, why: release_run::Why) -> Anomaly {
    use release_run::Why;
    let ReleaseOrder { source, replacement, operation, source_cell } = order;
    let reason = match why {
        Why::Unbound => format!("no import of {source} from {source_cell} is recorded"),
        Why::Installed => format!("the import of {source} has its receipt"),
        Why::Other => format!("{source} is not bound to {replacement} under the loss {operation}"),
        Why::Alive => format!("{replacement} can still be born or lives; repeat its import instead"),
        Why::Exposed => format!(
            "the witness of {source_cell} names a replacement for {source} that was born or can be, so no other import may follow",
        ),
        Why::Moved => format!("the import of {source} went on meanwhile; read it again"),
    };
    Anomaly::from_code(rtdb_cell_registers::errors::LIFECYCLE_CONFLICT, format!("Nothing was released: {reason}"))
}

fn used_id(replacement: Uuid) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_TAKEN, format!(
        "{replacement} is or was the id of another database, and the source is not bound to it; import under another id",
    ))
}

fn overtaken(replacement: Uuid) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::ACT_OUTCOME, format!(
        "Another attempt of this import goes on under {replacement}; repeat the import under the same id to see its end",
    )).with_prior_use_unknown()
}

fn another_import() -> Anomaly {
    Anomaly::from_code(
        Kind::Conflict(ConflictKind::Fenced).code(),
        "The replacement or source database is bound to another regional import",
    )
}

fn unsettled() -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME, "The regional import record did not settle").with_prior_use_unknown()
}

#[cfg(test)]
mod tests;
