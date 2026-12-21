import RTDB.System.Multi.ExplicitCompaction
import RTDB.System.Multi.MultiCatalog
import RTDB.System.Multi.RewriteRefinement
import RTDB.System.Multi.PhysicalRetirement
import RTDB.Reclaim.Compaction
import RTDB.Reclaim.ReaderRetention
import RTDB.Reclaim.PhysicalRetirement
import RTDB.Erase.KeyringLease
import RTDB.Repr.Catalog.Readmit

set_option autoImplicit false

namespace RTDB.System.Multi.RewriteRetention

open RTDB.Repr.Catalog (File TableCat)
open Reclaim.Compaction (HasFileAt)
open Reclaim.ReaderRetention
open CheckpointMaterial (predecessor required)
open TableCommit (tailFile)
open ExplicitCompaction (after file job)

noncomputable section

/- maintenance/src/job.rs plan_compaction_jobs orders these two L0 names.
The specialization assumes no current root L1 or further eligible L0,
no historical output from Partition and no purge, pruning or erase override.
The file reader takes actual encoded payloads. Agreement of the merged
content and registration of any later recovery root are separate obligations. -/

/-- Catalog versions, not WAL offsets. These intervals describe this image,
before any subsequent edit to the output. -/
theorem lifetimes (old tail digest cut : Nat) :
    let cat := after old tail digest
    (HasFileAt cat cut (predecessor old) ↔ 49 ≤ cut ∧ cut < 58) ∧
    (HasFileAt cat cut (tailFile tail) ↔ 53 ≤ cut ∧ cut < 58) ∧
    (HasFileAt cat cut (file digest) ↔ 58 ≤ cut) := by
  intro cat
  have lives : cat.life =
      [⟨predecessor old, 49, some 58⟩, ⟨tailFile tail, 53, some 58⟩,
       ⟨file digest, 58, none⟩] := (ExplicitCompaction.lifetimes old tail digest).1
  simp [HasFileAt, lives, Reclaim.Compaction.covers, Reclaim.Compaction.interval,
    Reclaim.Life.contains, predecessor, tailFile, file, or_and_right, exists_or]

def uses (cat : TableCat) (f : File) (cut : Nat) : Prop := HasFileAt cat cut f

/-- The selected publication supplies the retirement certificate for both
inputs. The sweep still has to account for every earlier reader. -/
theorem input_retention (old tail digest : Nat) (s : Sweep) :
    let cat := after old tail digest
    ∀ f ∈ (TableCommit.l0Hot old tail).live,
      Certified (uses cat f) 58 ∧
      (ExactAllows (uses cat f) 58 s ↔
        58 ≤ s.head ∧ ∀ cut, s.held cut → cut < (if f.name = 1 then 49 else 53) ∨ 58 ≤ cut) := by
  intro cat f member
  rw [TableCommit.l0_live] at member
  have interval (cut : Nat) :
      uses cat f cut ↔ (if f.name = 1 then 49 else 53) ≤ cut ∧ cut < 58 := by
    rcases List.mem_cons.mp member with rfl | rest
    · exact (lifetimes old tail digest cut).1
    · have eq := List.mem_singleton.mp rest
      subst f
      exact (lifetimes old tail digest cut).2.1
  constructor
  · intro cut later used
    exact Nat.not_lt_of_ge later ((interval cut).mp used).2
  · unfold ExactAllows
    apply and_congr_right
    intro _
    constructor
    · intro avoids cut held
      have excluded := avoids cut held
      rw [interval] at excluded
      omega
    · intro outside cut held used
      have bounds := (interval cut).mp used
      have excluded := outside cut held
      omega

open Reclaim.RetirementIdentity (Publication deleteExact)

/-- Keep the physical identity assumption local to the selected version.
The extra dependencies include sealed recovery roots independent of the
reader census. The conclusion compares availability before and after the
exact erase, without assuming that every unrelated file was available. -/
theorem delete_iff (old tail digest : Nat) (s : Sweep) (head : 58 ≤ s.head)
    (target : File) (input : target ∈ (TableCommit.l0Hot old tail).live)
    (extra : File → Prop) (resolve : File → Publication) (store : List Publication)
    (present : resolve target ∈ store)
    (unique : ∀ f, (resolve f).identity = (resolve target).identity → f = target) :
    let cat := after old tail digest
    (∀ f, (extra f ∨ ∃ cut, Covered s cut ∧ uses cat f cut) →
      resolve f ∈ store → resolve f ∈ deleteExact (resolve target).identity store) ↔
      ¬ extra target ∧ ExactAllows (uses cat target) 58 s := by
  intro cat
  have cert := (input_retention old tail digest s target input).1
  constructor
  · intro kept
    have gone := Reclaim.RetirementIdentity.exact_delete_concludes_retirement
      (resolve target) (resolve target) store rfl
    exact ⟨fun needed => gone (kept target (.inl needed) present), head,
      fun cut held used => gone (kept target (.inr ⟨cut, .inl held, used⟩) present)⟩
  · rintro ⟨free, allows⟩ f needs found
    refine Reclaim.RetirementIdentity.exact_delete_retains_any_other_publication
      (resolve target) (resolve target) (resolve f) store rfl ?_ found
    intro same
    have eq := unique f same
    subst f
    rcases needs with needed | ⟨cut, covered, used⟩
    · exact free needed
    · exact exact_preserves_dependencies _ _ _ cert allows cut covered used

theorem root_still_needs_both {A : Type} (db old tail : Nat) (files : Nat → Option A) (a b : A) :
    (required (MultiCatalog.tree db old tail)).mapM (fun ref => files ref.name) = some [a,b] ↔
      files 1 = some a ∧ files 2 = some b := by
  rw [MultiCatalog.required_eq]
  cases h₁ : files 1 <;> cases h₂ : files 2 <;>
    simp [predecessor, tailFile, h₁, h₂]

open Repr.Catalog.Pages (Bytes Codec)

/-- Same output bytes, same codec, same time. Losing just the tail
breaks the old checkpoint traversal while the new descriptor still reads.
No assumption of hash injectivity is needed for these particular bytes. -/
theorem lost_tail {A : Type} (db : Nat) (hash : Bytes → Nat) (codec : Codec A)
    (a b c : A) (files : Nat → Option Bytes)
    (first : files 1 = some (codec.encode a)) (second : files 2 = some (codec.encode b))
    (third : files 3 = some (codec.encode c)) :
    let root := MultiCatalog.tree db (hash (codec.encode a)) (hash (codec.encode b))
    let out := file (hash (codec.encode c))
    let missing := fun n => if n = 2 then none else files n
    let read := RootOpening.readFile hash codec.decode
    (required root).mapM (read files) = some [a,b] ∧
    (required root).mapM (read missing) = none ∧
    read files out = some c ∧ read missing out = some c := by
  intro root out missing read
  simp [root, MultiCatalog.required_eq, read, RootOpening.readFile, predecessor, tailFile,
    out, file, missing, first, second, third, codec.decode_encode]

/-- Run both consumers on the same media before and after the loss.
At the original checkpoint traverse and validate both inputs. At the
later catalog read the single published descriptor. The equality before
loss includes the complete payload, so any pure observation agrees. -/
theorem rewrite_fault {A E : Type} (version : E → Nat) (db : Nat) (hash : Bytes → Nat)
    (codec : Codec (CheckpointMaterial.Payload A E))
    (a b : CheckpointMaterial.Payload A E) (files : Nat → Option Bytes)
    (valid : TwoFile.valid version a b = true)
    (first : files 1 = some (codec.encode a)) (second : files 2 = some (codec.encode b))
    (third : files 3 = some (codec.encode (TwoFile.combine a b))) :
    let old := hash (codec.encode a)
    let tail := hash (codec.encode b)
    let digest := hash (codec.encode (TwoFile.combine a b))
    let root := MultiCatalog.tree db old tail
    let original := fun store => TwoFile.openFiles version
      (((required root).mapM (RootOpening.readFile hash codec.decode store)).map
        (fun ps => (root, ps)))
    let current := fun store => RewriteRefinement.readOutput hash codec store old tail digest
    let missing := fun n => if n = 2 then none else files n
    original files = current files ∧ current files = some (TwoFile.combine a b) ∧
    original missing = none ∧ current missing = current files := by
  intro old tail digest root original current missing
  obtain ⟨both, lost, _, _⟩ := lost_tail db hash codec a b (TwoFile.combine a b)
    files first second third
  let consume := fun ps : Option (List (CheckpointMaterial.Payload A E)) =>
    TwoFile.openFiles version (ps.map (fun values => (root, values)))
  have oldRead : original files = some (TwoFile.combine a b) :=
    (congrArg consume both).trans (TwoFile.opened version db old tail a b valid)
  have newRead : current files = some (TwoFile.combine a b) :=
    RewriteRefinement.reopened hash codec files old tail _ third
  refine ⟨oldRead.trans newRead.symm, newRead, ?_, ?_⟩
  · exact congrArg consume lost
  · rw [newRead]
    exact RewriteRefinement.reopened hash codec missing old tail _ third

/-- A hold between admissions permits deleting only the tail, and only
when the old checkpoint has also ceased to require it. -/
theorem partial_release (db old tail digest : Nat) :
    let cat := after old tail digest
    let s : Sweep := ⟨58, (· = 51)⟩
    ¬ ExactAllows (uses cat (predecessor old)) 58 s ∧
    ExactAllows (uses cat (tailFile tail)) 58 s ∧
    tailFile tail ∈ required (MultiCatalog.tree db old tail) := by
  intro cat s
  have law := input_retention old tail digest s
  have first := (law (predecessor old) (by rw [TableCommit.l0_live]; simp)).2
  have second := (law (tailFile tail) (by rw [TableCommit.l0_live]; simp)).2
  rw [MultiCatalog.required_eq]
  refine ⟨fun ok => ?_, second.mpr ⟨Nat.le_refl _, ?_⟩, by simp⟩
  · exact (by decide : ¬ (51 < 49 ∨ 58 ≤ 51)) ((first.mp ok).2 51 rfl)
  · intro cut held
    change cut = 51 at held
    subst cut
    exact Or.inl (by decide : 51 < 53)

/-- For the ordinary checkpoint, the extra dependency alone defeats
deletion, even after the last pre-publication reader has gone. -/
theorem checkpoint_blocks_delete (db old tail digest : Nat) (s : Sweep) (head : 58 ≤ s.head)
    (target : File) (input : target ∈ (TableCommit.l0Hot old tail).live)
    (resolve : File → Publication) (store : List Publication)
    (present : resolve target ∈ store)
    (unique : ∀ f, (resolve f).identity = (resolve target).identity → f = target) :
    ¬ ∀ f, (f ∈ required (MultiCatalog.tree db old tail) ∨
      ∃ cut, Covered s cut ∧ uses (after old tail digest) f cut) →
      resolve f ∈ store → resolve f ∈ deleteExact (resolve target).identity store := by
  intro kept
  have free := ((delete_iff old tail digest s head target input
    (fun f => f ∈ required (MultiCatalog.tree db old tail)) resolve store present unique).mp kept).1
  apply free
  rw [MultiCatalog.required_eq]
  rw [TableCommit.l0_live] at input
  exact input

open Repr.Catalog.Readmit.Masked

/-- On the same plan, a newly stamped input and an intervening erase
independently defeat admission. The scalar catalog decision does not
inspect the placement mask. -/
theorem fences {Db Cell : Type} (own : Db) (entry : Listing Db Cell)
    (mask : Cell → Bool) (changed : mask ≠ entry.owned)
    (pending : List (Nat × (Cell → Bool))) (old tail digest mark : Nat)
    (later : (job digest).base < mark) (early : mark < 58) :
    Repr.Catalog.publish (TableCommit.l0Hot old tail) 58 (job digest) =
      (after old tail digest, .applied) ∧
    publicationRefusal own (job digest).base pending (withMask entry mask mark) =
      some .inputMaskChanged ∧
    Repr.Catalog.decide { TableCommit.l0Hot old tail with erased := [mark] } 58
      (job digest) ≠ .applied := by
  refine ⟨ExplicitCompaction.published old tail digest,
    changed_mask_refuses_stale_input changed later, ?_⟩
  intro applied
  obtain ⟨covered, witness, _⟩ := Repr.Catalog.applied_requires_erasure_cover applied
    (erase := mark) (by simp) later early
  change none = some covered at witness
  contradiction

open Erase.KeyringLease

theorem availability (old tail digest : Nat) :
    let cat := after old tail digest
    HasFileAt cat 53 (tailFile tail) ∧
    HasFileAt cat 58 (file digest) ∧
    openWindow 30 5 4 4 29 ⟨0, 1⟩ [6] = some [6, 29] ∧
    openWindow 30 5 4 4 30 ⟨0, 1⟩ [6] = none := by
  intro cat
  exact ⟨(lifetimes old tail digest 53).2.1.mpr (by decide),
    (lifetimes old tail digest 58).2.2.mpr (Nat.le_refl _), by decide, by decide⟩

/-- The last witnessed settlement bounds even the return sample of a
renewed reader. Missing key evidence also needs the complete ring list. -/
theorem settled_return {old wait deadline ceiling revoked lKey arrived observed returned : Nat}
    {first : Option Nat} {rings retired chunks : List Nat} {lease : Lease}
    (released : Retirement.release old first (some ceiling) wait (.missing rings) retired =
      some deadline) (settled : revoked ≤ ceiling) (rate : lKey ≤ wait)
    (issued : readHome revoked lease.started lease.observed = some lease) :
    (rings ≠ [] ∧ ∀ r ∈ rings, r ∈ retired) ∧
    (deadline ≤ returned → openWindow lKey revoked arrived observed returned lease chunks = none) := by
  obtain ⟨_, b, _, eq, _, _, bound, ready⟩ := Retirement.release_evidence released
  have same := Option.some.inj eq
  refine ⟨Retirement.missing_needs_every_ring ready, ?_⟩
  intro late
  cases opened : openWindow lKey revoked arrived observed returned lease chunks with
  | none => rfl
  | some checked =>
    have early := window_checks_through_return issued opened returned (by simp)
    omega

open Reclaim.Kernel.Reservation
open Reclaim.PhysicalRetirement (closedReplay remoteReceipt outstanding)

/-- At the matching close revision, discharge the negative reach premise
of physical retirement for one input. An unsettled acquisition must be
represented by a covered reader, another retained reference or send debt.
The observation law still belongs to the provider and the census. -/
theorem drain_input {I : Type} (old tail digest : Nat) (s : Sweep)
    (target : File) (input : target ∈ (TableCommit.l0Hot old tail).live)
    (allows : ExactAllows (uses (after old tail digest) target) 58 s)
    (extra : File → Prop) (free : ¬ extra target)
    (state : Nat → Gate) (steps : ∀ t, Change (state t) (state (t + 1)))
    (admit : I → Nat) (acquired settled : I → Prop)
    (sample fence revision sends : Nat)
    (sampled : state sample = .available revision sends)
    (beforeClose : state (fence - 1) = .available revision 0)
    (sealedAt : state fence = .closed) (ordered : sample ≤ fence - 1)
    (accepted : ∀ i, acquired i → ∃ r n m,
      state (admit i - 1) = .available r n ∧ state (admit i) = .available (r + 1) m)
    (seen : ∀ i, acquired i → admit i ≤ sample → ¬ settled i →
      (extra target ∨ ∃ cut, Covered s cut ∧ uses (after old tail digest) target cut) ∨
        0 < sends) :
    ∀ i, acquired i → admit i < fence ∧ settled i := by
  refine physical_retirement state steps admit acquired settled
    (fun _ => extra target ∨ ∃ cut, Covered s cut ∧ uses (after old tail digest) target cut)
    sample fence revision sends sampled beforeClose sealedAt ordered ?_ accepted seen
  rintro _ (other | ⟨cut, covered, used⟩)
  · exact free other
  · exact exact_preserves_dependencies _ _ _ (input_retention old tail digest s target input).1
      allows cut covered used

/-- After a retry receives a definite response, a delayed
first send prevents close. A further answer clears the last slot,
and any close then needs the new revision. -/
theorem delayed_send (r : Nat) :
    Change (.available r 0) (.available (r + 1) 1) ∧
    Change (.available (r + 1) 1) (.available (r + 2) 2) ∧
    Change (.available (r + 2) 2) (.available (r + 3) 1) ∧
    (∀ observed, closeAt observed (.available (r + 3) 1) = false) ∧
    Change (.available (r + 3) 1) (.available (r + 4) 0) ∧
    closeAt (r + 3) (.available (r + 4) 0) = false ∧
    closeAt (r + 4) (.available (r + 4) 0) = true := by
  obtain ⟨first, retry, reply, blocked, _⟩ := unanswered_root_retry r 0
  exact ⟨first, retry, reply, blocked, .answer _ _, other_root_invalidates (r + 3) 0,
    by simp [closeAt]⟩

/-- A permanent close plus a paid transfer admits replay without the
destination. The open send balance must already have cleared. -/
theorem forget_destination (state : Nat → Gate × Option Nat)
    (steps : ∀ t, CustodyChange (state t) (state (t + 1)))
    {t finish bucket : Nat} (sent : registerTransfer bucket (state t) = some (state (t + 1)))
    (later : t + 1 ≤ finish) (closed : (state finish).1 = .closed)
    (mounted : Option Nat) (readback : Option (Option (List UInt8)))
    (ack erased absent installed : Bool) :
    let gate := fun i => (state i).1
    let paid := paidAt (state finish) mounted (remoteReceipt readback ack) erased absent installed
    Reclaim.PhysicalRetirement.debt (gate 0) +
      (Reclaim.PhysicalRetirement.issuedAndAnswered gate finish).1 =
      (Reclaim.PhysicalRetirement.issuedAndAnswered gate finish).2 ∧
    ((∀ heads, closedReplay (state finish).2 paid heads = closedReplay none true heads) ↔
      mounted = some bucket ∧ (ack = true ∨ readback = some (some [])) ∧
        erased = true ∧ absent = true ∧ installed = true) := by
  intro gate paid
  constructor
  · have balance := Reclaim.PhysicalRetirement.send_balance gate (fun i => (steps i).gate) finish
    have done : gate finish = .closed := closed
    rw [done] at balance
    simpa only [Reclaim.PhysicalRetirement.debt, Nat.add_zero] using balance
  · rw [Reclaim.PhysicalRetirement.replay_equivalent_iff,
      ← Reclaim.PhysicalRetirement.forget_transfer_iff state steps sent later closed
        mounted readback ack erased absent installed]
    change _ ↔ outstanding (state finish).2 paid = none
    cases h : paid <;> simp [outstanding]

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open PhysicalRetirement (wipe one_loss)
set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

/-- Independent WAL projection. The checkpoint transfer here belongs to
PublishedSuccessor, with no identification of its packed header with L0. -/
theorem checkpoint_loss {R : Type} [DecidableEq R] (x : PublishedSuccessor.Input R)
    {db : Core.Incarnation}
    {disk : RootDisk Nat (List R) (RecoveredImage.Header (List R))}
    {policy : RootPolicy Nat (List R)} {noRoot : List R}
    (permission : Reclaim.Replacement.Handoff ⟨db, 11⟩ 0 11 15)
    (received : Transfer disk policy x.digest noRoot x.candidate x.object) :
    history (wipe x 1) = history (wipe x 2) ∧
    CheckpointCovers HistoryA.hash [] (wipe x 1) 11 ∧
    CheckpointCovers HistoryA.hash [] (wipe x 2) 11 ∧
    SegmentOpenable (wipe x 1) 2 11 ∧ ¬ SegmentOpenable (wipe x 2) 2 11 := by
  obtain ⟨_, first, yes, _⟩ := one_loss x permission received 1 (by decide)
  obtain ⟨_, second, no, _⟩ := one_loss x permission received 2 (by decide)
  exact ⟨rfl, first, second, yes.mpr (by decide), fun opened => no.mp opened rfl⟩

end
end RTDB.System.Multi.RewriteRetention
