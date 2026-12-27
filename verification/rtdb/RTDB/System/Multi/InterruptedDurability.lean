import RTDB.Log.RootStore
import RTDB.Log.RootObservation
import RTDB.System.Multi.PublishedSuccessor
import RTDB.System.Multi.UploadedSuccessor

set_option autoImplicit false

namespace RTDB.System.Multi.InterruptedDurability

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Log.RootStore (RootPolicy RootRef Transfer barrier missing_name receiver syncWrites synced_value uploaded_transfer)
open RTDB.Log.RootObservation (exact_read observe)
open PublishedSuccessor RootPublication SuccessorRun

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 500000

variable {R : Type} (x : Input R)

/-- Interrupt after the second acceptance of coverage and before the
writer observes it. The next step, on that same branch, supplies the
acknowledgment. Neither state includes a register response. -/
theorem coverage (h : Decoded x) :
    let start := controlState x.row x.first x.data x.suffix 14
    let done := through15 x.row x.first x.data x.suffix
    ∃ w v q, Step HistoryA.hash [] start w ∧ Step HistoryA.hash [] w v ∧
      Step HistoryA.hash [] v q ∧ Committed q 2 15 ∧ ¬ Acked q 2 15 ∧
      Step HistoryA.hash [] q done ∧ Committed done 2 15 ∧ Acked done 2 15 ∧
      x.sectionAt (history done 15) = some (.cover ⟨11, x.base.catalog⟩ 14) := by
  intro start done
  obtain ⟨w, v, q, write, first, second, ack, _, committed, unknown⟩ :=
    control_edges x.row x.first x.data x.suffix 14 (by decide) (by decide)
  obtain ⟨_, _, _, _, held, seen, _, row⟩ :=
    control_step x.row x.first x.data x.suffix 14 (by decide) (by decide)
  exact ⟨w, v, q, write, first, second, committed, unknown, ack, held, seen,
    (congrArg x.sectionAt row).trans h.coverB⟩

open RegisterObservation (stagedBook promote carried)

private theorem appliedEdit (staged done : NativePublication.Tagged (List R))
    (old current : List R) (slot : Option (RecoveredImage.Register (List R)))
    (tag : staged.tag = 3) (empty : (staged.value.roots 11).winner = none)
    (sent : NativePublication.cas staged 3 2 (promote current) = (.applied, done))
    (next : done.tag = 4) (retained : (done.value.roots 6).winner = some old)
    (won : (done.value.roots 11).winner = some current)
    (seen : (slot.bind fun r => r.winner) = some current) :
    let attempt := NativePublication.cas staged staged.tag 2 (promote current)
    let durable := attempt.2
    staged.tag = 3 ∧ (staged.value.roots 11).winner = none ∧
    attempt.1 = .applied ∧ durable.tag = 4 ∧ durable = done ∧
    NativePublication.cas durable staged.tag 2 (promote current) = (.conflict, durable) ∧
    (durable.value.roots 6).winner = some old ∧
    (durable.value.roots 11).winner = (slot.bind fun r => r.winner) ∧
    (durable.value.roots 11).winner = some current := by
  rw [tag, sent]
  exact ⟨rfl, empty, rfl, next, rfl, NativePublication.conflict done 3 2 _ (by rw [next]; decide),
    retained, won.trans seen.symm, won⟩

/-- Drop the response by retaining only the second projection. A retry
using the original tag conflicts with the installed edit. The current
winner comes from the positioned read, independently of either reply. -/
theorem register (h : Decoded x) :
    let staged := stagedBook x
    let attempt := NativePublication.cas staged staged.tag 2 (promote x.written.catalog)
    let durable := attempt.2
    staged.tag = 3 ∧ (staged.value.roots 11).winner = none ∧
    attempt.1 = .applied ∧ durable.tag = 4 ∧
    durable = (single x.base.catalog).finish x.written.catalog x.prior x.later ∧
    NativePublication.cas durable staged.tag 2 (promote x.written.catalog) = (.conflict, durable) ∧
    (durable.value.roots 6).winner = some (x.tag x.old) ∧
    (durable.value.roots 11).winner = (x.current.bind fun slot => slot.winner) ∧
    (durable.value.roots 11).winner = some x.written.catalog := by
  obtain ⟨_, tag, empty, sent⟩ := RegisterObservation.sends x h
  obtain ⟨_, _, next, _, retained, won⟩ := RegisterObservation.transition x h
  exact appliedEdit (stagedBook x) (RegisterObservation.book x) (x.tag x.old)
    x.written.catalog x.current tag empty sent next retained won (readback x h).2.2

/-- The outstanding upload and the untouched winner are distinct observations. -/
def Staged (result : NativePublication.Tagged (List R)) : Prop :=
  result = stagedBook x ∧ (result.value.roots 11).winner = none ∧
    (result.value.roots 11).protects x.written.catalog

private theorem refreshAt (h : Decoded x) (refresh : List (Nat × Nat))
    (changed : x.later.planned ≠ refresh) (result : NativePublication.Tagged (List R))
    (made : result = (single x.base.catalog).finish x.written.catalog x.prior
      { x.later with refreshed := refresh }) : Staged x result := by
  have ready : x.later.canStage = true := by
    have ok := h.late
    simp only [Checks.accepts, Bool.and_eq_true] at ok
    exact ok.1.1
  have refused : ({ x.later with refreshed := refresh } : Checks).accepts ≠ true := by
    simp [Checks.accepts, changed]
  exact RegisterObservation.stagedSlot x { x.later with refreshed := refresh } result
    h.early ready refused made

/-- Change only the last ledger sample. The staging edit still protects
the upload, but there is no winning slot to return on this branch. -/
theorem interrupted_publish (h : Decoded x) (refresh : List (Nat × Nat))
    (changed : x.later.planned ≠ refresh) :
    Staged x ((single x.base.catalog).finish x.written.catalog x.prior
      { x.later with refreshed := refresh }) :=
  refreshAt x h refresh changed _ rfl

/-- Observations across both object barriers, indexed by the two actual
register images. No successful receipt or transfer is an input. -/
def SyncCuts [DecidableEq R] (policy : RootPolicy Nat (List R)) (noRoot : List R)
    (mark₆ : Nat) (pending : List (UploadedSuccessor.Upload R))
    (keys : List (RootRef Nat (List R))) (staged book : NativePublication.Tagged (List R)) : Prop :=
    let key := x.candidate.ref
    let predecessor := UploadedSuccessor.predecessorObject x mark₆
    let store := UploadedSuccessor.firstStore x mark₆
    let early := syncWrites store ((key, x.object) :: pending) 0
    let durable := barrier store key x.object [] [] pending
    let winner := (book.value.roots 11).winner
    let expected := RegisterObservation.scope x
    let read := fun tag slot => observe expected { expected with generation := tag } slot
      (fun _ => carried x.object none) key
    let selected := read book.tag winner
    let boot := fun choice disk delivered =>
      Transfer (receiver choice disk delivered) policy x.digest noRoot x.candidate x.object
    early predecessor.witness.ref = some predecessor ∧ early key = none ∧
    durable predecessor.witness.ref = some predecessor ∧ durable key = some x.object ∧
    selected = some key ∧
    ¬ boot selected early [key] ∧
    ¬ boot (read staged.tag (staged.value.roots 11).winner) durable [key] ∧
    ¬ boot (read book.tag none) durable [key] ∧
    ¬ boot (read staged.tag winner) durable [key] ∧
    ¬ boot selected durable keys ∧
    boot selected durable (key :: keys) ∧ boot selected durable (keys ++ [key]) ∧
    (∀ delivered, boot selected durable delivered ↔ key ∈ delivered) ∧
    CheckpointCovers HistoryA.hash [] (through15 x.row x.first x.data x.suffix) 11

private theorem syncAt [DecidableEq R] (h : Decoded x)
    (policy : RootPolicy Nat (List R)) (noRoot : List R)
    (admits : policy.admits x.db x.candidate.evidence 11 x.seal.chain)
    (named : x.digest x.written ≠ noRoot)
    (mark₆ : Nat) (pending : List (UploadedSuccessor.Upload R))
    (keys : List (RootRef Nat (List R))) (missing : x.candidate.ref ∉ keys)
    (staged book : NativePublication.Tagged (List R)) (old : staged.tag = 3)
    (tag : book.tag = 4) (won : (book.value.roots 11).winner = some x.written.catalog) :
    SyncCuts x policy noRoot mark₆ pending keys staged book := by
  unfold SyncCuts
  intro key predecessor store early durable winner expected read selected boot
  have different : key ≠ predecessor.witness.ref := by
    intro same
    exact (by decide : (11 : Nat) ≠ 6) (congrArg (fun r : RootRef Nat (List R) => r.through) same)
  have absent : early key = none := by
    change (if key = predecessor.witness.ref then some predecessor else none) = none
    exact ite_eq_right different
  have kept := UploadedSuccessor.retained x mark₆ pending
  have chosen : selected = some key := by
    unfold selected read winner
    rw [tag, won]
    apply exact_read.mpr
    unfold expected
    rw [(RegisterObservation.head x h).2.2.2.2]
    exact ⟨rfl, rfl, rfl, by simp [carried, Input.object, key]⟩
  have checked : x.candidate.Checked policy :=
    ⟨h.mask, Nat.min_le_right x.mark 11, admits⟩
  have rule (choice : Option (RootRef Nat (List R))) (delivered : List (RootRef Nat (List R))) :
      boot choice durable delivered ↔ choice = some key ∧ key ∈ delivered :=
    uploaded_transfer (obj := x.object) (candidate := x.candidate) (hash := x.digest)
      choice delivered store [] [] pending (by simp) checked named checked
      (show policy.ValidLoss none from trivial) rfl rfl
  have stale (slot : Option (List R)) : read staged.tag slot = none := by
    unfold read
    unfold expected
    rw [old, (RegisterObservation.head x h).2.2.2.2]
    exact RTDB.Log.RootObservation.stale
      (.inr (.inr (.inr (.inr (.inr (.inl (by decide : 3 ≠ 4)))))))
  have live (delivered : List (RootRef Nat (List R))) :
      boot selected durable delivered ↔ key ∈ delivered := by
    rw [rule, chosen]
    simp
  have copied := (live (key :: keys)).mpr List.mem_cons_self
  have extension := Transfer.checkpoint copied HistoryA.inj
    (reachable11 x.row x.first x.data x.suffix) (installed11 x.row x.first x.data x.suffix)
    (steps15 x.row x.first x.data x.suffix)
  refine ⟨synced_value (fun _ => none) predecessor.witness.ref predecessor [] [] [] (by simp),
    absent, kept.1, kept.2, chosen,
    ?_, ?_, ?_, ?_, fun got => missing ((live keys).mp got), copied,
    (live _).mpr (by simp), live, extension.2.1⟩
  · exact (missing_name (candidate := x.candidate) (policy := policy) (hash := x.digest)
      (noRoot := noRoot) selected [key] early absent).2 x.object
  · rw [rule, stale]
    simp
  · rw [rule]
    intro denied
    have bad := (exact_read.mp denied.1).2.2.2
    cases bad
  · rw [rule, stale]
    simp

/-- Use the very same upload list on both sides of the object barrier.
A crash before the first sync cannot supply the publication. With a
barrier, vary only the observed generation, the slot
or the receiver's completed keys. No durable lookup, completed witness,
or winner is supplied. -/
theorem sync_cuts [DecidableEq R] (h : Decoded x)
    (policy : RootPolicy Nat (List R)) (noRoot : List R)
    (admits : policy.admits x.db x.candidate.evidence 11 x.seal.chain)
    (named : x.digest x.written ≠ noRoot)
    (mark₆ : Nat) (pending : List (UploadedSuccessor.Upload R))
    (keys : List (RootRef Nat (List R))) (missing : x.candidate.ref ∉ keys) :
    let staged := stagedBook x
    let book := (NativePublication.cas staged staged.tag 2 (promote x.written.catalog)).2
    SyncCuts x policy noRoot mark₆ pending keys staged book := by
  have committed := register x h
  exact syncAt x h policy noRoot admits named mark₆ pending keys missing (stagedBook x)
    (NativePublication.cas (stagedBook x) (stagedBook x).tag 2 (promote x.written.catalog)).2
    committed.1 committed.2.2.2.1 committed.2.2.2.2.2.2.2.2

end
end RTDB.System.Multi.InterruptedDurability
