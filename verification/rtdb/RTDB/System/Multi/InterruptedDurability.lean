import Logkeeper.PublishedCustody
import Logkeeper.RegisterObservation
import RTDB.System.Multi.PublishedSuccessor
import RTDB.System.Multi.UploadedSuccessor

set_option autoImplicit false

namespace RTDB.System.Multi.InterruptedDurability

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open _root_.Logkeeper.RegisterObservation (observe exact_read)
open PublishedSuccessor RootPublication SuccessorRun

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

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
  intro staged attempt durable
  obtain ⟨_, tag, empty, applied⟩ := RegisterObservation.sends x h
  obtain ⟨_, _, next, _, retained, won⟩ := RegisterObservation.transition x h
  have sent : attempt = (.applied, RegisterObservation.book x) := by
    unfold attempt staged
    rw [tag]
    exact applied
  have landed : durable = RegisterObservation.book x := congrArg Prod.snd sent
  have version : durable.tag = 4 := (congrArg NativePublication.Tagged.tag landed).trans next
  have current : (durable.value.roots 11).winner = some x.written.catalog := by
    rw [landed]
    exact won
  refine ⟨tag, empty, congrArg Prod.fst sent, version, landed,
    NativePublication.conflict _ _ _ _ ?_, ?_, current.trans (readback x h).2.2.symm, current⟩
  · have old : staged.tag = 3 := tag
    rw [old, version]
    decide
  · rw [landed]
    exact retained

/-- Change only the last ledger sample. The staging edit still protects
the upload, but there is no winning slot to return on this branch. -/
theorem interrupted_publish (h : Decoded x) (refresh : List (Nat × Nat))
    (changed : x.later.planned ≠ refresh) :
    let stopped := (single x.base.catalog).finish x.written.catalog x.prior
      { x.later with refreshed := refresh }
    stopped = stagedBook x ∧ (stopped.value.roots 11).winner = none ∧
      (stopped.value.roots 11).protects x.written.catalog := by
  intro stopped
  have ready : x.later.canStage = true := by
    have ok := h.late
    simp only [Checks.accepts, Bool.and_eq_true] at ok
    exact ok.1.1
  have refused : ({ x.later with refreshed := refresh } : Checks).accepts ≠ true := by
    simp [Checks.accepts, changed]
  have eq : stopped = stagedBook x := by
    unfold stopped
    rw [Plan.finish, ite_eq_right refused]
    exact ite_eq_left (show
      ({ x.later with refreshed := refresh } : Checks).canStage = true from ready)
  have fresh : x.prior.value.epoch ≤ (single x.base.catalog).epoch := by
    rw [Input.prior, Plan.finish, ite_eq_left h.early]
    exact Nat.le_refl 2
  rw [eq]
  exact ⟨rfl, (register x h).2.1, (staged (catalog := x.written.catalog) fresh).1⟩

/-- Use the very same upload list on both sides of the object barrier.
The zero-prefix crash is a storage counterfactual, not a lawful successful
publication. With a barrier, vary only the observed generation, the slot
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
    CheckpointCovers HistoryA.hash [] (through15 x.row x.first x.data x.suffix) 11 := by
  intro staged book key predecessor store early durable winner expected read selected boot
  have different : key ≠ predecessor.witness.ref := by
    intro same
    exact (by decide : (11 : Nat) ≠ 6) (congrArg (fun r : RootRef Nat (List R) => r.through) same)
  have absent : early key = none := by
    change (if key = predecessor.witness.ref then some predecessor else none) = none
    exact ite_eq_right different
  have kept := UploadedSuccessor.retained x mark₆ pending
  obtain ⟨old, empty, _, tag, _, _, _, _, won⟩ := register x h
  change staged.tag = 3 at old
  change (staged.value.roots 11).winner = none at empty
  change book.tag = 4 at tag
  change (book.value.roots 11).winner = some x.written.catalog at won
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
    exact _root_.Logkeeper.RegisterObservation.stale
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
  · rw [rule, empty, stale]
    simp
  · rw [rule]
    intro denied
    have bad := (exact_read.mp denied.1).2.2.2
    cases bad
  · rw [rule, stale]
    simp

end
end RTDB.System.Multi.InterruptedDurability
