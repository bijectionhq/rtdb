import Logkeeper.Contract

set_option autoImplicit false

/-!
The observations of one log in one incarnation.
A declared loss starts another history.
Positions are one-based and a trim changes availability, never the committed prefix.
The provider supplies the laws for a run as evidence.
No particular replica, protocol step, signature format or key store is visible here.
-/
namespace RTDB.Log.Contract

open _root_.Logkeeper.Contract

def admits (limit held requested : Nat) : Bool := decide (held + requested ≤ limit)

theorem admits_iff (limit held requested : Nat) :
    admits limit held requested = true ↔ held + requested ≤ limit := by
  simp [admits]

theorem admits_one (limit held : Nat) : admits limit held 1 = true ↔ held < limit := by
  rw [admits_iff]
  omega

theorem smaller_charge {limit held paid spent : Nat}
    (accepted : admits limit held paid = true) (part : spent ≤ paid) :
    admits limit held spent = true :=
  (admits_iff ..).mpr (Nat.le_trans (Nat.add_le_add_left part held) ((admits_iff ..).mp accepted))

def liveAt (floor deadline : Int) : Bool := decide (floor < deadline)
def passedAt (floor deadline : Int) : Bool := decide (deadline ≤ floor)

theorem liveAt_iff (floor deadline : Int) : liveAt floor deadline = true ↔ floor < deadline := by
  simp [liveAt]

theorem passedAt_iff (floor deadline : Int) : passedAt floor deadline = true ↔ deadline ≤ floor := by
  simp [passedAt]

/-- The issued floor and ceiling may refer to different instants of a call. -/
structure Observation (start finish : Int) where
  time : WitnessedTime
  valid : time.bounds start finish

theorem witnessed_expiry {start finish lo deadline : Int} (o : Observation start finish)
    (observed : o.time.floor = some lo) (past : passedAt lo deadline = true) :
    deadline ≤ finish :=
  WitnessedTime.passed_sound o.valid ⟨lo, observed, (passedAt_iff ..).mp past⟩

/-- RTDB binds a committed position to the key of its frame.
Completed destruction of that key excludes future recovery by the service.
The separate admission premise concerns the charge at grant time. -/
structure Run (Entry Key : Type) where
  history : LogHistory Entry
  log : LogRef
  replicated : ReplicatedLog history
  fencing : Fencing history
  durable : Durability history
  erasure : Erasure durable
  keyOf : Nat → Entry → Key
  destroyed : Key → Nat → Prop
  key_bound : ∀ {p entry i}, history.committed log p = some entry →
    destroyed (keyOf p entry) i → erasure.erasedAt log p i
  granted : Nat → Nat → Nat → Prop
  admission : ∀ {limit held charge}, granted limit held charge → admits limit held charge = true

variable {Entry Key : Type} (run : Run Entry Key)

/-- A verified proof selects the same record as the protected recovery path. -/
theorem recover_verified {proof : CommitProof} {p i : Nat} {entry : Entry}
    (shown : run.history.verified proof run.log p entry) (held : run.durable.protectedAt run.log p i) :
    run.durable.recoverableAt run.log p entry i :=
  run.durable.survives (run.replicated.proof_sound shown) held

/-- The proof still identifies the logical entry after access to it has ended. -/
theorem committed_after_erasure {proof : CommitProof} {p i j : Nat} {entry : Entry}
    (shown : run.history.verified proof run.log p entry)
    (gone : run.destroyed (run.keyOf p entry) i) (later : i ≤ j) :
    run.history.committed run.log p = some entry ∧ ¬ run.durable.recoverableAt run.log p entry j := by
  have known := run.replicated.proof_sound shown
  exact ⟨known, run.erasure.excluded (run.erasure.permanent (run.key_bound known gone) later)⟩

theorem fenced_commit {writer : Tenure} {cut p : Nat} {entry observed : Entry} {proof : CommitProof}
    (done : run.history.fenced writer run.log cut) (ack : run.history.appended writer run.log p entry)
    (shown : run.history.verified proof run.log p observed) :
    p ≤ cut ∧ entry = observed :=
  ⟨run.fencing.bounded done ack, run.replicated.append_agrees ack shown⟩

/-! RTDB replays the authenticated entries in order.
A checkpoint can split the input only after every preceding decision succeeded. -/
namespace Replay

universe u v w x

variable {S : Type u} {E : Type v} (accept : S → E → Prop) (step : S → E → S)

def guarded (s : S) : List E → Prop
  | [] => True
  | e :: es => accept s e ∧ guarded (step s e) es

theorem guarded_cons (s : S) (e : E) (es : List E) :
    guarded accept step s (e :: es) ↔ accept s e ∧ guarded accept step (step s e) es := by
  rw [guarded]

theorem guarded_append (s : S) (xs ys : List E) :
    guarded accept step s (xs ++ ys) ↔
      guarded accept step s xs ∧ guarded accept step (xs.foldl step s) ys := by
  induction xs generalizing s with
  | nil => simp [guarded]
  | cons e es ih => simp only [List.cons_append, guarded, List.foldl_cons, ih, and_assoc]

theorem guarded_mono {first second : S → E → Prop}
    (weaker : ∀ s e, first s e → second s e) (s : S) (es : List E)
    (legal : guarded first step s es) : guarded second step s es := by
  induction es generalizing s with
  | nil => exact True.intro
  | cons e es ih => exact ⟨weaker s e legal.1, ih _ legal.2⟩

theorem guarded_invariant (inv : S → Prop)
    (keep : ∀ s e, inv s → accept s e → inv (step s e)) (es : List E) (s : S)
    (start : inv s) (legal : guarded accept step s es) : inv (es.foldl step s) := by
  induction es generalizing s with
  | nil => exact start
  | cons e es ih => exact ih _ (keep s e start legal.1) legal.2

theorem invariant (inv : S → Prop) (keep : ∀ s e, inv s → inv (step s e))
    (es : List E) (s : S) (start : inv s) : inv (es.foldl step s) := by
  induction es generalizing s with
  | nil => exact start
  | cons e es ih => exact ih _ (keep s e start)

theorem project {T : Type w} {F : Type x} (next : T → F → T) (emit : E → List F) (view : S → T)
    (one : ∀ s e, view (step s e) = (emit e).foldl next (view s)) (s : S) (es : List E) :
    view (es.foldl step s) = (es.flatMap emit).foldl next (view s) := by
  induction es generalizing s with
  | nil => rfl
  | cons e es ih => rw [List.foldl_cons, ih, one, List.flatMap_cons, List.foldl_append]

variable [∀ s e, Decidable (accept s e)]

def guardStep (s : S) (e : E) : Option S :=
  if accept s e then some (step s e) else none

theorem replay_iff (s : S) (es : List E) (out : S) :
    es.foldlM (guardStep accept step) s = some out ↔
      guarded accept step s es ∧ es.foldl step s = out := by
  induction es generalizing s with
  | nil => simp [guarded]
  | cons e es ih =>
    by_cases ok : accept s e <;> simp [List.foldlM_cons, guardStep, guarded, ok, ih]

theorem guarded_iff_replay (s : S) (es : List E) :
    guarded accept step s es ↔ es.foldlM (guardStep accept step) s = some (es.foldl step s) := by
  rw [replay_iff, and_true]

end Replay
end RTDB.Log.Contract
