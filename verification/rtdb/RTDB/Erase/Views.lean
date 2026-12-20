import RTDB.Core.Temporal.Ref
import RTDB.Reclaim.Classify

namespace RTDB.Erase.Views

def needsHistoryRefusal (cut seen eraseAt : Nat) (touches : Bool) : Bool :=
  touches && decide (cut < eraseAt ∧ eraseAt ≤ seen)

def withheld (cut applied eraseAt : Nat) (touches due inherited : Bool) : Bool :=
  touches && due && (inherited || decide (cut < eraseAt ∨ applied < eraseAt))

theorem withheld_iff (cut applied eraseAt : Nat) (touches due inherited : Bool) :
    withheld cut applied eraseAt touches due inherited = true ↔
      touches = true ∧ due = true ∧ (inherited = true ∨ cut < eraseAt ∨ applied < eraseAt) := by
  simp [withheld, and_assoc]

theorem pending_inherited_withheld (cut applied eraseAt : Nat) :
    withheld cut applied eraseAt true true true = true := by
  simp [withheld]

theorem rebased_view_exact_or_needed_refusal (cut applied eraseAt : Nat) (touches inherited : Bool) :
    (needsHistoryRefusal cut applied eraseAt touches || withheld cut applied eraseAt touches true inherited) = true ↔
      touches = true ∧ ((cut < eraseAt ∧ eraseAt ≤ applied) ∨ applied < eraseAt ∨ inherited = true) := by
  cases touches <;> cases inherited <;> simp [needsHistoryRefusal, withheld] <;> omega

theorem admitted_view_gate_before_deadline (cut seen applied eraseAt : Nat) (touches : Bool)
    (admittedBefore : seen < eraseAt) :
    (needsHistoryRefusal cut seen eraseAt touches || withheld cut applied eraseAt touches false false) = false := by
  simp [needsHistoryRefusal, withheld, Nat.not_le.mpr admittedBefore]

theorem empty_page_preserves_rows_iff {Row : Type} (rows : List Row) (masked : Row → Bool) :
    rows.filter (fun row => !masked row) = [] ↔ ∀ row ∈ rows, masked row = true := by
  simp

open RTDB.Reclaim in
inductive KeyReadFailure where
  | wrongCut
  | fault
  | refused (reason : Reason)
  deriving DecidableEq, Repr

open RTDB.Reclaim in
noncomputable def missingManifestKey (ledger : State) (clipReason : Position → Reason)
    (session : Incarnation) (heldThrough : Position) (catalog : RTDB.Core.Cut) : KeyReadFailure :=
  if catalog = ⟨ledger.database, heldThrough⟩ then
    match classifySession ledger clipReason session heldThrough with
    | .fault => .fault
    | .refusal reason => .refused reason
  else .wrongCut

open RTDB.Reclaim in
theorem key_failure_classified {ledger : State} {clipReason : Position → Reason}
    {session : Incarnation} {id : RootId} {root : Root} {cut : Position}
    (live : ledger.liveSessionRoot session id root) (retained : ledger.cutFloor ≤ cut)
    (applied : cut ≤ ledger.head) (covers : root.covers ledger.database cut) :
    missingManifestKey ledger clipReason session cut ⟨ledger.database, cut⟩ = .fault := by
  have classified := classify_session_covering (clipReason := clipReason) live retained applied covers
  simp [missingManifestKey, classified]

open RTDB.Reclaim in
theorem key_failure_below_clip {ledger : State} {clipReason : Position → Reason}
    {session : Incarnation} {cut : Position} (clipped : cut < ledger.cutFloor) :
    missingManifestKey ledger clipReason session cut ⟨ledger.database, cut⟩ = .refused (clipReason cut) := by
  have classified := classify_session_clipped (s := ledger) (clipReason := clipReason)
    (session := session) (cut := cut) clipped
  simp [missingManifestKey, classified]

open RTDB.Reclaim in
theorem wrong_catalog_cut_refused {ledger : State} {clipReason : Position → Reason}
    {session : Incarnation} {cut : Position} {catalog : RTDB.Core.Cut}
    (wrong : catalog ≠ ⟨ledger.database, cut⟩) :
    missingManifestKey ledger clipReason session cut catalog = .wrongCut := by
  simp [missingManifestKey, wrong]

open RTDB.Reclaim in
theorem restored_incarnation_cannot_redeem_old_catalog {ledger : State}
    (clipReason : Position → Reason) (session : Incarnation) (cut : Position)
    {old : RTDB.Core.Incarnation} (changed : old ≠ ledger.database) :
    missingManifestKey ledger clipReason session cut ⟨old, cut⟩ = .wrongCut :=
  wrong_catalog_cut_refused (by simp [changed])

open RTDB.Reclaim in
theorem missing_key_after_termination {ledger : State} {clipReason : Position → Reason}
    {session : Incarnation} {cut : Position} {reason : Reason}
    (retained : ledger.cutFloor ≤ cut) (ended : ledger.ended (.session session) = some reason) :
    missingManifestKey ledger clipReason session cut ⟨ledger.database, cut⟩ = .refused reason := by
  simp [missingManifestKey, classify_session_ended (clipReason := clipReason) retained ended]

open RTDB.Reclaim in
theorem missing_key_after_last_release {ledger : State} {clipReason : Position → Reason}
    {session : Incarnation} {cut : Position}
    (retained : ledger.cutFloor ≤ cut) (active : ledger.ended (.session session) = none)
    (gone : ¬ ∃ id root, ledger.liveSessionRoot session id root) :
    missingManifestKey ledger clipReason session cut ⟨ledger.database, cut⟩ = .refused .released := by
  have uncovered : ¬ ∃ id root, ledger.liveSessionRoot session id root ∧ root.covers ledger.database cut :=
    fun ⟨id, root, live, _⟩ => gone ⟨id, root, live⟩
  simp [missingManifestKey, classifySession, Nat.not_lt_of_ge retained, active, gone, uncovered]

inductive DeliveryFailure where
  | erasedSinceBasis
  | unsorted
  | keyRead (failure : KeyReadFailure)
  deriving DecidableEq, Repr

def deliveryFailure (stop : Bool) (history : Option RTDB.Core.Temporal.Refusal)
    (key : Option KeyReadFailure) : Option DeliveryFailure :=
  if stop then some .erasedSinceBasis else
    match history with
    | some .erasedSinceBasis => some .erasedSinceBasis
    | some .unsorted => some .unsorted
    | none => key.map .keyRead

theorem erased_single_origin (stop : Bool) (history : Option RTDB.Core.Temporal.Refusal)
    (key : Option KeyReadFailure) :
    deliveryFailure stop history key = some .erasedSinceBasis ↔
      stop = true ∨ history = some .erasedSinceBasis := by
  cases history with
  | none => cases stop <;> cases key <;> simp [deliveryFailure]
  | some refusal => cases stop <;> cases refusal <;> simp [deliveryFailure]

end RTDB.Erase.Views
