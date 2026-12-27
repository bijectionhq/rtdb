import Logkeeper.Fold
import RTDB.Core.History

namespace RTDB.Recovery.Cursor

inductive Decision where
  | apply
  | skip
  | gap
  | regressed
  deriving DecidableEq, Repr

def decide (cut atPosition : Nat) (extendsTip : Bool) (matchesOverlap : Option Bool) : Decision :=
  if atPosition = 0 then .regressed
  else if atPosition ≤ cut then
    match matchesOverlap with
    | some false => .regressed
    | _ => .skip
  else if atPosition - cut > 1 then .gap
  else if extendsTip then .apply
  else .regressed

theorem decide_apply_iff (cut atPosition : Nat) (extendsTip : Bool) (matchesOverlap : Option Bool) :
    decide cut atPosition extendsTip matchesOverlap = .apply ↔
      atPosition = cut + 1 ∧ extendsTip = true := by
  unfold decide
  split
  · simp_all
  · split
    · have impossible : atPosition ≠ cut + 1 := by omega
      cases matchesOverlap with
      | none => simp [impossible]
      | some b => cases b <;> simp [impossible]
    · split <;> (try simp_all) <;> omega

theorem gap_refused (cut atPosition : Nat) (extendsTip : Bool) (matchesOverlap : Option Bool)
    (ahead : cut + 1 < atPosition) :
    decide cut atPosition extendsTip matchesOverlap = .gap := by
  have positive : atPosition ≠ 0 := by omega
  have pastCut : ¬ atPosition ≤ cut := by omega
  have gap : atPosition - cut > 1 := by omega
  simp [decide, positive, pastCut, gap]

theorem rewrite_detected_window (cut atPosition : Nat) (extendsTip : Bool)
    (overlap : atPosition ≤ cut) :
    decide cut atPosition extendsTip (some false) = .regressed := by
  simp [decide, overlap]

theorem decide_skip_preserves_overlap (cut atPosition : Nat) (extendsTip : Bool)
    (positive : atPosition ≠ 0) (overlap : atPosition ≤ cut) :
    decide cut atPosition extendsTip (some true) = .skip := by
  simp [decide, positive, overlap]

inductive ClaimDecision where
  | eligible
  | inert
  | duplicate
  | gap
  | regressed
  deriving DecidableEq, Repr

def decideClaim (cut atPosition : Nat) (extendsTip : Bool) (matchesOverlap : Option Bool) : ClaimDecision :=
  match decide cut atPosition true matchesOverlap with
  | .apply => if extendsTip then .eligible else .inert
  | .skip => .duplicate
  | .gap => .gap
  | .regressed => .regressed

theorem a_claim_based_on_an_old_tip_is_inert (cut : Nat) (matchesOverlap : Option Bool) :
    decideClaim cut (cut + 1) false matchesOverlap = .inert := by
  have current := (decide_apply_iff cut (cut + 1) true matchesOverlap).2 ⟨rfl, rfl⟩
  simp [decideClaim, current]

theorem a_claim_cannot_hide_an_overlap_rewrite (cut atPosition : Nat) (extendsTip : Bool)
    (overlap : atPosition ≤ cut) :
    decideClaim cut atPosition extendsTip (some false) = .regressed := by
  simp [decideClaim, rewrite_detected_window cut atPosition true overlap]

def stepCut (cut atPosition : Nat) (extendsTip : Bool) (matchesOverlap : Option Bool) :
    Except Decision Nat :=
  match decide cut atPosition extendsTip matchesOverlap with
  | .apply => .ok atPosition
  | .skip => .ok cut
  | refusal => .error refusal

theorem step_advances_exactly_on_apply (cut atPosition next : Nat) (extendsTip : Bool)
    (matchesOverlap : Option Bool) (step : stepCut cut atPosition extendsTip matchesOverlap = .ok next) :
    next = cut ∨ (next = cut + 1 ∧ extendsTip = true) := by
  unfold stepCut at step
  split at step
  · rename_i h
    obtain ⟨position, tip⟩ := (decide_apply_iff ..).1 h
    simp_all
  · simp_all
  · contradiction

structure Folded (S : Type) where
  cut : Nat
  value : S

structure Frame (E : Type) where
  atPosition : Nat
  entry : E
  extendsTip : Bool
  matchesOverlap : Option Bool

def step (applyEntry : S → E → S) (state : Folded S) (frame : Frame E) :
    Except Decision (Folded S) :=
  match decide state.cut frame.atPosition frame.extendsTip frame.matchesOverlap with
  | .apply => .ok ⟨frame.atPosition, applyEntry state.value frame.entry⟩
  | .skip => .ok state
  | refusal => .error refusal

theorem rewrite_detected (codec : Core.ChainCodec) (incarnation : Core.Incarnation)
    (original replacement : List (Core.StoredEntry V))
    (applyEntry : S → E → S) (state : Folded S) (entry : E)
    (digestBindsPrefix : Core.chain codec incarnation (replacement.take state.cut) =
      Core.chain codec incarnation (original.take state.cut) →
      replacement.take state.cut = original.take state.cut)
    (rewritten : replacement.take state.cut ≠ original.take state.cut) :
    let expected := Core.chain codec incarnation (original.take state.cut)
    let delivered := Core.chain codec incarnation (replacement.take state.cut)
    let chainMatches := if delivered = expected then true else false
    step applyEntry state ⟨state.cut, entry, true, some chainMatches⟩ = .error .regressed ∧
      step applyEntry state ⟨state.cut + 1, entry, chainMatches, none⟩ = .error .regressed := by
  have different : Core.chain codec incarnation (replacement.take state.cut) ≠
      Core.chain codec incarnation (original.take state.cut) :=
    fun equal => rewritten (digestBindsPrefix equal)
  have atCut := rewrite_detected_window state.cut state.cut true (Nat.le_refl _)
  have afterCut : decide state.cut (state.cut + 1) false none = .regressed := by
    have next : ¬ state.cut + 1 ≤ state.cut := by omega
    simp [decide, next]
  simp [different, step, atCut, afterCut]

theorem no_progress_on_error (applyEntry : S → E → S) (state : Folded S)
    (frame : Frame E) (refusal : Decision)
    (failed : step applyEntry state frame = .error refusal) :
    (refusal = .gap ∨ refusal = .regressed) ∧
      (match step applyEntry state frame with
      | .ok next => next
      | .error _ => state) = state := by
  constructor
  · cases verdict : decide state.cut frame.atPosition frame.extendsTip frame.matchesOverlap <;>
      simp [step, verdict] at failed <;> simp [← failed]
  · rw [failed]

def Agrees (applyEntry : S → E → S) (init : S) (source : List E) (state : Folded S) : Prop :=
  state.cut ≤ source.length ∧ state.value = (source.take state.cut).foldl applyEntry init

theorem step_exact (applyEntry : S → E → S) (init : S) (source : List E)
    (state next : Folded S) (frame : Frame E)
    (before : Agrees applyEntry init source state)
    (original : source[frame.atPosition - 1]? = some frame.entry)
    (result : step applyEntry state frame = .ok next) :
    Agrees applyEntry init source next := by
  unfold step at result
  split at result
  · rename_i selected
    have nextCut := (decide_apply_iff ..).1 selected |>.1
    have current : source[state.cut]? = some frame.entry := by
      simpa [nextCut] using original
    have bound := (List.getElem?_eq_some_iff.mp current).1
    cases result
    unfold Agrees
    simp only
    rw [nextCut, List.take_add_one, current, Option.toList_some, Logkeeper.Fold.machine_checkpoint]
    exact ⟨by omega, by simp [before.2]⟩
  · cases result
    exact before
  · contradiction

def replay (applyEntry : S → E → S) (state : Folded S) (frames : List (Frame E)) :
    Except Decision (Folded S) :=
  frames.foldlM (step applyEntry) state

theorem replay_exact (applyEntry : S → E → S) (init : S) (source : List E)
    (state next : Folded S) (frames : List (Frame E))
    (before : Agrees applyEntry init source state)
    (original : ∀ frame ∈ frames, source[frame.atPosition - 1]? = some frame.entry)
    (result : replay applyEntry state frames = .ok next) :
    Agrees applyEntry init source next := by
  induction frames generalizing state with
  | nil =>
    cases result
    exact before
  | cons frame rest ih =>
    cases first : step applyEntry state frame with
    | error refusal => simp [replay, List.foldlM, Bind.bind, Except.bind, first] at result
    | ok middle =>
      have agreed := step_exact applyEntry init source state middle frame before (original frame (by simp)) first
      have boundRest (item : Frame E) (there : item ∈ rest) := original item (by simp [there])
      apply ih middle agreed boundRest
      simpa [replay, List.foldlM, Bind.bind, Except.bind, first] using result

end RTDB.Recovery.Cursor
