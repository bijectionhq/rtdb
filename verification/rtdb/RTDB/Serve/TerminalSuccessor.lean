import RTDB.Serve.Terminal

namespace RTDB.Serve.TerminalSuccessor

structure Cut where
  position : Nat
  time : Option Int
  deriving DecidableEq

inductive Birth where
  | fork (parent : Nat) (cut : Cut)
  | declaredLoss (parent : Nat)
  deriving DecidableEq

inductive ChildBirth where
  | forked (cut : Cut)
  | notForked | unrecorded
  deriving DecidableEq

def childBirth (parent : Nat) (listed : Bool) (record : Option Birth) : ChildBirth :=
  if !listed then .notForked else
    match record with
    | none => .unrecorded
    | some (.fork origin cut) => if origin = parent then .forked cut else .notForked
    | some (.declaredLoss _) => .notForked

theorem a_recorded_fork_requires_both_manifests (parent : Nat) (listed : Bool) (record : Option Birth) (cut : Cut) :
    childBirth parent listed record = .forked cut ↔ listed = true ∧ record = some (.fork parent cut) := by
  cases listed with
  | false => simp [childBirth]
  | true => cases record with
    | none => simp [childBirth]
    | some birth =>
      cases birth with
      | fork origin recorded => by_cases own : origin = parent <;> simp [childBirth, own, and_comm]
      | declaredLoss _ => simp [childBirth]

theorem a_listed_child_without_its_manifest_is_unrecorded (parent : Nat) (listed : Bool) (record : Option Birth) :
    childBirth parent listed record = .unrecorded ↔ listed = true ∧ record = none := by
  cases listed with
  | false => simp [childBirth]
  | true => cases record with
    | none => simp [childBirth]
    | some birth =>
      cases birth with
      | fork origin cut => by_cases own : origin = parent <;> simp [childBirth, own]
      | declaredLoss _ => simp [childBirth]

def timeCovers (actual expected : Option Int) : Prop :=
  match actual, expected with
  | some actual, some requested => requested ≤ actual
  | _, _ => True

instance (actual expected : Option Int) : Decidable (timeCovers actual expected) := by
  cases actual <;> cases expected <;> unfold timeCovers <;> infer_instance

inductive Check where
  | atCut
  | notAt (birth : Option Cut)
  | unrecorded
  deriving DecidableEq

def successor (birth : ChildBirth) (expected : Cut) : Check :=
  match birth with
  | .forked cut =>
      if cut.position = expected.position ∧ timeCovers cut.time expected.time then .atCut else .notAt (some cut)
  | .notForked => .notAt none
  | .unrecorded => .unrecorded

theorem a_fork_passes_exactly_at_the_expected_position_and_time_floor (cut expected : Cut) :
    successor (.forked cut) expected = .atCut ↔ cut.position = expected.position ∧ timeCovers cut.time expected.time := by
  by_cases onCut : cut.position = expected.position ∧ timeCovers cut.time expected.time <;> simp [successor, onCut]

theorem a_mismatched_fork_names_its_own_cut (cut expected : Cut)
    (different : ¬ (cut.position = expected.position ∧ timeCovers cut.time expected.time)) :
    successor (.forked cut) expected = .notAt (some cut) := by
  simp [successor, different]

theorem unrecorded_cannot_pass_as_a_fork (expected : Cut) : successor .unrecorded expected = .unrecorded := rfl

theorem a_non_fork_has_no_fork_cut (expected : Cut) : successor .notForked expected = .notAt none := rfl

inductive ForkPublication where
  | beforeManifest | childRecorded | parentIndexed | rootPublished

def publishedBirth (phase : ForkPublication) (parent : Nat) (cut : Cut) : Bool × Option Birth :=
  match phase with
  | .beforeManifest => (false, none)
  | .childRecorded => (false, some (.fork parent cut))
  | .parentIndexed | .rootPublished => (true, some (.fork parent cut))

theorem an_indexed_fork_names_the_birth_cut (phase : ForkPublication) (parent : Nat) (cut : Cut)
    (indexed : (publishedBirth phase parent cut).1 = true) :
    childBirth parent true (publishedBirth phase parent cut).2 = .forked cut := by
  cases phase <;> simp_all [publishedBirth, childBirth]

inductive ForkReservation where
  | missing
  | attached
  | hidden (retryMatches settled unexpired : Bool)

def ForkReservation.completed : ForkReservation → Bool
  | .missing => false
  | .attached => true
  | .hidden _ _ _ => false

structure FilteredBirth where
  parent : Nat
  child : Nat
  position : Nat
  time : Int
  filterDigest : Option (Terminal.Bytes 32)

/-- The manifest may use the parked root's frontier. A whole successor
also needs its own signed branch at the exact closing version and time. -/
def wholeSuccessor (parent child : Nat) (manifest : ChildBirth) (frontier closing : Cut)
    (reservation : ForkReservation) (live : Bool) (signed : FilteredBirth) : Prop :=
  successor manifest frontier = .atCut ∧ reservation.completed = true ∧ live = true ∧
  signed.parent = parent ∧ signed.child = child ∧ signed.position = closing.position ∧
  some signed.time = closing.time ∧ signed.filterDigest = none

theorem a_filtered_branch_cannot_succeed_the_whole_parent
    (parent child : Nat) (manifest : ChildBirth) (frontier closing : Cut)
    (reservation : ForkReservation) (live : Bool) (signed : FilteredBirth)
    (filtered : signed.filterDigest ≠ none) :
    ¬ wholeSuccessor parent child manifest frontier closing reservation live signed := by
  rintro ⟨_, _, _, _, _, _, _, whole⟩
  exact filtered whole

def splitChild (parent child : Nat) (filterDigest : Terminal.Bytes 32) (closing : Cut)
    (reservation : ForkReservation) (childEligible listed : Bool)
    (lineage : Option Birth) (filtered : Option FilteredBirth) : Bool :=
  reservation.completed && childEligible &&
    match childBirth parent listed lineage, filtered with
    | .forked _, some birth => decide
        (birth.parent = parent ∧ birth.child = child ∧ birth.position = closing.position ∧
          some birth.time = closing.time ∧ birth.filterDigest = some filterDigest)
    | _, _ => false

theorem hidden_preparations_never_qualify_for_a_split
    (parent child : Nat) (digest : Terminal.Bytes 32) (closing : Cut)
    (retryMatches settled unexpired live listed : Bool)
    (lineage : Option Birth) (filtered : Option FilteredBirth) :
    splitChild parent child digest closing (.hidden retryMatches settled unexpired)
      live listed lineage filtered = false := by
  simp [splitChild, ForkReservation.completed]

theorem a_split_child_matches_the_completed_filtered_fork_at_the_exact_cut
    (parent child : Nat) (filterDigest : Terminal.Bytes 32) (closing : Cut)
    (reservation : ForkReservation) (childEligible listed : Bool)
    (lineage : Option Birth) (filtered : Option FilteredBirth) :
    splitChild parent child filterDigest closing reservation childEligible listed lineage filtered = true ↔
      reservation.completed = true ∧ childEligible = true ∧
        (∃ cut, listed = true ∧ lineage = some (.fork parent cut)) ∧
        (∃ birth, filtered = some birth ∧ birth.parent = parent ∧ birth.child = child ∧
          birth.position = closing.position ∧ some birth.time = closing.time ∧ birth.filterDigest = some filterDigest) := by
  have forkWitness : (∃ cut, childBirth parent listed lineage = .forked cut) ↔
      ∃ cut, listed = true ∧ lineage = some (.fork parent cut) := by
    constructor
    · rintro ⟨cut, witness⟩
      exact ⟨cut, (a_recorded_fork_requires_both_manifests parent listed lineage cut).mp witness⟩
    · rintro ⟨cut, witness⟩
      exact ⟨cut, (a_recorded_fork_requires_both_manifests parent listed lineage cut).mpr witness⟩
  rw [← forkWitness]
  cases observed : childBirth parent listed lineage <;> cases filtered <;>
    simp [splitChild, observed, and_assoc]

def expectedTime (expected recorded : Option Int) : Bool := decide (expected = recorded)

theorem an_expected_time_checks_exactly_the_recorded_option (expected recorded : Option Int) :
    expectedTime expected recorded = true ↔ expected = recorded := by simp [expectedTime]

def lookupTime (cut : Nat) (newestFirst : List (Nat × Int)) : Option Int :=
  if cut = 0 then none else (newestFirst.find? (fun event => decide (event.1 ≤ cut))).map Prod.snd

theorem no_batches_at_or_below_the_cut_returns_no_recorded_time (cut : Nat) (batches : List (Nat × Int))
    (noneBefore : ∀ batch ∈ batches, cut < batch.1) : lookupTime cut batches = none := by
  induction batches with
  | nil => by_cases zero : cut = 0 <;> simp [lookupTime, zero]
  | cons batch rest ih =>
      have after := noneBefore batch (by simp)
      have outside : ¬ batch.1 ≤ cut := by omega
      have smaller := ih (fun other member => noneBefore other (List.mem_cons_of_mem _ member))
      by_cases zero : cut = 0
      · simp [lookupTime, zero]
      · simpa [lookupTime, zero, List.find?_cons, outside] using smaller

def optionalCap (minimum cap : Int) : Option Int := if cap = minimum then none else some cap

inductive MarkerTime where
  | unscoped (cap : Int)
  | scoped (reported : Option Int)

def restoreCapTime (minimum : Int) (cut : Nat) (markers : List (Nat × MarkerTime)) (batches : List (Nat × Int)) : Option Int :=
  match markers.find? (fun marker => decide (marker.1 = cut)) with
  | some (_, .unscoped cap) => optionalCap minimum cap
  | some (_, .scoped reported) => reported
  | none => lookupTime cut batches

theorem a_restore_marker_uses_its_cap_instead_of_the_batch_predecessor
    (minimum cap : Int) (cut : Nat) (markers : List (Nat × MarkerTime)) (batches : List (Nat × Int))
    (marker : markers.find? (fun mark => decide (mark.1 = cut)) = some (cut, .unscoped cap)) :
    restoreCapTime minimum cut markers batches = optionalCap minimum cap := by
  simp [restoreCapTime, marker]

theorem a_marker_without_a_cap_has_no_cut_time
    (minimum : Int) (cut : Nat) (markers : List (Nat × MarkerTime)) (batches : List (Nat × Int))
    (marker : markers.find? (fun mark => decide (mark.1 = cut)) = some (cut, .unscoped minimum)) :
    restoreCapTime minimum cut markers batches = none := by
  simp [restoreCapTime, marker, optionalCap]

theorem a_scoped_marker_uses_the_reported_option_even_when_absent
    (minimum : Int) (cut : Nat) (markers : List (Nat × MarkerTime)) (batches : List (Nat × Int))
    (reported : Option Int)
    (marker : markers.find? (fun mark => decide (mark.1 = cut)) = some (cut, .scoped reported)) :
    restoreCapTime minimum cut markers batches = reported := by
  simp [restoreCapTime, marker]

def parkedCut (minimum : Int) (cut : Nat) (markers : List (Nat × MarkerTime)) (batches : List (Nat × Int)) : Cut :=
  ⟨cut, if cut = 0 then none else restoreCapTime minimum cut markers batches⟩

def exposeRestore (staged : Cut) (scopeTime : Option Int) : Option Cut :=
  if staged.time = scopeTime then some staged else none

theorem a_parked_heads_cut_passes_the_terminal_time_check
    (minimum : Int) (cut : Nat) (markers : List (Nat × MarkerTime)) (batches : List (Nat × Int)) :
    expectedTime (parkedCut minimum cut markers batches).time
      (if cut = 0 then none else restoreCapTime minimum cut markers batches) = true := by
  simp [parkedCut, expectedTime]

theorem an_exposed_restore_retains_the_checked_cap
    (minimum : Int) (cut : Nat) (markers : List (Nat × MarkerTime)) (batches : List (Nat × Int))
    (scopeTime : Option Int) (visible : Cut)
    (exposed : exposeRestore (parkedCut minimum cut markers batches) scopeTime = some visible) :
    visible.position = cut ∧ visible.time = scopeTime ∧
      expectedTime visible.time (if cut = 0 then none else restoreCapTime minimum cut markers batches) = true := by
  by_cases same : (parkedCut minimum cut markers batches).time = scopeTime
  · have retained : parkedCut minimum cut markers batches = visible := by
      simpa [exposeRestore, same] using exposed
    subst visible
    exact ⟨rfl, same, a_parked_heads_cut_passes_the_terminal_time_check minimum cut markers batches⟩
  · simp [exposeRestore, same] at exposed

structure AdoptionCut where
  database : Nat
  cut : Cut
  frameDigest : Option Nat

def movedEndDigest (source : AdoptionCut) (position : Nat) : Option Nat :=
  if position ≠ 0 ∧ source.cut.position = position then source.frameDigest else none

def prepareAdoption (source : AdoptionCut) (minimum : Int) (position : Nat)
    (markers : List (Nat × MarkerTime)) (batches : List (Nat × Int)) : AdoptionCut :=
  ⟨source.database, parkedCut minimum position markers batches, movedEndDigest source position⟩

def installAdoption (pending : AdoptionCut) (occupied : Bool) (database position : Nat) : Option AdoptionCut :=
  if occupied = false ∧ pending.database = database ∧ pending.cut.position = position then some pending else none

theorem adoption_can_only_publish_the_requested_databases_cut (pending installed : AdoptionCut)
    (occupied : Bool) (database position : Nat)
    (adopted : installAdoption pending occupied database position = some installed) :
    occupied = false ∧ installed.database = database ∧ installed.cut.position = position ∧ installed = pending := by
  by_cases eligible : occupied = false ∧ pending.database = database ∧ pending.cut.position = position
  · have retained : pending = installed := by simpa [installAdoption, eligible] using adopted
    subst installed
    exact ⟨eligible.1, eligible.2.1, eligible.2.2, rfl⟩
  · simp [installAdoption, eligible] at adopted

theorem an_adopted_heads_cut_passes_the_terminal_time_check (source installed : AdoptionCut)
    (minimum : Int) (position : Nat) (markers : List (Nat × MarkerTime)) (batches : List (Nat × Int))
    (adopted : installAdoption (prepareAdoption source minimum position markers batches)
      false source.database position = some installed) :
    expectedTime installed.cut.time (if position = 0 then none else restoreCapTime minimum position markers batches) = true := by
  have retained := (adoption_can_only_publish_the_requested_databases_cut _ _ _ _ _ adopted).2.2.2
  rw [retained]
  exact a_parked_heads_cut_passes_the_terminal_time_check minimum position markers batches

theorem an_adopted_positive_cut_keeps_the_moved_frames_digest (source installed : AdoptionCut)
    (minimum : Int) (position : Nat) (markers : List (Nat × MarkerTime)) (batches : List (Nat × Int))
    (positive : position ≠ 0) (same : source.cut.position = position)
    (adopted : installAdoption (prepareAdoption source minimum position markers batches)
      false source.database position = some installed) : installed.frameDigest = source.frameDigest := by
  have retained := (adoption_can_only_publish_the_requested_databases_cut _ _ _ _ _ adopted).2.2.2
  simp [retained, prepareAdoption, movedEndDigest, positive, same]

inductive Placement where
  | awakeHere | awakeElsewhere | moved | ended
  | parked (through : Nat) (recorded : Option Int)

def afterLocalPark (observed : Placement) (reread : Option Placement) : Option Placement :=
  match observed with
  | .awakeHere => reread
  | other => some other

inductive Mode where
  | order | recover
  deriving DecidableEq

def route (placement : Placement) (expected : Cut) (checked : Check) : Option Mode :=
  match placement with
  | .ended => some .recover
  | .parked through recorded =>
      if through = expected.position ∧ expectedTime expected.time recorded = true ∧ checked = .atCut then
        some .order else none
  | .awakeHere | .awakeElsewhere | .moved => none

theorem an_order_checks_the_parked_position_time_and_successor (placement : Placement) (expected : Cut)
    (checked : Check) : route placement expected checked = some .order ↔
      ∃ through recorded, placement = .parked through recorded ∧ through = expected.position ∧
        expected.time = recorded ∧ checked = .atCut := by
  cases placement with
  | parked through recorded =>
      have order : route (.parked through recorded) expected checked = some .order ↔
          through = expected.position ∧ expected.time = recorded ∧ checked = .atCut := by
        by_cases admitted : through = expected.position ∧ expected.time = recorded ∧ checked = .atCut <;>
          simp [route, an_expected_time_checks_exactly_the_recorded_option, admitted]
      rw [order]
      constructor
      · intro admitted
        exact ⟨through, recorded, rfl, admitted⟩
      · rintro ⟨_, _, sameParked, admitted⟩
        injection sameParked with sameThrough sameRecorded
        cases sameThrough
        cases sameRecorded
        exact admitted
  | awakeHere | awakeElsewhere | moved | ended => simp [route]

theorem an_awake_local_order_uses_the_head_reread_after_parking (reread : Option Placement)
    (expected : Cut) (checked : Check) :
    (afterLocalPark .awakeHere reread).bind (fun head => route head expected checked) =
      reread.bind (fun head => route head expected checked) := rfl

inductive Admission where
  | gone | begin (action : Terminal.Begin)

def start (mode : Mode) (record : Option Terminal.Record) (decision : Terminal.Decision) : Admission :=
  match mode, record with
  | .recover, none | .recover, some (.refused _ _) => .gone
  | _, _ => .begin (Terminal.begin record decision)

theorem an_ended_head_without_a_register_returns_gone (expected : Cut) (checked : Check)
    (decision : Terminal.Decision) :
    (route .ended expected checked).map (fun mode => start mode none decision) = some .gone := rfl

theorem recovery_cannot_begin_a_new_decision (record : Option Terminal.Record) (decision : Terminal.Decision) :
    start .recover record decision ≠ .begin .decide := by
  cases record with
  | none => simp [start]
  | some record =>
      cases record with
      | deciding other => by_cases same : other = decision <;> simp [start, Terminal.begin, same]
      | refused | sealed | dropped => simp [start, Terminal.begin]

theorem an_ended_head_cannot_begin_a_new_decision (expected : Cut) (checked : Check)
    (record : Option Terminal.Record) (decision : Terminal.Decision) :
    (route .ended expected checked).map (fun mode => start mode record decision) ≠ some (.begin .decide) := by
  intro begun
  exact recovery_cannot_begin_a_new_decision record decision (by simpa [route] using begun)

theorem an_ended_head_resumes_a_matching_pending_decision (decision : Terminal.Decision) :
    start .recover (some (.deciding decision)) decision = .begin .resume := by
  simp [start, Terminal.begin]

theorem an_ended_head_returns_the_standing_sealed_or_dropped_decision (asked kept : Terminal.Decision) :
    start .recover (some (.sealed kept)) asked = .begin (.stands kept) ∧
    start .recover (some (.dropped kept)) asked = .begin (.stands kept) := ⟨rfl, rfl⟩

theorem a_new_decision_requires_a_checked_parked_head (placement : Placement) (expected : Cut)
    (checked : Check) (record : Option Terminal.Record) (decision : Terminal.Decision)
    (begun : (route placement expected checked).map (fun mode => start mode record decision) =
      some (.begin .decide)) :
    ∃ through recorded, placement = .parked through recorded ∧ through = expected.position ∧
      expected.time = recorded ∧ checked = .atCut := by
  apply (an_order_checks_the_parked_position_time_and_successor placement expected checked).mp
  cases selected : route placement expected checked with
  | none =>
    rw [selected] at begun
    cases begun
  | some mode =>
      cases mode with
      | order => rfl
      | recover => exact False.elim (recovery_cannot_begin_a_new_decision record decision (by simpa [selected] using begun))

def terminalEnd (expected actual : Nat) : Option Nat := if expected = actual then some actual else none

theorem a_terminal_seal_installs_only_at_the_checked_position (through actual : Nat)
    (installed : terminalEnd through actual = some actual) : actual = through := by
  by_cases same : through = actual
  · exact same.symm
  · simp [terminalEnd, same] at installed

end RTDB.Serve.TerminalSuccessor
