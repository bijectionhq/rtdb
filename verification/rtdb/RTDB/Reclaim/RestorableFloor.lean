import Std

namespace RTDB.Serve.RestorableFloor

inductive FloorDecision where
  | departure
  | ended
  | read

def floorAction (held ended : Bool) : FloorDecision :=
  if held then (if ended then .ended else .read) else .departure

theorem only_a_live_local_head_supplies_the_floor (held ended : Bool) :
    floorAction held ended = .read ↔ held = true ∧ ended = false := by
  cases held <;> cases ended <;> simp [floorAction]

theorem departure_precedes_an_end (ended : Bool) :
    floorAction false ended = .departure := by
  simp [floorAction]

/-- Retired markers share a budget with the live writer. Descendant targets have their own budget. -/
def surveyFits (retired : Bool) (count maximum : Nat) : Prop :=
  count + (if retired then 1 else 0) ≤ maximum

theorem only_targets_can_fill_the_last_slot (maximum : Nat) :
    surveyFits false maximum maximum ∧ ¬ surveyFits true maximum maximum := by
  simp [surveyFits]

structure Cut where
  position : Nat
  time : Option Int
  deriving DecidableEq

/-- A bound only replaces a strictly later cut, so an equal position never changes its time witness. -/
def lowerCut (current : Cut) (bound : Option Cut) : Cut :=
  match bound with
  | none => current
  | some cut => if current.position ≤ cut.position then current else cut

/-- The live incarnation has no restore cap. Every incarnation shares the fork birth bound. -/
def incarnationFloor (database : Cut) (cap birth : Option Cut) : Cut :=
  lowerCut (lowerCut database cap) birth

theorem incarnation_floor_respects_both_bounds (database cap birth : Cut) :
    (incarnationFloor database (some cap) (some birth)).position =
      min (min database.position cap.position) birth.position := by
  have step (a b : Cut) : (lowerCut a (some b)).position = min a.position b.position := by
    simp only [lowerCut, Nat.min_def]
    split <;> rfl
  rw [incarnationFloor, step, step]

theorem a_tied_birth_retains_the_retiring_cut (database cap birth : Cut)
    (earlier : cap.position < database.position) (tied : birth.position = cap.position) :
    incarnationFloor database (some cap) (some birth) = cap := by
  simp [incarnationFloor, lowerCut, Nat.not_le.mpr earlier, tied]

structure Head where
  database : Nat
  version : Nat
  writerEpoch : Nat
  lastSeal : Nat
  recorded : Cut
  floor : Cut
  feedTail : Nat

def raiseAnnex (head : Head) (expected : Nat) (candidate : Cut) : Option Head :=
  if expected = head.version ∧ head.floor.position < candidate.position then
    some { head with version := head.version + 1, floor := candidate }
  else none

theorem an_annex_raise_preserves_the_scope_cut_and_feed (head updated : Head) (expected : Nat)
    (candidate : Cut) (won : raiseAnnex head expected candidate = some updated) :
    updated.version = head.version + 1 ∧ updated.database = head.database ∧
      updated.writerEpoch = head.writerEpoch ∧ updated.lastSeal = head.lastSeal ∧
      updated.recorded = head.recorded ∧ updated.feedTail = head.feedTail ∧
      updated.floor = candidate ∧ head.floor.position < updated.floor.position := by
  by_cases allowed : expected = head.version ∧ head.floor.position < candidate.position
  · have eq : { head with version := head.version + 1, floor := candidate } = updated := by
      simpa [raiseAnnex, allowed] using won
    subst updated
    exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, allowed.2⟩
  · simp [raiseAnnex, allowed] at won

def trimReady (version prepared : Nat) (pending : Bool) : Prop :=
  version = prepared ∧ pending = false

def deadlineBlocks (reserved : Option Nat) (position : Nat) : Prop :=
  ∃ group, reserved = some group ∧ group ≤ position

def floorReached (stored target : Nat) : Prop := target ≤ stored

/-- An admitted raise over a reserved group leaves the group above the physical archive boundary. -/
theorem reserved_append_survives (position group : Nat)
    (free : ¬deadlineBlocks (some group) position) : position < group :=
  Nat.lt_of_not_ge (fun held => free ⟨group, rfl, held⟩)

/-- A successful raise satisfies the requested floor and consumes its trim's head revision. -/
theorem raise_consumes_trim (head updated : Head) (candidate : Cut) (prepared : Nat)
    (pending : Bool) (ready : trimReady head.version prepared pending)
    (won : raiseAnnex head head.version candidate = some updated) :
    floorReached updated.floor.position candidate.position ∧ ¬trimReady updated.version prepared false := by
  obtain ⟨next, _, _, _, _, _, stored, _⟩ :=
    an_annex_raise_preserves_the_scope_cut_and_feed head updated head.version candidate won
  constructor
  · rw [stored]
    exact Nat.le_refl _
  · intro stale
    exact (Nat.ne_of_lt (Nat.lt_succ_self head.version)) (ready.1.trans (stale.1.symm.trans next))

def sealHead (head : Head) (expected writerEpoch : Nat) (recorded : Cut) : Option Head :=
  if expected = head.version then
    some { head with
      version := head.version + 1
      lastSeal := head.version + 1
      writerEpoch := writerEpoch
      recorded := recorded
      feedTail := head.feedTail + 1 }
  else none

theorem a_seal_inherits_the_annex_from_the_version_it_replaces (head installed : Head)
    (expected writerEpoch : Nat) (recorded : Cut)
    (won : sealHead head expected writerEpoch recorded = some installed) : installed.floor = head.floor := by
  by_cases current : expected = head.version
  · have eq : { head with
        version := head.version + 1
        lastSeal := head.version + 1
        writerEpoch := writerEpoch
        recorded := recorded
        feedTail := head.feedTail + 1 } = installed := by
      simpa [sealHead, current] using won
    exact (congrArg Head.floor eq).symm
  · simp [sealHead, current] at won

inductive FloorObservation where
  | waiting | refused
  | returned (head : Head)
  | read (head : Head)

def confirmedFloor (database : Nat) (observation : FloorObservation) : Option Cut :=
  match observation with
  | .waiting | .refused => none
  | .returned head | .read head => if head.database = database then some head.floor else none

theorem confirmed_floor_names_the_head_and_database (database : Nat) (observation : FloorObservation)
    (floor : Cut) (confirmed : confirmedFloor database observation = some floor) :
    ∃ head, (observation = .returned head ∨ observation = .read head) ∧
      head.database = database ∧ head.floor = floor := by
  cases observation with
  | waiting | refused => simp [confirmedFloor] at confirmed
  | returned head =>
      by_cases named : head.database = database
      · exact ⟨head, Or.inl rfl, named, by simpa [confirmedFloor, named] using confirmed⟩
      · simp [confirmedFloor, named] at confirmed
  | read head =>
      by_cases named : head.database = database
      · exact ⟨head, Or.inr rfl, named, by simpa [confirmedFloor, named] using confirmed⟩
      · simp [confirmedFloor, named] at confirmed

structure Pack where
  database : Nat
  last : Nat
  birth : Bool

def retirePack (database : Nat) (observation : FloorObservation) (pack : Pack) : Bool :=
  match confirmedFloor database observation with
  | none => false
  | some floor => decide (pack.database = database ∧ pack.last < floor.position)

theorem a_retired_pack_is_strictly_below_its_own_committed_floor
    (database : Nat) (observation : FloorObservation) (pack : Pack)
    (retired : retirePack database observation pack = true) :
    ∃ head, (observation = .returned head ∨ observation = .read head) ∧
      head.database = pack.database ∧ pack.last < head.floor.position := by
  cases selected : confirmedFloor database observation with
  | none => simp [retirePack, selected] at retired
  | some floor =>
      have eligible : pack.database = database ∧ pack.last < floor.position := by
        simpa [retirePack, selected] using retired
      obtain ⟨head, source, named, annex⟩ := confirmed_floor_names_the_head_and_database database observation floor selected
      exact ⟨head, source, named.trans eligible.1.symm, annex.symm ▸ eligible.2⟩

theorem a_pack_covering_the_floor_is_retained (head : Head) (pack : Pack)
    (coversFloor : head.floor.position ≤ pack.last) :
    retirePack head.database (.returned head) pack = false ∧
    retirePack head.database (.read head) pack = false := by
  simp [retirePack, confirmedFloor, Nat.not_lt.mpr coversFloor]

/-- Collection lets a pack below the floor go only once its last decision's retries have expired at the keepers' witnessed
lower bound (`Archive::evidence_bound`). No witness keeps it, and a pack with no timed frame holds no decision. -/
def letPackGo (database : Nat) (observation : FloorObservation) (retention : Int) (lower lastDecision : Option Int)
    (pack : Pack) : Bool :=
  retirePack database observation pack &&
    match lastDecision, lower with
    | none, _ => true
    | some _, none => false
    | some time, some now => decide (time + retention ≤ now)

/-- Every receipt decided in a pack that is gone has passed its horizon at the witness that let the pack go. -/
theorem a_pack_let_go_answers_no_live_retry (database : Nat) (observation : FloorObservation)
    (retention time decided horizon : Int) (lower : Option Int) (pack : Pack)
    (inPack : decided ≤ time) (promised : horizon ≤ decided + retention)
    (gone : letPackGo database observation retention lower (some time) pack = true) :
    ∃ now, lower = some now ∧ horizon ≤ now := by
  cases lower with
  | none => simp [letPackGo] at gone
  | some now =>
      have past : retirePack database observation pack = true ∧ time + retention ≤ now := by
        simpa [letPackGo] using gone
      exact ⟨now, rfl, by omega⟩

/-- The floor alone does not decide: it retires a pack whose decision still answers a retry. -/
theorem the_floor_alone_would_drop_a_live_retry (head : Head) (pack : Pack) (own : head.database = pack.database)
    (below : pack.last < head.floor.position) :
    retirePack head.database (.returned head) pack = true ∧
      letPackGo head.database (.returned head) 24 (some 10) (some 0) pack = false := by
  simp [letPackGo, retirePack, confirmedFloor, own, below]

def collectablePack (database : Nat) (observation : FloorObservation) (disposed : Bool) (pack : Pack) : Bool :=
  if disposed then decide (pack.database = database) else retirePack database observation pack

theorem a_pack_is_collectable_strictly_below_the_observed_floor_or_on_disposal
    (database : Nat) (observation : FloorObservation) (disposed : Bool) (pack : Pack) :
    collectablePack database observation disposed pack = true ↔ pack.database = database ∧
      (disposed = true ∨ ∃ floor, confirmedFloor database observation = some floor ∧ pack.last < floor.position) := by
  cases disposed <;> cases selected : confirmedFloor database observation <;>
    simp [collectablePack, retirePack, selected]

structure Root where
  database : Nat
  id : Nat
  position : Nat
  time : Int
  deriving DecidableEq

def atOrBelow (floor : Cut) (readTime : Int) (root : Root) : Bool :=
  decide (root.position ≤ floor.position ∧ root.time ≤ floor.time.getD (-9223372036854775808) ∧
    root.time ≤ readTime)

def floorBasis (floor : Cut) (readTime : Int) (newestFirst : List Root) : Option Root :=
  newestFirst.find? (atOrBelow floor readTime)

def retireRoot (database : Nat) (observation : FloorObservation) (readTime : Int)
    (published : List Root) («protected» : Bool) (root : Root) : Bool :=
  match confirmedFloor database observation with
  | none => false
  | some floor => decide (root.database = database) && atOrBelow floor readTime root && !«protected» &&
      decide (floorBasis floor readTime published ≠ some root)

theorem reclamation_cannot_use_an_unfinished_raise (database : Nat) (pack : Pack) (root : Root)
    (readTime : Int) (published : List Root) («protected» : Bool) :
    retirePack database .waiting pack = false ∧
      retireRoot database .waiting readTime published «protected» root = false := ⟨rfl, rfl⟩

theorem the_basis_at_or_below_the_floor_is_retained (head : Head) (readTime : Int)
    (published : List Root) («protected» : Bool) (root : Root)
    (basis : floorBasis head.floor readTime published = some root) :
    retireRoot head.database (.returned head) readTime published «protected» root = false ∧
    retireRoot head.database (.read head) readTime published «protected» root = false := by
  simp [retireRoot, confirmedFloor, basis]

theorem root_reclamation_uses_its_own_observed_annex (database : Nat) (observation : FloorObservation)
    (readTime : Int) (published : List Root) («protected» : Bool) (root : Root)
    (retired : retireRoot database observation readTime published «protected» root = true) :
    ∃ head, (observation = .returned head ∨ observation = .read head) ∧
      head.database = root.database ∧ root.position ≤ head.floor.position ∧
      root.time ≤ head.floor.time.getD (-9223372036854775808) := by
  cases selected : confirmedFloor database observation with
  | none => simp [retireRoot, selected] at retired
  | some floor =>
      have eligible : root.database = database ∧
          (root.position ≤ floor.position ∧ root.time ≤ floor.time.getD (-9223372036854775808) ∧
          root.time ≤ readTime) ∧
          «protected» = false ∧ floorBasis floor readTime published ≠ some root := by
        simpa [retireRoot, selected, atOrBelow, and_assoc] using retired
      obtain ⟨head, source, named, annex⟩ := confirmed_floor_names_the_head_and_database database observation floor selected
      exact ⟨head, source, named.trans eligible.1.symm, annex.symm ▸ eligible.2.1.1, annex.symm ▸ eligible.2.1.2.1⟩

end RTDB.Serve.RestorableFloor
