import RTDB.Read.ReturnedRegion
import RTDB.Erase.ReplacedRegion
import RTDB.Writer.RegionExposure

set_option autoImplicit false

/-!
# RTDB.System.RegionLoss

What the loss of a region means for one fork family, over any number of losses. Each loss leaves a region behind that keeps
its copies and may come back. The family lives on in the current region.

`a_region_loss` states three things about one history at once:

* a loss costs at most the number of acknowledged user commits that the cell allows;
* once the current region masks an erase, a lost region can show its rows only for the life of one observation after its own
  fence, however many losses follow;
* once the erase is purged, no region holds or shows them.

Each guard has a counterexample: the returned region that answers without asking the witness
(`without_the_gate_a_returned_region_shows_an_erased_row`), the second loss whose image forgets the first
(`a_second_loss_that_forgets_the_first_purges_a_row_that_a_region_holds`) and the writer without a limit
(`RTDB.Writer.RegionExposure.without_a_limit_the_loss_grows`).

Premises, and who discharges them:

* `linear` and `clock` of every lost region: `RTDB.Read.ReturnedRegion`.
* `settled` and `truthful`: `RTDB.Erase.ReplacedRegion`. The second is the operator's word, and nothing checks it.
* `placed`: only a region the family was lost from keeps copies outside the current one. Every import goes through
  `inherit_birth`, by call-site reading.
* That the current region shows no masked row is the definition of `shows` here. `RTDB.Read` proves it of a read.
-/

namespace RTDB.System.RegionLoss

/-- The source may have moved during a partner read or during publication of the birth. -/
inductive LossObservation where
  | changed
  | regressed
  | stable

def recheck (head manifest writer cell : Bool) (before now : Int) : LossObservation :=
  if head && manifest && writer then
    if cell = true ∧ before ≤ now then .stable else .regressed
  else .changed

theorem recheck_stable_iff (head manifest writer cell : Bool) (before now : Int) :
    recheck head manifest writer cell before now = .stable ↔
      head = true ∧ manifest = true ∧ writer = true ∧ cell = true ∧ before ≤ now := by
  cases head <;> cases manifest <;> cases writer <;> cases cell <;>
    by_cases h : before ≤ now <;> simp [recheck, h]

theorem changed_writer_withholds_the_certificate (head manifest cell : Bool) (before now : Int) :
    recheck head manifest false cell before now = .changed := by
  simp [recheck]

#print axioms recheck_stable_iff
#print axioms changed_writer_withholds_the_certificate

/-- Requesting a fence checks the witness observation before the write. -/
def mayRequest (now requested : Int) : Bool := decide (now < requested)

/-- A later renewal for this loss can cover a shorter request. -/
def coversRequest (sameLoss : Bool) (requested recorded : Int) : Bool :=
  sameLoss && decide (requested ≤ recorded)

theorem a_fence_covers_the_admitted_interval {now requested recorded : Int} {sameLoss : Bool}
    (live : mayRequest now requested = true)
    (covers : coversRequest sameLoss requested recorded = true) :
    sameLoss = true ∧ now < recorded := by
  simp [mayRequest] at live
  simp [coversRequest] at covers
  exact ⟨covers.1, Int.lt_of_lt_of_le live covers.2⟩

#print axioms a_fence_covers_the_admitted_interval

def destinationMatches (cell region : Bool) : Bool := cell && region

theorem the_control_and_partner_agree_on_the_destination
    {namedCell namedRegion controlCell controlRegion partnerCell partnerRegion : Nat}
    (control : destinationMatches (decide (namedCell = controlCell)) (decide (namedRegion = controlRegion)) = true)
    (partner : destinationMatches (decide (namedCell = partnerCell)) (decide (namedRegion = partnerRegion)) = true) :
    controlCell = partnerCell ∧ controlRegion = partnerRegion := by
  simp [destinationMatches] at control partner
  exact ⟨control.1.symm.trans partner.1, control.2.symm.trans partner.2⟩

#print axioms the_control_and_partner_agree_on_the_destination

def freshReplacement (database : Nat) (named : Bool) : Bool :=
  decide (database ≠ 0) && !named

theorem a_named_source_cannot_be_its_own_replacement {source database : Nat} {named : Bool}
    (listed : source = database → named = true) (fresh : freshReplacement database named = true) :
    database ≠ source ∧ database ≠ 0 := by
  simp [freshReplacement] at fresh
  exact ⟨fun h => Bool.false_ne_true (fresh.2.symm.trans (listed h.symm)), fresh.1⟩

#print axioms a_named_source_cannot_be_its_own_replacement

def exportableBirth (localRealm statement : Bool) : Bool := statement && localRealm

def servingCut (live ownDatabase recorded : Bool) : Bool := live && ownDatabase && recorded

def keepsSeat (same : Bool) (epoch wanted : Nat) (transient : Bool) : Bool :=
  same && !transient && decide (epoch = wanted)

theorem a_capture_bears_the_local_birth_of_the_recorded_writer
    {localRealm statement live ownDatabase recorded same transient : Bool} {epoch wanted : Nat}
    (birth : exportableBirth localRealm statement = true)
    (cut : servingCut live ownDatabase recorded = true)
    (held : keepsSeat same epoch wanted transient = true) :
    localRealm = true ∧ statement = true ∧ live = true ∧ ownDatabase = true ∧ recorded = true ∧
      same = true ∧ transient = false ∧ epoch = wanted := by
  simp [exportableBirth] at birth
  simp [servingCut, and_assoc] at cut
  simp [keepsSeat, and_assoc] at held
  exact ⟨birth.2, birth.1, cut.1, cut.2.1, cut.2.2, held⟩

#print axioms a_capture_bears_the_local_birth_of_the_recorded_writer

def wholeSource (source image replacement point : Nat) (filtered : Bool) : Bool :=
  decide (source = image ∧ source = point ∧ replacement ≠ 0 ∧ replacement ≠ source ∧ filtered = false)

inductive BirthJudgment where
  | mismatch
  | immutable
  | admitBirth

def birthCheck (whole bound cut family : Bool) (since cutTime : Int) (immutable : Bool) : BirthJudgment :=
  if whole = true ∧ bound = true ∧ cut = true ∧ family = true ∧ since = cutTime then
    if immutable then .immutable else .admitBirth
  else .mismatch

theorem a_replacement_inherits_only_the_whole_mutable_image
    {source image replacement point : Nat} {filtered bound cut family immutable : Bool} {since cutTime : Int}
    (accepted : birthCheck (wholeSource source image replacement point filtered)
      bound cut family since cutTime immutable = .admitBirth) :
    source = image ∧ source = point ∧ replacement ≠ 0 ∧ replacement ≠ source ∧ filtered = false ∧
      bound = true ∧ cut = true ∧ family = true ∧ since = cutTime ∧ immutable = false := by
  unfold birthCheck at accepted
  split at accepted
  · rename_i h
    obtain ⟨whole, boundOk, cutOk, familyOk, timeOk⟩ := h
    simp [wholeSource] at whole
    obtain ⟨sameImage, samePoint, named, distinct, unfiltered⟩ := whole
    cases immutable
    · exact ⟨sameImage, samePoint, named, distinct, unfiltered, boundOk, cutOk, familyOk, timeOk, rfl⟩
    · simp at accepted
  · contradiction

#print axioms a_replacement_inherits_only_the_whole_mutable_image

def siblingEnd (founder candidate : Nat) (held expires : Int) : Int :=
  if founder = candidate then max held expires else held

theorem the_family_window_covers_every_sibling (founder candidate : Nat) (held expires : Int) :
    held ≤ siblingEnd founder candidate held expires ∧
      (founder = candidate → expires ≤ siblingEnd founder candidate held expires) ∧
      (founder ≠ candidate → siblingEnd founder candidate held expires = held) := by
  by_cases same : founder = candidate
  · simp [siblingEnd, same, Int.le_max_left, Int.le_max_right]
  · simp [siblingEnd, same]

#print axioms the_family_window_covers_every_sibling

def rootSource (image lost : Nat) : Bool := decide (image = lost)

def sameBasis (database : Bool) (version bound : Nat) : Bool := database && decide (version = bound)

def exactCut (basis : Bool) (time certified : Int) : Bool := basis && decide (time = certified)

def wholePoint (cut filtered : Bool) : Bool := cut && !filtered

def rootAdmitted (source binding point : Bool) : Bool := source && binding && point

theorem a_born_root_keeps_the_certified_version_and_instant
    {image lost version bound : Nat} {time certified : Int} {database binding filtered : Bool}
    (accepted : rootAdmitted (rootSource image lost) binding
      (wholePoint (exactCut (sameBasis database version bound) time certified) filtered) = true) :
    image = lost ∧ binding = true ∧ database = true ∧ version = bound ∧ time = certified ∧ filtered = false := by
  simpa [rootAdmitted, rootSource, wholePoint, exactCut, sameBasis, and_assoc] using accepted

#print axioms a_born_root_keeps_the_certified_version_and_instant

def retryRoot (matching empty : Bool) : Bool := matching && empty

def liveReplacement (disposed : Bool) : Bool := !disposed

inductive HeadOrigin where
  | created
  | reopened (same : Bool)

def headStands : HeadOrigin → Bool
  | .created => true
  | .reopened same => same

theorem a_reopened_head_keeps_the_published_birth
    {matching empty same : Bool} (published : retryRoot matching empty = true)
    (confirmed : headStands (.reopened same) = true) :
    matching = true ∧ empty = true ∧ same = true := by
  simp [retryRoot] at published
  exact ⟨published.1, published.2, confirmed⟩

theorem a_disposed_replacement_can_neither_inherit_nor_publish
    {beforeInheritance beforePublication : Bool}
    (inherits : liveReplacement beforeInheritance = true)
    (publishes : liveReplacement beforePublication = true) :
    beforeInheritance = false ∧ beforePublication = false := by
  simp [liveReplacement] at inherits publishes
  exact ⟨inherits, publishes⟩

#print axioms a_reopened_head_keeps_the_published_birth
#print axioms a_disposed_replacement_can_neither_inherit_nor_publish

def acceptsEvidence (bucket installed opened sameRoot : Bool) : Bool :=
  if installed then bucket && opened && sameRoot else bucket && !opened

theorem a_settled_birth_needs_the_checked_root (bucket opened sameRoot : Bool) :
    acceptsEvidence bucket true opened sameRoot = true ↔
      bucket = true ∧ opened = true ∧ sameRoot = true := by
  simp [acceptsEvidence, and_assoc]

theorem source_evidence_never_carries_a_root (bucket opened sameRoot : Bool) :
    acceptsEvidence bucket false opened sameRoot = true ↔ bucket = true ∧ opened = false := by
  simp [acceptsEvidence]

#print axioms a_settled_birth_needs_the_checked_root
#print axioms source_evidence_never_carries_a_root

open RTDB.Read.ReturnedRegion (Observation observed State.answers a_replaced_region_answers_only_within_the_bound)
open RTDB.Erase.ReplacedRegion (purges outstanding imported every_loss_of_the_chain_is_recorded
  a_purged_erase_has_no_copy_after_any_number_of_losses)

/-- One region the family was lost from. -/
structure Lost where
  /-- When its writer generation was retired. -/
  fenced : Nat
  /-- The reads of the witness that a node there got answered. -/
  seen : List Observation
  /-- What its host measures at `now` since a read began. -/
  age : Nat → Nat → Nat

inductive Region where
  | current
  /-- The region of the loss at this place of the chain. -/
  | lost (place : Nat)

/-- One erase of the family: who still holds a copy of its rows, and what was recorded of it. -/
structure Erase (Copy : Type) where
  losses : List Lost
  here : Copy → Prop
  there : Nat → Copy → Prop
  settledHere : Bool
  stated : List Nat

variable {Copy : Type}

/-- The losses that the imports recorded, oldest first. -/
def Erase.recorded (erase : Erase Copy) : List Nat := (List.range erase.losses.length).foldl imported []

/-- Whether the erase is reported as purged. -/
def Erase.purged (erase : Erase Copy) : Bool :=
  purges erase.settledHere (outstanding erase.recorded erase.stated)

/-- Whether a node of the region shows the copy at `now`. The current region masks the erase. A lost one learned nothing of
it, so there only the gate stands between the copy and a reader. -/
def shows (gated : Bool) (lives : Nat) (erase : Erase Copy) (now : Nat) : Region → Copy → Prop
  | .current, _ => False
  | .lost place, copy => ∃ region, erase.losses[place]? = some region ∧ erase.there place copy ∧
      (gated = true → (observed region.seen).answers (region.age now) lives = true)

/-- What the witness and the host clocks promise of every lost region. -/
structure Witnessed (stretch : Nat) (losses : List Lost) : Prop where
  linear : ∀ region ∈ losses, ∀ o ∈ region.seen, region.fenced ≤ o.begun → o.serving = false
  clock : ∀ region ∈ losses, ∀ now begun, now ≤ begun + stretch * region.age now begun

theorem an_erased_row_is_shown_only_by_a_lost_region_and_briefly {stretch lives now : Nat} {erase : Erase Copy}
    (witnessed : Witnessed stretch erase.losses) {region : Region} {copy : Copy}
    (shown : shows true lives erase now region copy) :
    ∃ place lost, region = .lost place ∧ erase.losses[place]? = some lost ∧ now < lost.fenced + stretch * lives := by
  cases region with
  | current => exact False.elim shown
  | lost place =>
    obtain ⟨lost, at_, _, answers⟩ := shown
    have member : lost ∈ erase.losses := List.mem_of_getElem? at_
    exact ⟨place, lost, rfl, at_, a_replaced_region_answers_only_within_the_bound (witnessed.linear lost member)
      (witnessed.clock lost member now) (answers rfl)⟩

theorem a_purged_row_is_held_nowhere {erase : Erase Copy}
    (settled : erase.settledHere = true → ∀ copy, ¬ erase.here copy)
    (placed : ∀ place copy, erase.there place copy → place < erase.losses.length)
    (truthful : ∀ place ∈ erase.stated, ∀ copy, ¬ erase.there place copy)
    (purged : erase.purged = true) :
    (∀ copy, ¬ erase.here copy) ∧ ∀ place copy, ¬ erase.there place copy := by
  refine a_purged_erase_has_no_copy_after_any_number_of_losses erase.here erase.there erase.settledHere erase.recorded
    erase.stated settled ?_ truthful purged
  intro place copy held
  show place ∈ (List.range erase.losses.length).foldl imported []
  rw [every_loss_of_the_chain_is_recorded]
  exact List.mem_range.mpr (placed place copy held)

/-- The law of a region loss. -/
theorem a_region_loss {stretch lives : Nat} {erase : Erase Copy} (limit : Nat)
    (history : List RTDB.Writer.RegionExposure.Event)
    (witnessed : Witnessed stretch erase.losses)
    (settled : erase.settledHere = true → ∀ copy, ¬ erase.here copy)
    (placed : ∀ place copy, erase.there place copy → place < erase.losses.length)
    (truthful : ∀ place ∈ erase.stated, ∀ copy, ¬ erase.there place copy) :
    (RTDB.Writer.RegionExposure.lost (RTDB.Writer.RegionExposure.run (some limit) history)).length ≤ limit ∧
    (∀ now, (∀ lost ∈ erase.losses, lost.fenced + stretch * lives ≤ now) →
      ∀ region copy, ¬ shows true lives erase now region copy) ∧
    (erase.purged = true → (∀ copy, ¬ erase.here copy) ∧ (∀ place copy, ¬ erase.there place copy) ∧
      ∀ gated now region copy, ¬ shows gated lives erase now region copy) := by
  refine ⟨RTDB.Writer.RegionExposure.a_loss_costs_at_most_the_limit limit history, ?_, ?_⟩
  · intro now over region copy shown
    obtain ⟨place, lost, _, at_, early⟩ := an_erased_row_is_shown_only_by_a_lost_region_and_briefly witnessed shown
    exact Nat.lt_irrefl _ (Nat.lt_of_lt_of_le early (over lost (List.mem_of_getElem? at_)))
  · intro purged
    obtain ⟨here, there⟩ := a_purged_row_is_held_nowhere settled placed truthful purged
    refine ⟨here, there, ?_⟩
    intro gated now region copy shown
    cases region with
    | current => exact False.elim shown
    | lost place =>
      obtain ⟨_, _, held, _⟩ := shown
      exact there place copy held

/-- A region cut off at its loss, at 1, whose last answered read of the witness began at 0. It comes back at 1000. -/
def returned : Lost := { fenced := 1, seen := [⟨0, true⟩], age := fun now begun => now - begun }

/-- The erase of one row in the replacement of that region. -/
def erasedAfter : Erase Unit :=
  { losses := [returned], here := fun _ => False, there := fun place _ => place = 0, settledHere := true, stated := [] }

/-- The premises hold of it, so the law is not empty. -/
theorem the_returned_region_keeps_the_promises : Witnessed 1 erasedAfter.losses := by
  constructor
  · intro region member o seen late
    have is : region = returned := by simpa [erasedAfter] using member
    subst is
    have same : o = ⟨0, true⟩ := by simpa [returned] using seen
    subst same
    exact absurd late (by decide)
  · intro region member now begun
    have is : region = returned := by simpa [erasedAfter] using member
    subst is
    show now ≤ begun + 1 * (now - begun)
    omega

theorem without_the_gate_a_returned_region_shows_an_erased_row :
    shows false 30 erasedAfter 1000 (.lost 0) () ∧ ¬ shows true 30 erasedAfter 1000 (.lost 0) () := by
  constructor
  · exact ⟨returned, rfl, rfl, fun gate => by cases gate⟩
  · intro shown
    obtain ⟨_, lost, _, at_, early⟩ :=
      an_erased_row_is_shown_only_by_a_lost_region_and_briefly the_returned_region_keeps_the_promises shown
    have is : lost ∈ erasedAfter.losses := List.mem_of_getElem? at_
    have is : lost = returned := by simpa [erasedAfter] using is
    subst is
    have early : 1000 < 1 + 1 * 30 := early
    omega

/-- The family was lost twice. The second loss is stated destroyed, and the first region still holds the row. With an image
that carries the first loss the erase waits. With one that forgets it the erase is purged. -/
theorem a_second_loss_that_forgets_the_first_purges_a_row_that_a_region_holds :
    ∃ erase : Erase Unit, erase.losses.length = 2 ∧ (∀ place ∈ erase.stated, ∀ copy, ¬ erase.there place copy) ∧
      erase.there 0 () ∧ erase.purged = false ∧
      purges erase.settledHere (outstanding ([0, 1].foldl (fun _ place => [place]) []) erase.stated) = true := by
  refine ⟨{ erasedAfter with losses := [returned, returned], stated := [1] }, rfl, ?_, rfl, by decide, by decide⟩
  intro place member copy held
  have second : place = 1 := by simpa using member
  have first : place = 0 := held
  omega

end RTDB.System.RegionLoss
