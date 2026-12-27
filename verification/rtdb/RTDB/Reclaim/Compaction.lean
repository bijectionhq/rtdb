import RTDB.Algebra.Rotation
import RTDB.Reclaim.Interval
import RTDB.Reclaim.Policy
import RTDB.Repr.Catalog

namespace RTDB.Reclaim.Compaction

open RTDB.Repr RTDB.Repr.Catalog

def interval (entry : Catalog.Life) : RTDB.Reclaim.Life := ⟨entry.admitted, entry.removed⟩

def covers (entry : Catalog.Life) (cut : Pos) : Prop :=
  (interval entry).contains cut

theorem root_intersects_life (entry : Catalog.Life) (lower upper : Pos)
    (nonempty : ∀ finish, entry.removed = some finish → entry.admitted < finish) :
    intervalLive (interval entry) lower upper ↔
      ∃ cut, lower ≤ cut ∧ cut ≤ upper ∧ covers entry cut :=
  interval_reach_iff nonempty

theorem life_interval (file : File) (admitted removed cut : Pos) :
    covers ⟨file, admitted, some removed⟩ cut ↔ admitted ≤ cut ∧ cut < removed := by
  simp [covers, interval, RTDB.Reclaim.Life.contains]

theorem live_matches_lifetimes_at_head (catalog : TableCat) (head : Pos)
    (matching : OpenLifeMatches catalog)
    (applied : LifetimesAtOrBefore catalog head) (file : File) :
    file ∈ catalog.live ↔ ∃ entry ∈ catalog.life, entry.file = file ∧ covers entry head := by
  constructor
  · intro retained
    obtain ⟨entry, present, key, openLife⟩ := (matching file).mp retained
    refine ⟨entry, present, key, (applied entry present).1, ?_⟩
    simp [interval, openLife]
  · rintro ⟨entry, present, key, reachable⟩
    cases removed : entry.removed with
    | none => exact (matching file).mpr ⟨entry, present, key, removed⟩
    | some close =>
      have past := (applied entry present).2 close removed
      have beforeClosing := reachable.2 close removed
      exact False.elim (Nat.not_lt_of_ge past beforeClosing)

theorem folded_catalog_matches_lifetimes (history : List (Pos × Record)) (head : Pos)
    (applied : ∀ entry ∈ history, entry.1 ≤ head) (file : File) :
    let catalog := foldCatalog {} history
    file ∈ catalog.live ↔ ∃ entry ∈ catalog.life, entry.file = file ∧ covers entry head := by
  apply live_matches_lifetimes_at_head
  · exact fold_preserves_open_life {} history (by simp [OpenLifeMatches])
  · exact fold_keeps_lifetimes_at_or_before {} history head (by simp [LifetimesAtOrBefore]) applied

theorem closing_keeps_earlier_roots (entry : Catalog.Life) (cut close : Pos)
    (openLife : entry.removed = none) (beforeClose : cut < close) :
    covers { entry with removed := some close } cut ↔ covers entry cut := by
  simp [covers, interval, RTDB.Reclaim.Life.contains, openLife, beforeClose]

theorem closing_excludes_the_removal_cut (entry : Catalog.Life) (close : Pos) :
    ¬ covers { entry with removed := some close } close := by
  simp [covers, interval, RTDB.Reclaim.Life.contains]

def HasFileAt (catalog : TableCat) (cut : Pos) (file : File) : Prop :=
  ∃ entry ∈ catalog.life, entry.file = file ∧ covers entry cut

private theorem closing_when_selected_keeps_past (entry : Catalog.Life) (selected : Bool)
    (cut close : Pos) (earlier : cut < close) :
    let updated := if selected && entry.removed.isNone then { entry with removed := some close } else entry
    updated.file = entry.file ∧ (covers updated cut ↔ covers entry cut) := by
  dsimp
  split
  · rename_i selectedAndOpen
    have openLife : entry.removed = none := by
      simp only [Bool.and_eq_true] at selectedAndOpen
      simpa using selectedAndOpen.2
    exact ⟨rfl, closing_keeps_earlier_roots entry cut close openLife earlier⟩
  · exact ⟨rfl, Iff.rfl⟩

theorem publication_keeps_earlier_files (catalog : TableCat) (publication : Publication)
    (position cut : Pos) (earlier : cut < position) (file : File) :
    HasFileAt (publish catalog position publication).1 cut file ↔ HasFileAt catalog cut file := by
  rw [publish_spec]
  split
  · simp only [HasFileAt, applyPublication, List.mem_append, List.mem_map]
    constructor
    · rintro ⟨entry, ⟨prior, present, rfl⟩ | ⟨output, _, rfl⟩, key, held⟩
      · have kept := closing_when_selected_keeps_past prior (publication.inputs.contains prior.file.name) cut position earlier
        exact ⟨prior, present, kept.1.symm.trans key, kept.2.mp held⟩
      · exact False.elim (Nat.not_le_of_lt earlier held.1)
    · rintro ⟨prior, present, key, held⟩
      let updated := if publication.inputs.contains prior.file.name && prior.removed.isNone then
        { prior with removed := some position } else prior
      have kept := closing_when_selected_keeps_past prior (publication.inputs.contains prior.file.name) cut position earlier
      exact ⟨updated, Or.inl ⟨prior, present, rfl⟩, kept.1.trans key, kept.2.mpr held⟩
  · exact Iff.rfl

theorem retirement_keeps_earlier_files (catalog : TableCat) (position cut : Pos)
    (earlier : cut < position) (file : File) :
    HasFileAt (retire catalog position) cut file ↔ HasFileAt catalog cut file := by
  unfold retire
  split
  · exact Iff.rfl
  · simp only [HasFileAt, List.mem_map]
    constructor
    · rintro ⟨entry, ⟨prior, present, rfl⟩, key, held⟩
      have kept := closing_when_selected_keeps_past prior true cut position earlier
      exact ⟨prior, present, kept.1.symm.trans key, kept.2.mp held⟩
    · rintro ⟨prior, present, key, held⟩
      let updated := if prior.removed.isNone then { prior with removed := some position } else prior
      have kept := closing_when_selected_keeps_past prior true cut position earlier
      exact ⟨updated, ⟨prior, present, rfl⟩, kept.1.trans key, kept.2.mpr held⟩

theorem suffix_keeps_earlier_files (catalog : TableCat) (history : List (Pos × Record))
    (cut : Pos) (later : ∀ entry ∈ history, cut < entry.1) (file : File) :
    HasFileAt (foldCatalog catalog history) cut file ↔ HasFileAt catalog cut file := by
  induction history generalizing catalog with
  | nil => exact Iff.rfl
  | cons entry rest ih =>
    have earlier := later entry (by simp)
    change HasFileAt (foldCatalog (step catalog entry.1 entry.2).1 rest) cut file ↔ _
    rw [ih _ (fun value present => later value (List.mem_cons_of_mem _ present))]
    cases entry with
    | mk position record =>
      cases record with
      | publication pub => exact publication_keeps_earlier_files catalog pub position cut earlier file
      | noteErase => exact Iff.rfl
      | noteFloor _ => exact Iff.rfl

theorem life_edges_exact (earlier later : List (Pos × Record)) (cut : Pos) (file : File)
    (beforeCut : ∀ entry ∈ earlier, entry.1 ≤ cut) (afterCut : ∀ entry ∈ later, cut < entry.1) :
    HasFileAt (foldCatalog {} (earlier ++ later)) cut file ↔ file ∈ (foldCatalog {} earlier).live := by
  rw [← catalog_fold_det {}, resumeCatalog, checkpoint_roundtrip, suffix_keeps_earlier_files _ _ cut afterCut file]
  exact (folded_catalog_matches_lifetimes earlier cut beforeCut file).symm

theorem held_catalog_file_stays_open {state : State} {id : RootId} {root : Root}
    (before : TableCat) (later : List (Pos × Record)) (cut : Pos) (file : File)
    (objects : Catalog.Name → RTDB.Reclaim.Name) (afterCut : ∀ entry ∈ later, cut < entry.1)
    (held : state.live id root) (includes : state.expand root.target (state.cutName cut))
    (safe : state.safe) (readable : HasFileAt before cut file)
    (projects : HasFileAt (foldCatalog before later) cut file →
      state.edges (state.cutName cut) (objects file.name)) :
    ¬ state.closed (objects file.name) := by
  have preserved := (suffix_keeps_earlier_files before later cut afterCut file).mpr readable
  apply safe (objects file.name)
  apply ReaderRetention.cut_uses_is_reached held includes
  exact .edge (.seed rfl) (projects preserved)

theorem removed_reach_eq (state : State) (removed : Names) (remaining : EdgeRel)
    (safe : state.safe) (granted : Subset removed state.granted)
    (onlyPrunes : ∀ parent, Subset (remaining parent) (state.edges parent))
    (keeps : ∀ parent name, ¬ removed name → state.edges parent name → remaining parent name)
    (name : RTDB.Reclaim.Name) :
    Reach remaining state.seeds name ↔ state.reach name := by
  constructor
  · exact closure_mono onlyPrunes (fun _ held => held) name
  · intro reached
    induction reached with
    | seed held => exact .seed held
    | edge predecessor edge ih =>
      apply Reach.edge ih
      apply keeps _ _ _ edge
      intro forgotten
      exact safe _ (.edge predecessor edge) (.inl (granted _ forgotten))

theorem no_granted_output {before after : TableCat} {publication : Publication} {position : Pos}
    (applied : publish before position publication = (after, .applied))
    (granted : Catalog.Name → Prop)
    (previouslyProtected : ∀ file ∈ before.live, ¬ granted file.name)
    (admitted : ∀ file ∈ publication.outputs, ¬ granted file.name) :
    ∀ file ∈ after.live, ¬ granted file.name := by
  intro file live
  rcases (applied_live_membership applied file).1 live with ⟨earlier, _⟩ | output
  · exact previouslyProtected file earlier
  · exact admitted file output

def WriterAdmits (state : State) (owner : Incarnation) (objects : Catalog.Name → RTDB.Reclaim.Name)
    (publication : Publication) : Prop :=
  state.ended (.session owner) = none ∧
    ∀ file ∈ publication.outputs,
      state.inflight (objects file.name) ∧ state.allocations (objects file.name) = some owner

theorem writer_admission_refuses_ended_producer (state : State) (owner : Incarnation)
    (objects : Catalog.Name → RTDB.Reclaim.Name) (publication : Publication) (why : Reason)
    (ended : state.ended (.session owner) = some why) : ¬ WriterAdmits state owner objects publication := by
  intro admitted
  have active := admitted.1
  rw [ended] at active
  cases active

theorem writer_admission_outputs_reachable {state : State} {owner : Incarnation}
    {objects : Catalog.Name → RTDB.Reclaim.Name} {publication : Publication}
    (admitted : WriterAdmits state owner objects publication) (file : File)
    (output : file ∈ publication.outputs) : state.reach (objects file.name) :=
  .seed (Or.inr (Or.inl (admitted.2 file output).1))

theorem publish_keeps_ledger_names_open {before after : TableCat} {publication : Publication}
    {position : Pos} {state : State} {owner : Incarnation} {objects : Catalog.Name → RTDB.Reclaim.Name}
    (applied : publish before position publication = (after, .applied))
    (safe : state.safe) (admitted : WriterAdmits state owner objects publication)
    (liveReachable : ∀ file ∈ before.live, state.reach (objects file.name)) :
    ∀ file ∈ after.live, ¬ state.closed (objects file.name) := by
  apply no_granted_output applied (fun name => state.closed (objects name))
  · exact fun file live => safe _ (liveReachable file live)
  · exact fun file output => safe _ (writer_admission_outputs_reachable admitted file output)

theorem orphans_unreachable (state : State) (producer : Incarnation) (reason : Reason)
    (orphan : Names) (ended : state.ended (.session producer) = some reason)
    (objects : ∀ name, orphan name → ∃ sequence, name = .obj ⟨producer, sequence⟩)
    (allocated : ∀ name, orphan name → state.allocations name = some producer)
    (noRoot : ∀ name, orphan name → ∀ id root, state.live id root → ¬ state.expand root.target name)
    (onlyOrphanParents : ∀ parent child, orphan child → state.edges parent child → orphan parent) :
    ∀ name, orphan name → ¬ state.reach name := by
  have seedsClear : Subset state.seeds (fun name => ¬ orphan name) := by
    intro name seed abandoned
    obtain ⟨sequence, rfl⟩ := objects name abandoned
    rcases seed with atHead | flying | ⟨id, root, live, expanded⟩
    · cases atHead
    · obtain ⟨_, _, owner, assigned, active⟩ := flying
      have sameOwner : owner = producer := Option.some.inj (assigned.symm.trans (allocated _ abandoned))
      subst owner
      rw [ended] at active
      cases active
    · exact noRoot _ abandoned id root live expanded
  intro name abandoned reachable
  exact closure_least seedsClear
    (fun parent child clear edge orphanChild => clear (onlyOrphanParents parent child orphanChild edge))
    name reachable abandoned

def availableJobs (catalog : TableCat) (plans : List Publication) : List Publication :=
  plans.filter fun job => job.inputs.all catalog.liveNames.contains

theorem job_enabled (catalog : TableCat) (plans : List Publication)
    (job : Publication) (enabled : job ∈ availableJobs catalog plans) :
    ∀ name ∈ job.inputs, name ∈ catalog.liveNames := by
  intro name input
  have admissible := (List.mem_filter.mp enabled).2
  exact List.contains_iff_mem.mp ((List.all_eq_true.mp admissible) name input)

theorem lock_free (applied : Pos → Prop) (witness : Nat → Pos)
    (appliedWitness : ∀ n, applied (witness n))
    (freshConflict : ∀ n, witness n < witness (n + 1)) :
    ∀ bound, ∃ position, bound < position ∧ applied position := by
  have lowerBound : ∀ n, n ≤ witness n := by
    intro n
    induction n with
    | zero => exact Nat.zero_le _
    | succ n ih => exact Nat.succ_le_of_lt (Nat.lt_of_le_of_lt ih (freshConflict n))
  intro bound
  exact ⟨witness (bound + 1), Nat.lt_of_succ_le (lowerBound _), appliedWitness _⟩

structure StaleAttempt where
  base : Pos
  checked : Pos
  planned : TableCat
  suffix : List (Pos × Record)
  input : Catalog.Name
  readInput : input ∈ planned.liveNames
  inputGone : input ∉ (foldCatalog planned suffix).liveNames
  withinAttempt : ∀ entry ∈ suffix, base < entry.1 ∧ entry.1 ≤ checked

def StaleAttempt.appliedAt (attempt : StaleAttempt) (position : Pos) : Prop :=
  ∃ prior publication later,
    attempt.suffix = prior ++ (position, .publication publication) :: later ∧
    decide (foldCatalog attempt.planned prior) position publication = .applied

theorem StaleAttempt.has_applied_witness (attempt : StaleAttempt) :
    ∃ position, attempt.base < position ∧ position ≤ attempt.checked ∧ attempt.appliedAt position := by
  obtain ⟨prior, position, record, later, split, _, publication, sameRecord, _, applied⟩ :=
    stale_has_witness attempt.planned attempt.suffix attempt.input attempt.readInput attempt.inputGone
  subst record
  have member : (position, .publication publication) ∈ attempt.suffix := by simp [split]
  have bounds := attempt.withinAttempt _ member
  exact ⟨position, bounds.1, bounds.2, prior, publication, later, split, applied⟩

theorem lock_free_from_fresh_refusals (attempt : Nat → StaleAttempt)
    (replanned : ∀ n, (attempt n).checked ≤ (attempt (n + 1)).base) :
    ∀ bound, ∃ position, bound < position ∧ ∃ n, (attempt n).appliedAt position := by
  let witness := fun n => Classical.choose (attempt n).has_applied_witness
  have witnessed (n : Nat) : (attempt n).base < witness n ∧ witness n ≤ (attempt n).checked ∧
      (attempt n).appliedAt (witness n) := Classical.choose_spec (attempt n).has_applied_witness
  apply lock_free _ witness
  · exact fun n => ⟨n, (witnessed n).2.2⟩
  · intro n
    exact Nat.lt_of_le_of_lt (Nat.le_trans (witnessed n).2.1 (replanned n)) (witnessed (n + 1)).1

#print axioms job_enabled
#print axioms lock_free
#print axioms StaleAttempt.has_applied_witness
#print axioms lock_free_from_fresh_refusals
#print axioms life_interval
#print axioms live_matches_lifetimes_at_head
#print axioms folded_catalog_matches_lifetimes
#print axioms root_intersects_life
#print axioms closing_keeps_earlier_roots
#print axioms closing_excludes_the_removal_cut
#print axioms publication_keeps_earlier_files
#print axioms retirement_keeps_earlier_files
#print axioms suffix_keeps_earlier_files
#print axioms life_edges_exact
#print axioms held_catalog_file_stays_open
#print axioms removed_reach_eq
#print axioms no_granted_output
#print axioms writer_admission_refuses_ended_producer
#print axioms writer_admission_outputs_reachable
#print axioms publish_keeps_ledger_names_open
#print axioms orphans_unreachable

/-- The final writer checks the singleton attachment on every emitted event. -/
def pureRows (unit : Nat) : List (List Nat) → Prop
  | [] => True
  | row :: rest => row = [unit] ∧ pureRows unit rest

theorem pureRows_exclusive {unit : Nat} {rows : List (List Nat)}
    (pure : pureRows unit rows) {row : List Nat} (present : row ∈ rows) :
    row = [unit] := by
  induction rows with
  | nil => simp at present
  | cons first rest ih =>
    rcases List.mem_cons.mp present with same | later
    · exact same.trans pure.1
    · exact ih pure.2 later

example : ¬ pureRows 1 [[1], [], [1]] := by simp [pureRows]

/-- The catalog, before any eligibility filter or quota. -/
def planningOrder {α : Type} (items : List α) (turn : Nat) : List α :=
  let start := turn % items.length
  items.drop start ++ items.take start

theorem eligible_gets_first_slot {α : Type} (before rest : List α) (target : α)
    (eligible : α → Bool) (ready : eligible target = true) (budget turn : Nat)
    (slot : turn % (before ++ target :: rest).length = before.length) :
    target ∈ (((planningOrder (before ++ target :: rest) turn).filter eligible).take (budget + 1)) := by
  have suffix : (before ++ target :: rest).drop before.length = target :: rest := by
    clear slot
    induction before with
    | nil => rfl
    | cons x xs ih => exact ih
  simp only [planningOrder, slot, suffix]
  simp [ready]

/-- Use the same wrapping u64 arithmetic as erase rotation, but on a seat's
    stage reservations. This needs the target at a stable raw position, not a
    fixed list of already selected jobs. -/
theorem slot_within_revolution {α : Type} (before rest : List α) (target : α)
    (eligible : α → Bool) (ready : eligible target = true) (budget start : Nat)
    (fits : (before ++ target :: rest).length ≤ 2^64) :
    ∃ offset < 2 * (before ++ target :: rest).length,
      target ∈ (((planningOrder (before ++ target :: rest) ((start + offset) % (2^64))).filter eligible).take (budget + 1)) := by
  have inside : before.length < (before ++ target :: rest).length := by simp
  obtain ⟨offset, bound, slot⟩ := RTDB.Erase.Live.Archive.rotation_reaches start _ _ fits inside
  exact ⟨offset, bound, eligible_gets_first_slot before rest target eligible ready budget _ slot⟩

end RTDB.Reclaim.Compaction
