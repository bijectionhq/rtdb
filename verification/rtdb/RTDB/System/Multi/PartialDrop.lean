import RTDB.System.Multi.RetirementA

set_option autoImplicit false

/-!
See spec/reclamation.allium and dev/architecture/writer.md, "Where a removal can stop".

A pass that drops covered segments is a sequence of destroyed keys, and it can stop after any of them. For each segment,
oldest first, the keys of its records go oldest first (`puncture_segment_records`), and then the segment's own key
(`send_segment_drop`). `RetirementA.dropTail` says which segments the pass reports as dropped. It treats a segment as one
step, so it says nothing about a pass that stopped inside one.

`sweep` is the whole sequence, and a pass that stopped is a prefix of it. An unknown answer leaves one of two prefixes: the
key went, or it did not. A key that is gone in one region and not yet in the other can fail a read, so it counts as gone.
Every law holds for each prefix and so for all of these.

`Run` is the log between passes. The end of the newest root rises, segments are sealed, and passes start and stop, each with
a limit that the newest root covers. A pass repeats the steps of the pass before it, and a key that is gone stays gone.

* `above_the_root_every_position_reads`: every position above the newest root's end is readable in each state between.
* `the_log_begins_under_the_root`: so the readable end of the log begins at or below the position after that root.
* `a_recovery_from_the_root_finds_all`: a recovery from that root starts there and reads every position that it needs.
* `an_older_root_can_be_stranded`: only the newest root has this property. A drop that stopped partway can leave a gap above
  an older root, at the end of a segment or inside one.

What the code has to supply: the limit of a pass is covered by a root that is registered and whose object opens
(`RegisteredDrop.Trim`), no two segments share an identity, and the positions of the sealed segments and the active one have
no gap. The steps of a segment whose keepers store nothing leave out its records. That is fewer keys, so the laws hold.
-/

namespace RTDB.System.Multi.PartialDrop

open RetirementA (TailSegment StepDisposition dropTail)

/-- One key that a pass destroys. -/
inductive Act where
  | record (position : Nat)
  | key (segment : Nat)
  deriving DecidableEq

/-- The keys of a segment's records, oldest first. -/
def records (segment : TailSegment) : List Act :=
  (List.range' segment.base (segment.«end» + 1 - segment.base)).map Act.record

/-- Everything that a pass up to `limit` destroys, in order. -/
def sweep (limit : Nat) : List TailSegment → List Act
  | [] => []
  | segment :: rest =>
    if segment.«end» ≤ limit then records segment ++ Act.key segment.id :: sweep limit rest else []

/-- A step of a pass belongs to a segment that ends at or below the limit. -/
theorem swept_is_covered {limit : Nat} {tail : List TailSegment} {act : Act} (swept : act ∈ sweep limit tail) :
    ∃ segment, segment ∈ tail ∧ segment.«end» ≤ limit ∧
      ((∃ position, act = Act.record position ∧ position ≤ segment.«end») ∨ act = Act.key segment.id) := by
  induction tail with
  | nil =>
    rw [sweep] at swept
    cases swept
  | cons segment rest further =>
    rw [sweep] at swept
    by_cases fits : segment.«end» ≤ limit
    · rw [ite_eq_left fits] at swept
      rcases List.mem_append.mp swept with inRecords | after
      · unfold records at inRecords
        obtain ⟨position, there, same⟩ := List.mem_map.mp inRecords
        rw [List.mem_range'_1] at there
        exact ⟨segment, by simp, fits, .inl ⟨position, same.symm, by omega⟩⟩
      · rcases List.mem_cons.mp after with same | later
        · exact ⟨segment, by simp, fits, .inr same⟩
        · obtain ⟨other, there, covered⟩ := further later
          exact ⟨other, List.mem_cons_of_mem _ there, covered⟩
    · rw [ite_eq_right fits] at swept
      cases swept

/-- The sealed segments so far, the end of the newest root, and the keys that are gone. -/
inductive Run : List TailSegment → Nat → List Act → Prop where
  | start : Run [] 0 []
  | sealed {tail : List TailSegment} {root : Nat} {gone : List Act} (segment : TailSegment) :
      Run tail root gone → Run (tail ++ [segment]) root gone
  | root {tail : List TailSegment} {root newer : Nat} {gone : List Act} :
      root ≤ newer → Run tail root gone → Run tail newer gone
  /-- A pass up to a covered limit that stopped after `steps` keys. -/
  | pass {tail : List TailSegment} {root : Nat} {gone : List Act} (limit steps : Nat) :
      limit ≤ root → Run tail root gone → Run tail root (gone ++ (sweep limit tail).take steps)

/-- Whatever is gone belongs to a sealed segment that the newest root covers. -/
theorem gone_is_covered {tail : List TailSegment} {root : Nat} {gone : List Act} (run : Run tail root gone) :
    ∀ act, act ∈ gone → ∃ segment, segment ∈ tail ∧ segment.«end» ≤ root ∧
      ((∃ position, act = Act.record position ∧ position ≤ segment.«end») ∨ act = Act.key segment.id) := by
  induction run with
  | start =>
    intro act there
    cases there
  | sealed added _ before =>
    intro act there
    obtain ⟨segment, held, covered⟩ := before act there
    exact ⟨segment, List.mem_append_left _ held, covered⟩
  | root newer _ before =>
    intro act there
    obtain ⟨segment, held, covered, what⟩ := before act there
    exact ⟨segment, held, Nat.le_trans covered newer, what⟩
  | pass limit steps covers _ before =>
    intro act there
    rcases List.mem_append.mp there with earlier | now
    · exact before act earlier
    · obtain ⟨segment, held, covered, what⟩ := swept_is_covered (List.mem_of_mem_take now)
      exact ⟨segment, held, Nat.le_trans covered covers, what⟩

/-- A position opens with the key of its record and the key of its segment. -/
def Readable (log : List TailSegment) (gone : List Act) (position : Nat) : Prop :=
  ∃ segment, segment ∈ log ∧ segment.base ≤ position ∧ position ≤ segment.«end» ∧
    Act.record position ∉ gone ∧ Act.key segment.id ∉ gone

/-- The log as it was written: the sealed segments and the active one hold every position from `first`. -/
structure Whole (tail : List TailSegment) (active : TailSegment) (first : Nat) : Prop where
  one : ∀ a, a ∈ tail ++ [active] → ∀ b, b ∈ tail ++ [active] → a.id = b.id → a = b
  covers : ∀ position, first ≤ position → position ≤ active.«end» →
    ∃ segment, segment ∈ tail ++ [active] ∧ segment.base ≤ position ∧ position ≤ segment.«end»

/-- Wherever the passes stopped, every position above the newest root's end is readable. -/
theorem above_the_root_every_position_reads {tail : List TailSegment} {active : TailSegment} {first root : Nat}
    {gone : List Act} (whole : Whole tail active first) (run : Run tail root gone) {position : Nat}
    (above : root < position) (written : first ≤ position) (held : position ≤ active.«end») :
    Readable (tail ++ [active]) gone position := by
  obtain ⟨segment, there, low, high⟩ := whole.covers position written held
  refine ⟨segment, there, low, high, fun destroyed => ?_, fun destroyed => ?_⟩
  · obtain ⟨other, _, covered, what⟩ := gone_is_covered run _ destroyed
    rcases what with ⟨at_, same, under⟩ | same
    · injection same with same
      omega
    · cases same
  · obtain ⟨other, sealed, covered, what⟩ := gone_is_covered run _ destroyed
    rcases what with ⟨at_, same, _⟩ | same
    · cases same
    · injection same with same
      have equal : segment = other := whole.one segment there other (List.mem_append_left _ sealed) same
      rw [equal] at high
      omega

/-- `floor` is where the readable end of the log begins: the position below it does not open, or nothing lies below it. -/
def Begins (log : List TailSegment) (gone : List Act) (first floor : Nat) : Prop :=
  floor = first ∨ first < floor ∧ ¬ Readable log gone (floor - 1)

/-- The log begins at or below the position after the newest root. -/
theorem the_log_begins_under_the_root {tail : List TailSegment} {active : TailSegment} {first root floor : Nat}
    {gone : List Act} (whole : Whole tail active first) (run : Run tail root gone)
    (begins : Begins (tail ++ [active]) gone first floor) (under : first ≤ root + 1)
    (inside : floor ≤ active.«end» + 1) : floor ≤ root + 1 := by
  rcases begins with same | ⟨later, unread⟩
  · omega
  · by_cases low : floor ≤ root + 1
    · exact low
    · exact (unread (above_the_root_every_position_reads whole run (by omega) (by omega) (by omega))).elim

/-- The optional comparison against an older root starts no later than the served end. -/
def comparisonStart (floor through : Nat) : Nat := min floor through

def comparisonFailure {E : Type} (collected : Bool) (failure : E) : Except E Unit :=
  match collected with
  | true => .ok ()
  | false => .error failure

theorem earlier_comparison_cannot_advance {early late : Nat} (floor : Nat) (ordered : early ≤ late) :
    comparisonStart (comparisonStart floor late) early = comparisonStart floor early := by
  simp only [comparisonStart, Nat.min_def] <;> grind

theorem only_a_collected_root_excuses_comparison {E : Type} (collected : Bool) (failure : E) :
    (comparisonFailure collected failure = .ok () ↔ collected = true) ∧
    (collected = false → comparisonFailure collected failure = .error failure) := by
  cases collected <;> simp [comparisonFailure]

/-- `checkpoint::first_replayed`: where a recovery over an image through `image` starts in a log that begins at `floor`.
`checked` says that the records under the image can be checked from the root at their predecessor. -/
def firstReplayed (floor image : Nat) (checked : Bool) : Option Nat :=
  if image + 1 < floor then none else if checked = true then some floor else some (image + 1)

/-- A recovery from the newest root always starts, at or below the position after that root, and reads every record from
there. -/
theorem a_recovery_from_the_root_finds_all {tail : List TailSegment} {active : TailSegment} {first root floor : Nat}
    {gone : List Act} (whole : Whole tail active first) (run : Run tail root gone)
    (begins : Begins (tail ++ [active]) gone first floor)
    (reads : ∀ position, floor ≤ position → position ≤ active.«end» → Readable (tail ++ [active]) gone position)
    (under : first ≤ root + 1) (inside : floor ≤ active.«end» + 1) (checked : Bool) :
    ∃ start, firstReplayed floor root checked = some start ∧ start ≤ root + 1 ∧
      ∀ position, start ≤ position → position ≤ active.«end» → Readable (tail ++ [active]) gone position := by
  have low := the_log_begins_under_the_root whole run begins under inside
  have reached : ¬ root + 1 < floor := by omega
  cases checked with
  | true =>
    refine ⟨floor, ?_, low, reads⟩
    rw [firstReplayed, ite_eq_right reached, ite_eq_left rfl]
  | false =>
    refine ⟨root + 1, ?_, Nat.le_refl _, fun position from_ to => reads position (by omega) to⟩
    rw [firstReplayed, ite_eq_right reached, ite_eq_right Bool.false_ne_true]

/-- A segment that the pass reports as dropped has lost its key. The converse fails: a segment can have lost its key under
an unknown answer, which is reported as `pending`. -/
theorem reported_is_swept {covered through segment : Nat} {attempt : TailSegment → StepDisposition} {tail : List TailSegment}
    (reported : segment ∈ dropTail covered through attempt tail) :
    Act.key segment ∈ sweep (min covered through) tail := by
  induction tail with
  | nil =>
    rw [dropTail] at reported
    cases reported
  | cons oldest rest further =>
    rw [dropTail] at reported
    by_cases fits : oldest.«end» ≤ min covered through
    · rw [ite_eq_left fits] at reported
      rw [sweep, ite_eq_left fits]
      cases answer : attempt oldest with
      | dropped =>
        simp only [answer] at reported
        rcases List.mem_cons.mp reported with same | later
        · rw [same]
          exact List.mem_append_right _ (by simp)
        · exact List.mem_append_right _ (List.mem_cons_of_mem _ (further later))
      | stillNeeded =>
        simp only [answer] at reported
        cases reported
      | pending =>
        simp only [answer] at reported
        cases reported
    · rw [ite_eq_right fits] at reported
      cases reported

/-- **Control.** Two sealed segments, 1 to 3 and 4 to 6, under a newest root that ends at 6. The pass stops after the first
record of the second segment. The log begins at 5, inside that segment. A recovery from the newest root starts at 7. One
from the older root, which ends at 3 where the first segment ended, would miss record 4, and it is refused. -/
theorem an_older_root_can_be_stranded :
    let gone := (sweep 6 [⟨1, 1, 3⟩, ⟨2, 4, 6⟩]).take 5
    gone = [.record 1, .record 2, .record 3, .key 1, .record 4] ∧
      firstReplayed 5 6 false = some 7 ∧ firstReplayed 5 3 false = none ∧ firstReplayed 5 3 true = none := by
  decide

/-- **Control.** The second segment loses its key and the answer is unknown. The pass reports only the first one, so the
listed log begins at 4, and the readable one begins at 7. -/
theorem an_unknown_answer_reports_less_than_went :
    dropTail 6 6 (fun segment => if segment.id = 1 then .dropped else .pending) [⟨1, 1, 3⟩, ⟨2, 4, 6⟩] = [1] ∧
      Act.key 2 ∈ (sweep 6 [⟨1, 1, 3⟩, ⟨2, 4, 6⟩]).take 8 := by
  decide

end RTDB.System.Multi.PartialDrop
