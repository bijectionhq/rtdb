set_option autoImplicit false

/-!
# RTDB.System.RegionReturn

What comes back after the loss of a region. A pass makes one recovery point of a whole Cell: the cut of every database in its
census. The witness keeps the newest complete point. Control declares a loss, which names a point, and the fence then retires the
Cell for good. An import reads only the newest point, and only if the loss names that one.

`what_comes_back_is_the_newest_complete_point`: after the fence there is one point that comes back, it is complete, no point that
the witness ever took is newer, and each replacement holds its cut and names it.
`every_database_of_the_point_comes_back`: no database of that point is missing.

Two guards carry it, and without either a fenced Cell brings back nothing (`a_cut_taken_over_a_declared_loss_brings_back_nothing`,
`a_loss_that_names_an_older_point_brings_back_nothing`): a loss is admitted only over the newest point, and no point is taken
over an admitted loss.

Production correspondence, in `rust/crates/keys/src/family_head/recovery`:

* `published` and `declares`: `witness/record_step.rs`, in `RecoveryWitness::publish` and `admit_loss` (link area
  `witness_record`).
* `Pass.complete`: `CellBarrier::admits`, which takes one cut for each database of the census (by reading).
* `comesBack`: `verify_fenced_database_cut` and `WriterFence::verify` (by reading).
* `Birth`: `BirthBinding::check`, which compares the signed cut with the one of the point (by reading).

Premises: a point is known by the digest of its manifest, which no other point has. One Cell record holds the newest point and
the loss, and each change of it is one conditional write. The buckets of the point still live when its images are read. A
replacement holds what its image holds, which `RTDB.Recovery` and the tests of the import show.
-/

namespace RTDB.System.RegionReturn

/-- The version of one database, and its certificate. -/
structure Cut where
  version : Nat
  certificate : Nat
  deriving DecidableEq

/-- One pass: its barrier, and for each database of the census the cut that both regions hold, if there is one. -/
structure Pass where
  barrier : Nat
  answers : List (Nat × Option Cut)
  deriving DecidableEq

def Pass.complete (pass : Pass) : Bool :=
  pass.answers.all fun answer => answer.2.isSome

inductive Publication where
  | publish
  | stale
  | lost
  deriving DecidableEq

/-- What the witness does with a complete point of the barrier `next` over the newest one. -/
def published (lost : Bool) (latest : Option Nat) (next : Nat) : Publication :=
  if lost then .lost
  else match latest with
    | some latest => if latest < next then .publish else .stale
    | none => .publish

/-- Whether a loss is admitted: the record holds none, and it names the newest point. -/
def declares (unheld newest : Bool) : Bool :=
  unheld && newest

/-- The record of one Cell. -/
structure Record where
  latest : Option Pass := none
  /-- The point that the admitted loss names. -/
  loss : Option Pass := none
  fenced : Bool := false
  /-- Every point that the witness took. Only the proof reads it. -/
  taken : List Pass := []

inductive Event where
  | pass (pass : Pass)
  | declare (point : Pass)
  | fence

/-- Without `guarded` a loss may name any point, and only the fence stops the passes. -/
def step (guarded : Bool) (record : Record) : Event → Record
  | .pass pass =>
    if pass.complete = true ∧ published (if guarded then record.loss.isSome else record.fenced)
        (record.latest.map Pass.barrier) pass.barrier = .publish then
      { record with latest := some pass, taken := pass :: record.taken }
    else record
  | .declare point =>
    if declares record.loss.isNone (!guarded || decide (record.latest = some point)) = true then
      { record with loss := some point }
    else record
  | .fence => { record with fenced := record.loss.isSome }

def run (guarded : Bool) (events : List Event) : Record :=
  events.foldl (step guarded) {}

/-- The point that the imports read. -/
def comesBack (record : Record) : Option Pass :=
  if record.fenced = true ∧ record.loss = record.latest then record.loss else none

/-- What the signed birth of a replacement says. -/
structure Birth where
  source : Nat
  cut : Cut
  point : Pass

def born (record : Record) (database : Nat) : Option Birth :=
  (comesBack record).bind fun point =>
    (point.answers.lookup database).join.map fun cut => Birth.mk database cut point

structure Sound (record : Record) : Prop where
  newest : ∀ pass ∈ record.taken, pass.complete = true ∧ ∃ latest, record.latest = some latest ∧ pass.barrier ≤ latest.barrier
  real : ∀ latest, record.latest = some latest → latest ∈ record.taken
  named : ∀ point, record.loss = some point → record.latest = some point
  fenced : record.fenced = true → ∃ point, record.loss = some point

theorem step_sound {record : Record} (sound : Sound record) (event : Event) : Sound (step true record event) := by
  cases event with
  | pass pass =>
    simp only [step, ite_true]
    split
    · rename_i taken
      obtain ⟨complete, goes⟩ := taken
      have unlost : record.loss = none := by
        cases held : record.loss with
        | none => rfl
        | some point => simp [published, held] at goes
      have later : ∀ latest, record.latest = some latest → latest.barrier < pass.barrier := by
        intro latest is
        by_cases before : latest.barrier < pass.barrier
        · exact before
        · exact absurd goes (by simp [published, unlost, is, before])
      refine ⟨?_, ?_, ?_, sound.fenced⟩
      · intro other member
        rcases List.mem_cons.mp member with is | older
        · rw [is]
          exact ⟨complete, pass, rfl, Nat.le_refl _⟩
        · obtain ⟨whole, latest, is, below⟩ := sound.newest other older
          exact ⟨whole, pass, rfl, Nat.le_trans below (Nat.le_of_lt (later latest is))⟩
      · intro latest is
        have is : pass = latest := Option.some.inj is
        rw [← is]
        exact List.mem_cons.mpr (Or.inl rfl)
      · intro point is
        exact absurd (unlost.symm.trans is) (by simp)
    · exact sound
  | declare point =>
    simp only [step]
    split
    · rename_i admitted
      have newest : record.latest = some point := by
        simp only [declares, Bool.not_true, Bool.false_or, Bool.and_eq_true, decide_eq_true_eq] at admitted
        exact admitted.2
      exact ⟨sound.newest, sound.real, fun _ is => newest.trans is, fun _ => ⟨point, rfl⟩⟩
    · exact sound
  | fence =>
    simp only [step]
    exact ⟨sound.newest, sound.real, sound.named, fun fenced => Option.isSome_iff_exists.mp fenced⟩

theorem fold_sound (events : List Event) : ∀ {record : Record}, Sound record → Sound (events.foldl (step true) record) := by
  induction events with
  | nil => intro _ sound; exact sound
  | cons event rest again => intro _ sound; exact again (step_sound sound event)

theorem run_sound (events : List Event) : Sound (run true events) := by
  refine fold_sound events ⟨?_, ?_, ?_, ?_⟩
  · intro _ member; simp at member
  · intro _ is; simp at is
  · intro _ is; simp at is
  · intro is; simp at is

/-- The law of what comes back. -/
theorem what_comes_back_is_the_newest_complete_point (events : List Event) (fenced : (run true events).fenced = true) :
    ∃ point, comesBack (run true events) = some point ∧ point ∈ (run true events).taken ∧ point.complete = true ∧
      (∀ pass ∈ (run true events).taken, pass.barrier ≤ point.barrier) ∧
      ∀ database, born (run true events) database =
        (point.answers.lookup database).join.map fun cut => Birth.mk database cut point := by
  have sound := run_sound events
  obtain ⟨point, loss⟩ := sound.fenced fenced
  have latest := sound.named point loss
  have back : comesBack (run true events) = some point := by
    simp [comesBack, fenced, loss, latest]
  refine ⟨point, back, sound.real point latest, (sound.newest point (sound.real point latest)).1, ?_, ?_⟩
  · intro pass member
    obtain ⟨_, newest, is, below⟩ := sound.newest pass member
    have same : newest = point := Option.some.inj (is.symm.trans latest)
    rw [← same]
    exact below
  · intro database
    unfold born
    rw [back] <;> rfl

theorem a_complete_pass_answers {answers : List (Nat × Option Cut)} {database : Nat} {answer : Option Cut}
    (complete : answers.all (fun answer => answer.2.isSome) = true) (listed : answers.lookup database = some answer) :
    ∃ cut, answer = some cut := by
  induction answers with
  | nil => simp [List.lookup] at listed
  | cons first rest again =>
    obtain ⟨key, held⟩ := first
    simp only [List.all_cons, Bool.and_eq_true] at complete
    simp only [List.lookup] at listed
    split at listed
    · have is : held = answer := Option.some.inj listed
      rw [← is]
      exact Option.isSome_iff_exists.mp complete.1
    · exact again complete.2 listed

/-- No database of the point is missing. -/
theorem every_database_of_the_point_comes_back {events : List Event} {point : Pass} {database : Nat} {answer : Option Cut}
    (back : comesBack (run true events) = some point) (listed : point.answers.lookup database = some answer) :
    ∃ cut, answer = some cut ∧ born (run true events) database = some (Birth.mk database cut point) := by
  have latest : (run true events).latest = some point := by
    unfold comesBack at back
    split at back
    · rename_i holds
      exact holds.2.symm.trans back
    · cases back
  have sound := run_sound events
  obtain ⟨cut, is⟩ := a_complete_pass_answers (sound.newest point (sound.real point latest)).1 listed
  refine ⟨cut, is, ?_⟩
  unfold born
  rw [back]
  show (point.answers.lookup database).join.map _ = _
  rw [listed, is] <;> rfl

def first : Pass := ⟨1, [(7, some ⟨3, 30⟩)]⟩
def second : Pass := ⟨2, [(7, some ⟨5, 50⟩)]⟩

/-- The source still runs, and its next pass comes between the declared loss and the fence. -/
theorem a_cut_taken_over_a_declared_loss_brings_back_nothing :
    comesBack (run false [.pass first, .declare first, .pass second, .fence]) = none ∧
    comesBack (run true [.pass first, .declare first, .pass second, .fence]) = some first := by
  decide

/-- The operator read the point before the last pass. With the guard the loss is refused, and one that names the newest point is
admitted after it. -/
theorem a_loss_that_names_an_older_point_brings_back_nothing :
    comesBack (run false [.pass first, .pass second, .declare first, .fence]) = none ∧
    comesBack (run true [.pass first, .pass second, .declare first, .declare second, .fence]) = some second := by
  decide

/-- One database without an image keeps the whole Cell at the point before. -/
theorem a_pass_that_misses_one_database_moves_nothing :
    comesBack (run true [.pass first, .pass ⟨2, [(7, some ⟨5, 50⟩), (8, none)]⟩, .declare first, .fence]) = some first := by
  decide

end RTDB.System.RegionReturn
