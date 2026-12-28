set_option autoImplicit false

/-!
# RTDB.System.RegionReturn

What comes back after the loss of a region. A pass makes one recovery point of a Cell: a new cut of each database that it
certified, and the cut from before of each one that it missed. The witness keeps the newest point. Control declares a loss, which
names a point, and the fence then retires the Cell for good. An import reads only the newest point, and only if the loss names that
one.

`what_comes_back_is_the_newest_point`: after the fence there is one point that comes back, no point that the witness ever took is
newer, and each replacement holds its cut and names it.
`a_pass_takes_no_cut_away`: a database that had a cut has one in every later point whose census holds it, so one that a pass
missed neither loses its cut nor holds another database back.

Two guards carry it, and without either a fenced Cell brings back nothing (`a_cut_taken_over_a_declared_loss_brings_back_nothing`,
`a_loss_that_names_an_older_point_brings_back_nothing`): a loss is admitted only over the newest point, and no point is taken
over an admitted loss.

Production correspondence, in `rust/crates/dr-recovery/src/family_head/recovery`:

* `published` and `declares`: `witness/record_step.rs`, in `RecoveryWitness::publish` and `admit_loss` (link area
  `witness_record`).
* `certifiesCut` relates the inclusive last position of a `TenureStatement` to the exclusive end in `PoolTenures::tenure`.
  The source verifies the checkpoint it states the hold from, and the reader the pool signature, before `check_tenure`
  checks the requested cut.
* `Pass.over` and `Pass.moves`: `CellBarrier::point`, by which the coordinator makes the point and the witness checks it (by
  reading).
* `comesBack`: `verify_fenced_database_cut` and `WriterFence::verify` (by reading).
* `Birth`: `BirthBinding::check`, which compares the signed cut with the one of the point (by reading).

Premises: a point is known by the digest of its manifest, which no other point has. One Cell record holds the newest point and
the loss, and each change of it is one conditional write. The buckets of the point still live when its images are read. A
replacement holds what its image holds, which `RTDB.Recovery` and the tests of the import show.
-/

namespace RTDB.System.RegionReturn

/-- Even an empty set of open erases has an encoding of its own. -/
def completeBase (root erases : Nat) : Prop :=
  0 < root ∧ 0 < erases

theorem a_missing_root_or_erase_record_refuses_the_base {root erases : Nat}
    (missing : root = 0 ∨ erases = 0) : ¬ completeBase root erases := by
  unfold completeBase
  omega

#print axioms a_missing_root_or_erase_record_refuses_the_base

def manifestSlot : Except Nat Nat → Option Nat
  | .ok index => some index
  | .error _ => none

theorem a_manifest_slot_requires_an_exact_match (search : Except Nat Nat) (index : Nat) :
    manifestSlot search = some index ↔ search = .ok index := by
  cases search <;> simp [manifestSlot]

def suffixGap (before position : Nat) : Prop := position ≠ before + 1

theorem two_contiguous_links_advance_exactly_twice {first middle last : Nat}
    (left : ¬ suffixGap first middle) (right : ¬ suffixGap middle last) : last = first + 2 := by
  simp [suffixGap] at left right
  omega

#print axioms a_manifest_slot_requires_an_exact_match
#print axioms two_contiguous_links_advance_exactly_twice

/-- The inclusive end of the next extent in a database certificate. -/
def extentEnd (before first last : Nat) : Option Nat :=
  if first = before + 1 ∧ first ≤ last then some last else none

def suffixReachesCut (through certified : Nat) : Prop :=
  through = certified

theorem a_completed_extent_covers_the_next_position {before first last through certified : Nat}
    (advance : extentEnd before first last = some through)
    (finish : suffixReachesCut through certified) :
    first = before + 1 ∧ before < certified ∧ last = certified := by
  unfold suffixReachesCut at finish
  unfold extentEnd at advance
  split at advance
  · simp only [Option.some.injEq] at advance
    omega
  · contradiction

#print axioms a_completed_extent_covers_the_next_position

/-- The matching live records of a certified bucket must form a singleton. -/
def uniqueOpening {α : Type} (matchesForBucket : List α) : Prop :=
  matchesForBucket.length = 1

def settledAt (covered bucket now : Int) : Prop :=
  covered ≤ bucket ∧ bucket ≤ now

theorem a_repeated_opening_is_never_unique {α : Type} (first second : α) (rest : List α) :
    ¬ uniqueOpening (first :: second :: rest) := by
  simp [uniqueOpening]

theorem settled_cuts_never_come_from_the_future {covered bucket now : Int}
    (settled : settledAt covered bucket now) : covered ≤ now :=
  Int.le_trans settled.1 settled.2

/-- A missed database still occupies its name, including when it holds no earlier cut. -/
def censusMember (behind hasCut : Bool) : Prop :=
  behind = true ∨ hasCut = true

theorem a_free_replacement_name_is_absent_from_both_lists (behind hasCut : Bool) :
    ¬ censusMember behind hasCut ↔ behind = false ∧ hasCut = false := by
  cases behind <;> cases hasCut <;> simp [censusMember]

/-- A missed database has a census time exactly when it retained a cut. -/
def retentionMatches (kept : Option Int) (held : Bool) : Prop :=
  kept.isSome = held

/-- Only a cut certified by this pass takes the current census time. -/
def censusTime (behind : Option (Option Int)) (held : Bool) (census : Int) : Option Int :=
  behind.getD (if held then some census else none)

theorem a_valid_manifest_dates_exactly_its_cuts (behind : Option (Option Int)) (held : Bool) (census : Int)
    (valid : ∀ kept, behind = some kept → retentionMatches kept held) :
    (censusTime behind held census).isSome = held := by
  cases behind with
  | none => cases held <;> rfl
  | some kept => exact valid kept rfl

theorem a_missed_database_keeps_its_original_time (kept : Option Int) (held : Bool) (census : Int) :
    censusTime (some kept) held census = kept := rfl

#print axioms a_valid_manifest_dates_exactly_its_cuts
#print axioms a_missed_database_keeps_its_original_time

/-- A vacant slot can be filled only by a database the barrier requested and certified. -/
def shipmentSlot {S : Type} (admitted : Option Bool) (vacant : Option S) : Option S :=
  if admitted = some true then vacant else none

theorem a_shipment_requires_both_certification_and_vacancy {S : Type}
    (admitted : Option Bool) (vacant : Option S) (slot : S) :
    shipmentSlot admitted vacant = some slot ↔ admitted = some true ∧ vacant = some slot := by
  by_cases h : admitted = some true <;> simp [shipmentSlot, h]

/-- A missed database inherits the cut and its original census time together. -/
def retainedCut {C : Type} (missed : Option (Option Int)) (census : Int) (cut : Option C) : Option (Int × C) :=
  cut.bind fun row => (censusTime missed true census).map fun time => (time, row)

theorem a_second_miss_preserves_the_original_cut_and_time {C : Type}
    (original previous : Int) (cut : Option C) :
    retainedCut (some (some original)) previous cut = retainedCut none original cut := by
  cases cut <;> rfl

#print axioms a_shipment_requires_both_certification_and_vacancy
#print axioms a_second_miss_preserves_the_original_cut_and_time

/-- The source and its settled fence bind the grant independently of its expiry. -/
def settledGrant (source sameFence successor : Bool) : Prop :=
  source = true ∧ sameFence = true ∧ successor = true

theorem grants_for_one_lost_generation_agree {expected first second : Nat}
    {source₁ fence₁ source₂ fence₂ : Bool}
    (a : settledGrant source₁ fence₁ (decide (first = expected + 1)))
    (b : settledGrant source₂ fence₂ (decide (second = expected + 1))) :
    first = second := by
  exact (of_decide_eq_true a.2.2).trans (of_decide_eq_true b.2.2).symm

#print axioms a_free_replacement_name_is_absent_from_both_lists
#print axioms grants_for_one_lost_generation_agree

/-- The point Control signs for one live image in manifest order. -/
def observedPoint {D : Type} (database : D) (version : Nat) (openErase : Option Nat) : Option (D × Nat) :=
  if openErase.isSome then none else some (database, version)

theorem an_observation_names_exactly_the_restorable_point {D : Type} (database : D) (version : Nat)
    (openErase : Option Nat) (point : D × Nat) :
    observedPoint database version openErase = some point ↔
      openErase = none ∧ (database, version) = point := by
  cases openErase <;> simp [observedPoint]

#print axioms an_observation_names_exactly_the_restorable_point

/-- The basis compares the database and logical version, independently of the log position. -/
def imageMatchesCut (sameBasis : Bool) (position through : Nat) (time certifiedTime : Int) : Prop :=
  sameBasis = true ∧ position = through ∧ time = certifiedTime

theorem images_of_one_certified_cut_agree {leftBasis rightBasis : Bool} {left right through : Nat}
    {first second certifiedTime : Int}
    (a : imageMatchesCut leftBasis left through first certifiedTime)
    (b : imageMatchesCut rightBasis right through second certifiedTime) :
    leftBasis = true ∧ rightBasis = true ∧ left = right ∧ first = second :=
  ⟨a.1, b.1, a.2.1.trans b.2.1.symm, a.2.2.trans b.2.2.symm⟩

#print axioms images_of_one_certified_cut_agree

/-- The segment named by authenticated keeper evidence, with both endpoints included. -/
structure KeeperTenure where
  database : Nat
  base : Nat
  through : Nat

/-- Recovery represents the tenure by the half-open interval from its base to its successor end. -/
def certifiesCut (sameDomain : Bool) (tenure : KeeperTenure) (requested cut : Nat) : Prop :=
  sameDomain = true ∧ tenure.database = requested ∧ tenure.base ≤ cut ∧ cut < tenure.through + 1

theorem a_tenure_cannot_certify_two_databases {sameDomain : Bool} {tenure : KeeperTenure}
    {first second cut other : Nat}
    (left : certifiesCut sameDomain tenure first cut)
    (right : certifiesCut sameDomain tenure second other) :
    first = second :=
  left.2.1.symm.trans right.2.1

/-- The version of one database, and its certificate. -/
structure Cut where
  version : Nat
  certificate : Nat
  deriving DecidableEq

/-- One pass: its barrier, and for each database of the census the cut that both regions hold, if there is one. A point has the
same form. -/
structure Pass where
  barrier : Nat
  answers : List (Nat × Option Cut)
  deriving DecidableEq

/-- Whether the pass certified any database. -/
def Pass.moves (pass : Pass) : Bool :=
  pass.answers.any fun answer => answer.2.isSome

/-- The point of a pass over the newest one: a database that the pass missed keeps the cut it had there. -/
def Pass.over (pass : Pass) (previous : Option Pass) : Pass :=
  { pass with answers := pass.answers.map fun answer =>
      (answer.1, answer.2.or (previous.bind fun point => (point.answers.lookup answer.1).join)) }

/-- A manifest can open only its own reserved barrier.
The digest check precedes both barrier lookup and replay. -/
def checkedBarrier {B : Type} (same : Bool) (barrier : B) : Option B :=
  if same then some barrier else none

/-- Only the newest publication of the exact digest can return its original predecessor. -/
def replayMark {M : Type} : Option (Bool × M) → Option M
  | some (true, before) => some before
  | _ => none

theorem replay_returns_the_original_predecessor {M : Type} (previous : Option (Bool × M)) (before : M) :
    replayMark previous = some before ↔ previous = some (true, before) := by
  rcases previous with _ | ⟨(_ | _), mark⟩ <;> simp [replayMark]

inductive Publication where
  | publish
  | stale
  | lost
  deriving DecidableEq

/-- What the witness does with a point of the barrier `next` over the newest one. -/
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
    if pass.moves = true ∧ published (if guarded then record.loss.isSome else record.fenced)
        (record.latest.map Pass.barrier) pass.barrier = .publish then
      { record with latest := some (pass.over record.latest), taken := pass.over record.latest :: record.taken }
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
  newest : ∀ pass ∈ record.taken, ∃ latest, record.latest = some latest ∧ pass.barrier ≤ latest.barrier
  real : ∀ latest, record.latest = some latest → latest ∈ record.taken
  named : ∀ point, record.loss = some point → record.latest = some point
  fenced : record.fenced = true → ∃ point, record.loss = some point

theorem step_sound {record : Record} (sound : Sound record) (event : Event) : Sound (step true record event) := by
  cases event with
  | pass pass =>
    simp only [step, ite_true]
    split
    · rename_i taken
      obtain ⟨_, goes⟩ := taken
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
          exact ⟨pass.over record.latest, rfl, Nat.le_refl _⟩
        · obtain ⟨latest, is, below⟩ := sound.newest other older
          exact ⟨pass.over record.latest, rfl, Nat.le_trans below (Nat.le_of_lt (later latest is))⟩
      · intro latest is
        have is : pass.over record.latest = latest := Option.some.inj is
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
theorem what_comes_back_is_the_newest_point (events : List Event) (fenced : (run true events).fenced = true) :
    ∃ point, comesBack (run true events) = some point ∧ point ∈ (run true events).taken ∧
      (∀ pass ∈ (run true events).taken, pass.barrier ≤ point.barrier) ∧
      ∀ database, born (run true events) database =
        (point.answers.lookup database).join.map fun cut => Birth.mk database cut point := by
  have sound := run_sound events
  obtain ⟨point, loss⟩ := sound.fenced fenced
  have latest := sound.named point loss
  have back : comesBack (run true events) = some point := by
    simp [comesBack, fenced, loss, latest]
  refine ⟨point, back, sound.real point latest, ?_, ?_⟩
  · intro pass member
    obtain ⟨newest, is, below⟩ := sound.newest pass member
    have same : newest = point := Option.some.inj (is.symm.trans latest)
    rw [← same]
    exact below
  · intro database
    unfold born
    rw [back] <;> rfl

theorem lookup_over {answers : List (Nat × Option Cut)} {kept : Nat → Option Cut} {database : Nat} {answer : Option Cut}
    (listed : answers.lookup database = some answer) :
    (answers.map fun answer => (answer.1, answer.2.or (kept answer.1))).lookup database =
      some (answer.or (kept database)) := by
  induction answers with
  | nil => simp [List.lookup] at listed
  | cons first rest again =>
    obtain ⟨key, held⟩ := first
    simp only [List.lookup] at listed
    simp only [List.map_cons, List.lookup]
    cases same : database == key with
    | true =>
      rw [same] at listed
      have is : held = answer := Option.some.inj listed
      have key_is : database = key := eq_of_beq same
      rw [is, key_is] <;> rfl
    | false =>
      rw [same] at listed
      exact again listed

/-- A database of the census keeps the cut it had, or gets a new one. -/
theorem a_pass_takes_no_cut_away {pass point : Pass} {database : Nat} {cut : Cut} {answer : Option Cut}
    (had : point.answers.lookup database = some (some cut)) (listed : pass.answers.lookup database = some answer) :
    ∃ kept, (pass.over (some point)).answers.lookup database = some (some kept) := by
  have found := lookup_over (kept := fun database => (point.answers.lookup database).join) listed
  cases answer with
  | some new => exact ⟨new, found⟩
  | none =>
    have kept : (none : Option Cut).or (point.answers.lookup database).join = some cut := by
      rw [had] <;> rfl
    exact ⟨cut, found.trans (congrArg some kept)⟩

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

def both : Pass := ⟨1, [(7, some ⟨3, 30⟩), (8, some ⟨4, 40⟩)]⟩
def missed : Pass := ⟨2, [(7, some ⟨5, 50⟩), (8, none)]⟩

/-- One database without an image comes back at the cut it had, and the other one at its new cut. A pass that certified nothing
moves nothing. -/
theorem a_pass_that_misses_one_database_holds_no_other_back :
    comesBack (run true [.pass both, .pass missed, .declare (missed.over both), .fence]) =
      some ⟨2, [(7, some ⟨5, 50⟩), (8, some ⟨4, 40⟩)]⟩ ∧
    comesBack (run true [.pass both, .pass ⟨2, [(7, none), (8, none)]⟩, .declare both, .fence]) = some both := by
  decide

end RTDB.System.RegionReturn
