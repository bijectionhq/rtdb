import Std

/-!
# A fork born while an erase is purged

An erase pass reads its scope, then walks the roots each member retains and patches what they reach. A fork can be born
at any time. `Collector::close_scope` reads the scope again after the walk, and settles only where every database that
joined it was born on a root the pass proved.

`every_fork_is_walked_or_born_clean` splits every fork on that second read. One recorded by then was in the scope the
pass walked. One recorded later starts from a root its parent still held, so either the walk saw that root and patched
it, or the root was published after the walk by a writer under the mark. No deadline or duration enters.

`one_scope_read_misses_a_fork` is the history without the second read.

`Walk.later` holds of a root only if no owed root lies at or below it that the walk did not know. The caller asks that first
(`joins::tells_later`, `RTDB.Erase.PendingRoot.a_published_root_is_clean`). It is a premise about each later writer. A pass
that wrote and did not pass its audit can break it, so a walk counts only under each such pass that it came after
(`EraseEvidence::to_answer`, Verus `erase_audits`, `RTDB.Erase.FailedAudit.a_counting_walk_holds`).

A family can fork without pause, so the pass does not wait for a scope that holds still. `starts_clean_is_sound` proves
that a join `joins::starts_clean` accepts holds nothing the erase covers, and `late_fork_starts_clean` that it accepts
every fork recorded after its parent's walk. `repeats_need_a_deeper_fork` bounds the passes that end on a join they
cannot accept: each further one needs a chain of forks one longer.
-/

namespace RTDB.Erase.ForkScope

def Masked (cut : Option Nat) (position : Nat) : Prop :=
  ∃ through, cut = some through ∧ position ≤ through

def Settled (owed : Nat) : Prop := owed = 0

def Reopen (pos opened : Nat) (same readable : Bool) : Prop :=
  readable = true ∧ (pos ≠ opened ∨ same = false)

def debt {T R E : Type} (position : Nat) (root : T) :
    Except E (Option R) → Except E (Option (Nat × T))
  | .error reason => .error reason
  | .ok none => .ok (some (position, root))
  | .ok (some _) => .ok none

/-- Every unmasked root skipped by a successful archive review has a published receipt.
A missing register has the same obligation as a missing receipt. -/
theorem omission_requires_a_mask_or_receipt {T R E : Type}
    (cut : Option Nat) (position : Nat) (root : T) (reading : Except E (Option R)) :
    (Masked cut position ∨ debt position root reading = .ok none) ↔
      (∃ through, cut = some through ∧ position ≤ through) ∨
      (∃ receipt, reading = .ok (some receipt)) := by
  cases reading with
  | error => simp [Masked, debt]
  | ok record => cases record <;> simp [Masked, debt]

theorem debt_preserves_the_root {T R E : Type} {position selected : Nat} {root named : T}
    {reading : Except E (Option R)} (record : debt position root reading = .ok (some (selected, named))) :
    reading = .ok none ∧ selected = position ∧ named = root := by
  cases reading with
  | error => simp [debt] at record
  | ok found =>
    cases found with
    | some => simp [debt] at record
    | none =>
      simp [debt] at record
      exact ⟨rfl, record.1.symm, record.2.symm⟩

/-- A settled, readable sibling at the opened position still needs its own image read. -/
theorem a_digest_change_requires_opening {Digest : Type} {actual opened : Digest}
    (pos : Nat) {owed : Nat} {readable same : Bool} (settled : Settled owed)
    (listed : owed = 0 → readable = true) (identity : same = true ↔ actual = opened)
    (other : actual ≠ opened) : Reopen pos pos same readable := by
  have different : same ≠ true := fun h => other (identity.mp h)
  exact ⟨listed settled, .inr (by simpa using different)⟩

#print axioms omission_requires_a_mask_or_receipt
#print axioms debt_preserves_the_root
#print axioms a_digest_change_requires_opening

/-- A fork: its database, its parent, the parent's root it starts from, and when permanent custody recorded it. -/
structure Birth where
  child : Nat
  parent : Nat
  root : Nat
  born : Nat

/-- The parent keeps a root from its publication until it releases it, so one held at a birth was held at every
earlier time since its publication. -/
def Continuous (retained : Nat → Nat → List Nat) (published : Nat → Nat) : Prop :=
  ∀ db root t u, root ∈ retained db t → published root ≤ u → u ≤ t → root ∈ retained db u

/-- **A fork recorded after the second scope read starts from a clean root.** `masked` is the flush rule: a root
published after the walk was written with the erase resolved, over files an earlier root held. -/
theorem late_birth_is_patched {retained : Nat → Nat → List Nat} {published : Nat → Nat} {clean : Nat → Prop}
    {walked closed : Nat} {b : Birth}
    (continuous : Continuous retained published)
    (walk : ∀ root ∈ retained b.parent walked, clean root)
    (masked : ∀ root, root ∈ retained b.parent b.born → walked < published root → clean root)
    (ordered : walked ≤ closed) (late : closed < b.born) (source : b.root ∈ retained b.parent b.born) :
    clean b.root := by
  by_cases before : published b.root ≤ walked
  · exact walk b.root (continuous b.parent b.root b.born walked source before
      (Nat.le_trans ordered (Nat.le_of_lt late)))
  · exact masked b.root source (Nat.lt_of_not_le before)

/-- **Every fork is walked or born clean**, for a fork of a database the pass walked. The scope is read exactly, so a fork
recorded by the second read is in it, and the second read equals the first. -/
theorem every_fork_is_walked_or_born_clean {retained : Nat → Nat → List Nat} {published : Nat → Nat} {clean : Nat → Prop}
    {walked closed : Nat} {first second : List Nat} {b : Birth}
    (continuous : Continuous retained published)
    (listing : b.born ≤ closed → b.child ∈ second) (unchanged : second = first)
    (walk : ∀ db ∈ first, ∀ root ∈ retained db walked, clean root)
    (masked : ∀ root, root ∈ retained b.parent b.born → walked < published root → clean root)
    (ordered : walked ≤ closed) (parent : b.parent ∈ first) (source : b.root ∈ retained b.parent b.born) :
    b.child ∈ first ∨ clean b.root := by
  by_cases listed : b.born ≤ closed
  · refine Or.inl ?_
    rw [← unchanged]
    exact listing listed
  · exact Or.inr (late_birth_is_patched continuous (walk b.parent parent) masked ordered (Nat.lt_of_not_le listed) source)

/-- **A fork of a fork born late is clean too.** The late fork holds its own birth root, or roots it published itself, all
after the mark. -/
theorem late_descendant_is_clean {clean : Nat → Prop} {birth : Birth} {published held : Nat → Prop} {next : Birth}
    (own : ∀ root, held root → root = birth.root ∨ published root)
    (born : clean birth.root) (masked : ∀ root, published root → clean root) (source : held next.root) :
    clean next.root := by
  rcases own next.root source with same | later
  · rw [same]; exact born
  · exact masked next.root later

/-- `joins::starts_clean`: whether the root's owner was walked, the position of its newest root then, whether this root
was among those the walk proved, and the root's position. -/
def startsClean (walked : Bool) (newest : Option Nat) (held : Bool) (at_ : Nat) : Bool :=
  walked && (held || match newest with | none => true | some newest => decide (newest < at_))

/-- The owner walk reaches the root by name or by knowing every debt up through its position. -/
def provesBirth (newest : Option Nat) (held : Bool) (at_ : Nat) (knew : Bool) : Bool :=
  startsClean (held || knew) newest held at_

def NeedsListing (resolved published : Bool) : Prop :=
  resolved = true ∧ published = true

/-- A resolved walk that skipped the listing had no publications.
It can cover a birth by position exactly when it knew the debts through that position. -/
theorem skipped_listing_requires_debt_coverage {resolved published : Bool}
    (clean : resolved = true) (skipped : ¬ NeedsListing resolved published)
    (top pos : Nat) (knew : Bool) :
    provesBirth (if published then some top else none) false pos knew = knew := by
  have unpublished : published = false := by
    cases published
    · rfl
    · exact (skipped ⟨clean, rfl⟩).elim
  rw [unpublished]
  cases knew <;> rfl

#print axioms skipped_listing_requires_debt_coverage

inductive Evidence where
  | unknown
  | empty
  | audited (clean : Bool)
  | descendant (pos : Nat) (first : Option Nat)

def JoinsClean : Evidence → Prop
  | .unknown => False
  | .empty => True
  | .audited clean => clean = true
  | .descendant pos first => ∀ debt, first = some debt → pos < debt

/-- A set of position and digest pairs is ordered by position first. -/
def FirstDebt (owed : Nat → Prop) : Option Nat → Prop
  | none => ∀ pos, ¬ owed pos
  | some first => owed first ∧ ∀ pos, owed pos → first ≤ pos

/-- A parent admitted on birth evidence has no named roots and knew no debts.
Checking its first debt yields exactly the walk rule for that parent. -/
theorem first_debt_replaces_an_empty_walk {owed : Nat → Prop} {first : Option Nat} {pos : Nat}
    (least : FirstDebt owed first) {knew : Bool}
    (complete : knew = true ↔ ∀ debt, owed debt → pos < debt) :
    JoinsClean (.descendant pos first) ↔ provesBirth none false pos knew = true := by
  have equivalent : provesBirth none false pos knew = true ↔ knew = true := by
    cases knew <;> rfl
  rw [equivalent, complete]
  cases first with
  | none =>
    simp only [FirstDebt] at least
    constructor
    · exact fun _ debt h => (least debt h).elim
    · intro _
      simp [JoinsClean]
  | some first =>
    simp only [FirstDebt] at least
    constructor
    · exact fun passed debt h => Nat.lt_of_lt_of_le (passed first rfl) (least.2 debt h)
    · intro allLater debt eq
      have same : first = debt := Option.some.inj eq
      subst debt
      exact allLater first least.1

#print axioms first_debt_replaces_an_empty_walk

/-- Even if another root at the same position was known, a missed debt rules out position alone.
Direct evidence names the exact root, including its digest. -/
theorem unseen_debt_requires_named_root {owed : List (Nat × Bool)} {newest : Option Nat}
    {held knew : Bool} {at_ debt : Nat}
    (scope : knew = true ↔ ∀ entry ∈ owed, entry.1 ≤ at_ → entry.2 = true)
    (miss : (debt, false) ∈ owed) (below : debt ≤ at_) :
    provesBirth newest held at_ knew = held := by
  have unknown : knew ≠ true := by
    intro allKnown
    have impossible : false = true := scope.mp allKnown (debt, false) miss below
    cases impossible
  cases knew <;> cases held <;> simp_all [provesBirth, startsClean]

#print axioms unseen_debt_requires_named_root

/-- A passed audit can release an owed root it did not open only within the published prefix. -/
def auditJudged (opened : Bool) (at_ : Nat) (newest : Option Nat) : Bool :=
  opened || match newest with | none => false | some top => decide (at_ ≤ top)

/-- Without direct evidence the audit and the later-root rule cover opposite sides of the same cut. -/
theorem unopened_root_boundary (at_ : Nat) (newest : Option Nat) :
    auditJudged false at_ newest = true ↔ startsClean true newest false at_ = false := by
  cases newest <;> simp [auditJudged, startsClean]

/-- What a recorded walk of one database proves (`EraseProgress::Walked`), `position` giving each root's place in its
history: the roots it names, and every root its database published past the newest one the walk opened. -/
structure Walk (owned : Nat → Prop) (position : Nat → Nat) (clean : Nat → Prop) where
  newest : Option Nat
  held : List Nat
  proven : ∀ root ∈ held, clean root
  later : ∀ root, owned root → (∀ at_, newest = some at_ → at_ < position root) → clean root

/-- **A join that starts clean holds nothing the erase covers.** -/
theorem starts_clean_is_sound {owned : Nat → Prop} {position : Nat → Nat} {clean : Nat → Prop}
    (walk : Walk owned position clean) {root : Nat} (source : owned root)
    (accepted : startsClean true walk.newest (decide (root ∈ walk.held)) (position root) = true) : clean root := by
  by_cases held : root ∈ walk.held
  · exact walk.proven root held
  · refine walk.later root source fun at_ same => ?_
    simpa [startsClean, held, same] using accepted

/-- **A fork recorded after its parent's walk starts clean.** The parent still held the root, so the walk listed it or it
was published later, at a higher position than the newest root then. -/
theorem late_fork_starts_clean {retained : Nat → Nat → List Nat} {published position : Nat → Nat} {held : List Nat}
    {newest : Option Nat} {walked : Nat} {b : Birth}
    (continuous : Continuous retained published)
    (listed : ∀ root ∈ retained b.parent walked, root ∈ held)
    (ascending : ∀ root ∈ retained b.parent b.born, walked < published root → ∀ at_, newest = some at_ → at_ < position root)
    (late : walked ≤ b.born) (source : b.root ∈ retained b.parent b.born) :
    startsClean true newest (decide (b.root ∈ held)) (position b.root) = true := by
  by_cases before : published b.root ≤ walked
  · have found := listed b.root (continuous b.parent b.root b.born walked source before late)
    simp [startsClean, found]
  · have above := ascending b.root source (Nat.lt_of_not_le before)
    cases same : newest with
    | none => simp [startsClean]
    | some at_ => simp [startsClean, above at_ same]

/-- **Each further repeat needs a deeper fork.** `unproven k db` says that `db` joined and no proof reached it by the end
of pass `k`. By `late_fork_starts_clean` the owner of its birth root had no walk when pass `k` began, so it was itself
unproven a pass earlier. The number of repeats is then at most the depth of the family's lineage, which
`MAX_CLOSURE_MEMBERS` bounds. -/
theorem repeats_need_a_deeper_fork {unproven : Nat → Nat → Prop} {depth : Nat → Nat}
    (inherited : ∀ k db, unproven (k + 1) db → ∃ owner, unproven k owner ∧ depth owner < depth db) :
    ∀ k db, unproven k db → k ≤ depth db := by
  intro k
  induction k with
  | zero => intro db _; exact Nat.zero_le _
  | succ k ih =>
    intro db waits
    obtain ⟨owner, earlier, above⟩ := inherited k db waits
    have := ih owner earlier
    omega

/-- So past the family's greatest depth no pass ends on an unproven join. -/
theorem repeats_are_bounded {unproven : Nat → Nat → Prop} {depth : Nat → Nat} {bound : Nat}
    (inherited : ∀ k db, unproven (k + 1) db → ∃ owner, unproven k owner ∧ depth owner < depth db)
    (shallow : ∀ db, depth db < bound) : ∀ db, ¬ unproven bound db := by
  intro db waits
  have := repeats_need_a_deeper_fork inherited bound db waits
  have := shallow db
  omega

/-- **A root at the newest position is not proven by position.** It can be another root than the one the walk opened. -/
theorem the_newest_position_alone_proves_nothing : startsClean true (some 7) false 7 = false := by decide

/-- **One read of the scope misses a fork.** The pass reads the scope at 1. At 2 database 5 forks from root 9, which the
erase reaches. By the walk at 3 the parent has released root 9, so the walk is clean, and the fork is in no scope it
read. -/
theorem one_scope_read_misses_a_fork :
    let retained : Nat → Nat → List Nat := fun _ t => if t ≤ 2 then [9] else []
    let clean : Nat → Prop := fun root => root ≠ 9
    let b : Birth := ⟨5, 0, 9, 2⟩
    b.root ∈ retained b.parent b.born ∧ (∀ root ∈ retained b.parent 3, clean root) ∧
      b.child ∉ [0] ∧ ¬ clean b.root := by
  intro retained clean b
  refine ⟨by simp [retained, b], by simp [retained], by simp [b], by simp [clean, b]⟩

end RTDB.Erase.ForkScope
