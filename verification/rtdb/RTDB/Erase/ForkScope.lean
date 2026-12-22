import Std

/-!
# A fork born while an erase is purged

An erase pass reads its scope, then walks the roots each member retains and patches what they reach. A fork can be born
at any time. `Collector::close_scope` reads the scope again after the walk and settles nothing where it changed.

`every_fork_is_walked_or_born_clean` splits every fork on that second read. One recorded by then was in the scope the
pass walked. One recorded later starts from a root its parent still held, so either the walk saw that root and patched
it, or the root was published after the walk by a writer under the mark. No deadline or duration enters.

`one_scope_read_misses_a_fork` is the history without the second read.
-/

namespace RTDB.Erase.ForkScope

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
