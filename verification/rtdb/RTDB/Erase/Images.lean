import Std

/-!
# What an image review accepts

`Collector::images_through` records that a member stores nothing an erase covers. It never opens the objects no root
reaches. It judges each by where it came from, under the two bounds `retained::Retained::of` takes from the member's
retained roots: the version an upload was taken at, and the position of the retirement that dropped the object.

`accepted_review_holds_nothing` proves that every object an accepted review leaves stored holds nothing the erase
covers. `a_weaker_bound_leaves_a_covered_upload` and `a_retirement_at_the_bound_leaves_a_covered_object` show that
neither bound can be relaxed.
-/

namespace RTDB.Erase.Images

/-- A root of the member's own history: the position it covers and the version of its image. -/
structure Root where
  through : Nat
  version : Nat

/-- Where a stored object comes from. A retirement names the root it dropped the object from. -/
inductive Source where
  | reached (root : Root)
  | upload (projected : Nat)
  | retired (at_ : Nat) (dropped : Root)
  | unnamed

/-- `retained::Retained`: `none` for `reflectedAt` where the member retains no root and so proves no upload. -/
structure Bounds where
  reflectedAt : Option Nat
  oldest : Option Nat

/-- What `images_through` accepts. An object no root, claim or record names refuses the review. -/
def Accepts (roots : List Root) (b : Bounds) : Source → Prop
  | .reached root => root ∈ roots
  | .upload projected => ∃ at_, b.reflectedAt = some at_ ∧ at_ ≤ projected
  | .retired at_ _ => ∃ first, b.oldest = some first ∧ first < at_
  | .unnamed => False

/-- `Retained::of`'s contract, over the version `resolved` the member's history orders the erase at. -/
structure Sound (roots : List Root) (resolved : Nat) (b : Bounds) : Prop where
  reflect : ∀ root ∈ roots, resolved ≤ root.version
  uploads : ∀ at_, b.reflectedAt = some at_ → resolved ≤ at_
  oldest : ∀ first, b.oldest = some first → ∃ root ∈ roots, root.through = first

/-- How the member writes. `image`: a root whose image is at or past the resolution reaches nothing covered, since the
flush resolved the erase and the pass patched what earlier roots shared. `written`: an upload taken at or past it
resolved the erase too. `order`: later roots carry later versions. `drop`: a retirement past a retained root takes its
objects from that root or a later one. -/
structure Writes {Object : Type} (source : Object → Source) (covered : Object → Prop) (roots : List Root)
    (resolved : Nat) : Prop where
  image : ∀ o root, source o = .reached root → resolved ≤ root.version → ¬ covered o
  written : ∀ o projected, source o = .upload projected → resolved ≤ projected → ¬ covered o
  dropped : ∀ o at_ root, source o = .retired at_ root → resolved ≤ root.version → ¬ covered o
  order : ∀ first ∈ roots, ∀ o at_ root, source o = .retired at_ root → first.through ≤ root.through →
    first.version ≤ root.version
  drop : ∀ first ∈ roots, ∀ o at_ root, source o = .retired at_ root → first.through < at_ →
    first.through ≤ root.through

/-- **An accepted review leaves nothing the erase covers.** -/
theorem accepted_review_holds_nothing {Object : Type} {source : Object → Source} {covered : Object → Prop}
    {roots : List Root} {resolved : Nat} {b : Bounds} (sound : Sound roots resolved b)
    (writes : Writes source covered roots resolved) (stored : Object → Prop)
    (accepted : ∀ o, stored o → Accepts roots b (source o)) : ∀ o, stored o → ¬ covered o := by
  intro o present
  have ok := accepted o present
  cases from_ : source o with
  | reached root =>
    rw [from_] at ok
    exact writes.image o root from_ (sound.reflect root ok)
  | upload projected =>
    rw [from_] at ok
    obtain ⟨at_, bound, past⟩ := ok
    exact writes.written o projected from_ (Nat.le_trans (sound.uploads at_ bound) past)
  | retired at_ root =>
    rw [from_] at ok
    obtain ⟨first, bound, past⟩ := ok
    obtain ⟨base, kept, same⟩ := sound.oldest first bound
    have later := writes.drop base kept o at_ root from_ (by omega)
    exact writes.dropped o at_ root from_
      (Nat.le_trans (sound.reflect base kept) (writes.order base kept o at_ root from_ later))
  | unnamed =>
    rw [from_] at ok
    exact ok.elim

/-- **A version bound below the resolution accepts a covered upload.** The member resolved the erase at version 7 and an
upload was taken at version 6, so it can hold the unit. A bound of 5, from a root that does not reflect the erase,
accepts it. -/
theorem a_weaker_bound_leaves_a_covered_upload :
    Accepts [⟨5, 5⟩] ⟨some 5, some 5⟩ (.upload 6) ∧ ¬ Sound [⟨5, 5⟩] 7 ⟨some 5, some 5⟩ := by
  refine ⟨⟨5, rfl, by decide⟩, fun sound => ?_⟩
  have := sound.uploads 5 rfl
  omega

/-- **A retirement at the bound can drop objects of an older root.** The root at 5 is the oldest kept, and its own
retirement record, at 5, holds what the root at 3 reached. The strict bound refuses it. -/
theorem a_retirement_at_the_bound_leaves_a_covered_object :
    ¬ Accepts [⟨5, 7⟩] ⟨some 7, some 5⟩ (.retired 5 ⟨3, 3⟩) := by
  rintro ⟨first, bound, past⟩
  obtain rfl := Option.some.inj bound
  exact Nat.lt_irrefl _ past

end RTDB.Erase.Images
