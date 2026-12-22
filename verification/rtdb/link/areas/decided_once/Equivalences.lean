import RTDB.Link.Generated
import RTDB.System.CommitStep

/-! What a head shows of its log, and what a lookup finds before a decision. Verus `decided_once` proves
`remembers_log` of each head that production makes (`a_head_that_stands_remembers_its_log`), and both statements of
each lookup that finds nothing (`decides_at_its_own_head`, `judged_projects_to_the_link`). They are the premises
`Remembers` and `Judged` of `RTDB.System.CommitStep`.

`decides` gives the decision that a record carries, and `asked` the slot of a decision. `due` is the bound of the
head, as a test. -/

namespace RTDB.Link.decided_once

open RTDB.Core.DecidedOnce (Reached)
open RTDB.System.CommitStep

variable {R A Y : Type} [Nonempty Y] {decides : R → Option A} {asked : A → Y} {horizon : Y → Option Int}
variable {f : Nat → R} {n : Nat} {shown : Nat → Bool} {present : Nat → Prop} {due : Y → Bool} {floor : Option Int}

theorem link_remembers_log (shows : ∀ p, shown p = true ↔ present p)
    (bound : ∀ k, due k = true ↔ Reached (horizon k) floor) :
    remembers_log (fun p => (decides (f p)).map asked) due shown n ↔
      Remembers decides asked horizon f n present floor := by
  constructor
  · intro all i a pos within there
    dsimp only [remembers_log] at all
    have here := all i ⟨pos, within⟩
    rw [there] at here
    exact Or.imp (shows i).mp (bound (asked a)).mp here
  · intro all
    dsimp only [remembers_log]
    intro p inside
    cases there : decides (f p) with
    | none => exact True.intro
    | some a => exact Or.imp (shows p).mpr (bound (asked a)).mpr (all p a inside.1 inside.2 there)

theorem link_finds_nothing (k : Y) (shows : ∀ p, shown p = true ↔ present p)
    (bound : ∀ k, due k = true ↔ Reached (horizon k) floor) :
    finds_nothing (fun p => (decides (f p)).map asked) due shown n k ↔
      Looked decides asked horizon f n k present floor .fresh := by
  constructor
  · intro found
    dsimp only [finds_nothing] at found
    refine .fresh (fun reached => found.1 ((bound k).mpr reached)) ?_
    intro i a pos within there seen
    have here := found.2 i ⟨pos, within⟩
    rw [there] at here
    exact here ((shows i).mpr seen)
  · intro looked
    cases looked with
    | fresh live absent =>
      dsimp only [finds_nothing]
      refine ⟨fun reached => live ((bound k).mp reached), ?_⟩
      intro p inside
      cases there : decides (f p) with
      | none => exact True.intro
      | some a => exact fun seen => absent p a inside.1 inside.2 there ((shows p).mp seen)

/-- **One lookup of production is `Judged`.** -/
theorem judged_of_lookup {k : Y} (shows : ∀ p, shown p = true ↔ present p)
    (bound : ∀ k, due k = true ↔ Reached (horizon k) floor)
    (remembers : remembers_log (fun p => (decides (f p)).map asked) due shown n)
    (nothing : finds_nothing (fun p => (decides (f p)).map asked) due shown n k) :
    Judged decides asked horizon f n k :=
  ⟨present, floor, (link_remembers_log shows bound).mp remembers, (link_finds_nothing k shows bound).mp nothing⟩

#print axioms link_remembers_log
#print axioms link_finds_nothing
#print axioms judged_of_lookup

end RTDB.Link.decided_once
