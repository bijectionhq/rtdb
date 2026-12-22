set_option autoImplicit false

/-!
See spec/history.allium.

A fork that is ever reported born holds every file that it names, at every later instant, until its own deletion
(`a_reported_fork_keeps_its_files`).

One fork and the files it borrows. Before its root object is stored nobody counts the fork, so only the edge on its parent
keeps those files. Its attempts may stop, give up, or have a put under way whose outcome nobody knows, so `land` is allowed
at any time after an attempt started. The register of the fork decides the birth once: `confirm` after the object is
stored (`lineage::confirm_birth`, `durable_roots::born_object`), or `refuse` when the deadline of the edge has passed
(`lineage::settle_birth`). Both are `Membership::settle_birth` (`settle_is_a_step`). An edge goes only after that decision
(`Membership::settles_edge`), and a birth is reported only from it.

Two rules are needed, and each control drops one:

* `an_edge_closed_while_the_birth_is_open_loses_the_files`: an attempt closes its edge because it failed, or a timer because
  its deadline passed, and the object lands afterwards.
* `an_object_alone_reports_a_birth_without_its_files`: the birth was refused before the edge went, and a retry reports it
  from the object that landed late.

By reading, and not by this model. `letGo` is the instant at which the parent holds the files by no root and by no edge.
A root that the parent let go is never registered or pinned again, and an attempt checks after it opened its edge that the
root still is (`RegisteredRetainedRoot::require_published`), which is the guard `kept` of `start`. `delete` reads the root
object of the fork after that instant. A collection pass that starts at the parent reads the parent's edges first and its
children later. A pass that starts at another owner of the files and meets the fork before the parent is not covered.
`object` stands for any root object of the fork: collection takes the first one only once the fork published another.
-/

namespace RTDB.System.Compose.BornFork

inductive Fate where
  | open_ | borne | never
  deriving DecidableEq

structure World where
  fate : Fate
  /-- The parent's fork edge pins the files. -/
  edge : Bool
  /-- Some attempt passed every check, so its put may land. -/
  started : Bool
  /-- A root object of the fork is stored. -/
  object : Bool
  /-- The parent was found to hold the files no more. -/
  gone : Bool
  deleted : Bool
  reported : Bool
  /-- The fork itself was deleted. -/
  ended : Bool

def fresh : World := ⟨.open_, false, false, false, false, false, false, false⟩

/-- When an edge may close, and what a caller reports as born. -/
structure Rules where
  closes : World → Prop
  reports : World → Prop

def production : Rules := ⟨fun w => w.fate ≠ .open_, fun w => w.object = true ∧ w.fate = .borne⟩

inductive Step (r : Rules) : World → World → Prop
  | openEdge {w : World} : Step r w { w with edge := true }
  | start {w : World} (edge : w.edge = true) (kept : w.gone = false) : Step r w { w with started := true }
  | land {w : World} (started : w.started = true) : Step r w { w with object := true }
  | confirm {w : World} (here : w.object = true) (undecided : w.fate = .open_) : Step r w { w with fate := .borne }
  | refuse {w : World} (undecided : w.fate = .open_) : Step r w { w with fate := .never }
  | closeEdge {w : World} (may : r.closes w) : Step r w { w with edge := false }
  | letGo {w : World} (none : w.edge = false) : Step r w { w with gone := true }
  | delete {w : World} (gone : w.gone = true) (absent : w.object = false) : Step r w { w with deleted := true }
  | report {w : World} (born : r.reports w) : Step r w { w with reported := true }
  | endFork {w : World} : Step r w { w with fate := .never, object := false, ended := true }

inductive Runs (r : Rules) (w : World) : World → Prop
  | refl : Runs r w w
  | step {u v : World} : Runs r w u → Step r u v → Runs r w v

/-- `Membership::settle_birth` on a register whose id is not spent. -/
def settled : Fate → Bool → Bool → Option Fate
  | .open_, true, _ => some .borne
  | .open_, false, true => some .never
  | .open_, false, false => none
  | .borne, _, _ => none
  | .never, _, _ => none

/-- What the register stores is a step. `rooted` was read before the write, and an object stays until the fork ends. -/
theorem settle_is_a_step {r : Rules} {w : World} {rooted over : Bool} {next : Fate}
    (found : rooted = true → w.object = true) (stored : settled w.fate rooted over = some next) :
    Step r w { w with fate := next } := by
  cases undecided : w.fate with
  | open_ =>
    rw [undecided] at stored
    cases rooted with
    | true =>
      have same : some Fate.borne = some next := stored
      cases same
      exact .confirm (found rfl) undecided
    | false =>
      cases over with
      | true =>
        have same : some Fate.never = some next := stored
        cases same
        exact .refuse undecided
      | false =>
        have none_ : (none : Option Fate) = some next := stored
        cases none_
  | borne =>
    rw [undecided] at stored
    have none_ : (none : Option Fate) = some next := stored
    cases none_
  | never =>
    rw [undecided] at stored
    have none_ : (none : Option Fate) = some next := stored
    cases none_

structure Inv (w : World) : Prop where
  /-- While the birth is open, the edge of a started attempt stands. -/
  holds : w.started = true → w.fate = .open_ → w.edge = true ∧ w.gone = false
  stands : w.fate = .borne → w.object = true ∧ w.deleted = false
  came : w.object = true → w.started = true
  order : w.deleted = true → w.gone = true
  told : w.reported = true → w.ended = true ∨ w.fate = .borne

theorem inv_fresh : Inv fresh where
  holds h _ := absurd (show false = true from h) (by decide)
  stands h := absurd (show Fate.open_ = Fate.borne from h) (by decide)
  came h := absurd (show false = true from h) (by decide)
  order h := absurd (show false = true from h) (by decide)
  told h := absurd (show false = true from h) (by decide)

theorem inv_step {w v : World} (inv : Inv w) (step : Step production w v) : Inv v := by
  cases step with
  | openEdge => exact ⟨fun s o => ⟨rfl, (inv.holds s o).2⟩, inv.stands, inv.came, inv.order, inv.told⟩
  | start edge kept => exact ⟨fun _ _ => ⟨edge, kept⟩, inv.stands, fun _ => rfl, inv.order, inv.told⟩
  | land started =>
    exact ⟨inv.holds, fun b => ⟨rfl, (inv.stands b).2⟩, fun _ => started, inv.order, inv.told⟩
  | confirm here undecided =>
    have whole : w.deleted = false := by
      cases lost : w.deleted with
      | false => rfl
      | true =>
        exact absurd ((inv.order lost).symm.trans (inv.holds (inv.came here) undecided).2) (by decide)
    exact ⟨fun _ o => absurd (show Fate.borne = Fate.open_ from o) (by decide), fun _ => ⟨here, whole⟩, inv.came, inv.order,
      fun _ => .inr rfl⟩
  | refuse undecided =>
    exact ⟨fun _ o => absurd (show Fate.never = Fate.open_ from o) (by decide),
      fun b => absurd (show Fate.never = Fate.borne from b) (by decide), inv.came, inv.order,
      fun r => (inv.told r).elim .inl (fun b => absurd (b.symm.trans undecided) (by decide))⟩
  | closeEdge may =>
    exact ⟨fun _ o => absurd (show w.fate = .open_ from o) may, inv.stands, inv.came, inv.order, inv.told⟩
  | letGo none =>
    exact ⟨fun s o => absurd ((inv.holds s o).1.symm.trans none) (by decide), inv.stands, inv.came, fun _ => rfl, inv.told⟩
  | delete gone absent =>
    exact ⟨inv.holds, fun b => absurd ((inv.stands b).1.symm.trans absent) (by decide), inv.came, fun _ => gone, inv.told⟩
  | report born => exact ⟨inv.holds, inv.stands, inv.came, inv.order, fun _ => .inr born.2⟩
  | endFork =>
    exact ⟨fun _ o => absurd (show Fate.never = Fate.open_ from o) (by decide),
      fun b => absurd (show Fate.never = Fate.borne from b) (by decide),
      fun o => absurd (show false = true from o) (by decide), inv.order, fun _ => .inl rfl⟩

theorem inv_runs {w v : World} (inv : Inv w) (runs : Runs production w v) : Inv v := by
  induction runs with
  | refl => exact inv
  | step _ step ih => exact inv_step ih step

theorem still_reported {r : Rules} {w v : World} (runs : Runs r w v) (told : w.reported = true) : v.reported = true := by
  induction runs with
  | refl => exact told
  | step _ step ih => cases step <;> first | exact ih | rfl

/-- **A fork that is ever reported born holds every file that it names, at every later instant, until its own deletion.** -/
theorem a_reported_fork_keeps_its_files {w v : World} (before : Runs production fresh w) (told : w.reported = true)
    (later : Runs production w v) (lives : v.ended = false) : v.deleted = false := by
  have inv := inv_runs (inv_runs inv_fresh before) later
  rcases inv.told (still_reported later told) with over | borne
  · exact absurd (over.symm.trans lives) (by decide)
  · exact (inv.stands borne).2

/-! ## The controls -/

/-- An edge goes with its attempt or with its deadline, whatever became of the put. -/
def closesOnFailure : Rules := ⟨fun _ => True, production.reports⟩

theorem an_edge_closed_while_the_birth_is_open_loses_the_files :
    ∃ w, Runs closesOnFailure fresh w ∧ w.reported = true ∧ w.ended = false ∧ w.deleted = true :=
  ⟨_, ((((((((Runs.refl (r := closesOnFailure) (w := fresh)).step .openEdge).step (.start rfl rfl)).step
    (.closeEdge trivial)).step (.letGo rfl)).step (.delete rfl rfl)).step (.land rfl)).step (.confirm rfl rfl)).step
    (.report ⟨rfl, rfl⟩), rfl, rfl, rfl⟩

/-- A retry reports the birth from the object that it finds. -/
def reportsTheObject : Rules := ⟨production.closes, fun w => w.object = true⟩

theorem an_object_alone_reports_a_birth_without_its_files :
    ∃ w, Runs reportsTheObject fresh w ∧ w.reported = true ∧ w.ended = false ∧ w.deleted = true :=
  ⟨_, ((((((((Runs.refl (r := reportsTheObject) (w := fresh)).step .openEdge).step (.start rfl rfl)).step
    (.refuse rfl)).step (.closeEdge (show Fate.never ≠ Fate.open_ by decide))).step (.letGo rfl)).step
    (.delete rfl rfl)).step (.land rfl)).step (.report rfl), rfl, rfl, rfl⟩

end RTDB.System.Compose.BornFork
