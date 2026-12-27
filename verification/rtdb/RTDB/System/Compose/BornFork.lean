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
object of the fork after that instant.

A pass does not read both at once, so its readings need an order: whoever has no root is read after everyone who could have
let its files go (`a_fork_without_a_root_is_read_after_its_parent`). Every walk keeps that order by one function
(`rtdb_reclaim::reading_order::onward`, Verus `reclaim_kernel_step`: `Settled` only of readings `in_order`), wherever it starts
(`rtdb_reclaim::reach`, `rtdb_gc::reach::reader_of`, `rtdb_reclaim::OutsideWalk`): a member without a root counts only
if its reading began after that of every visited member with a root had ended, and is read again otherwise. An erase starts a
walk at every member of its scope, so it can read the fork first, and the next file is judged over what that walk read. The
control `a_fork_read_before_its_parent_is_missed` is that sequence. The same function
settles only once everyone was read whom a start or a birth names (`everyone_was_read`), so a walk that came to the fork came
to its parent (`a_fork_under_way_has_its_parent_visited`): both are born of the one catalog that names the file, or one of
the other's. By reading: a walk names every birth whose catalog may name the file, from the register of the child and from the
list of the owner. While the register of a fork names no catalog yet, only the owner's list leads to the fork.
An erase makes a second walk, and what no reader outside it holds it punctures for good (`rtdb_reclaim::OutsideWalk`). That
walk skips a disposed ancestor of the issuer with every root that its edges pin, so `gone` says nothing to it. It reads the
open edges of the ancestor, then the births. An open edge, or a database without a root whose birth nothing refused, ends the
pass without a puncture. `a_fork_that_an_erase_did_not_find_is_never_born` is that order. By reading: a disposed database
takes no new edge (`close_to_readers`), and a birth reference is written before the edge can close.
A reader that appears after that walk needs nothing that the erase punctures. A new fork of a database outside takes a root
that the database retains, and the walk read all of those. A later root keeps only files of these roots, or new ones. A new
fork of the issuer or of a descendant inherits the erase ledger and reads through the successors of the punctured files.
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

/-! ## A pass reads one member after another -/

/-- The parent held the files no more when it was read, and the fork had no root at a later reading. -/
structure Unneeded (w : World) : Prop where
  gone : w.gone = true
  over : w.started = true → w.fate ≠ .open_
  notBorne : w.fate ≠ .borne
  came : w.object = true → w.started = true

theorem unneeded_step {w v : World} (inv : Unneeded w) (step : Step production w v) : Unneeded v := by
  cases step with
  | openEdge => exact ⟨inv.gone, inv.over, inv.notBorne, inv.came⟩
  | start _ kept => exact absurd (inv.gone.symm.trans kept) (by decide)
  | land started => exact ⟨inv.gone, inv.over, inv.notBorne, fun _ => started⟩
  | confirm here undecided => exact absurd undecided (inv.over (inv.came here))
  | refuse _ =>
    exact ⟨inv.gone, fun _ o => absurd (show Fate.never = Fate.open_ from o) (by decide),
      fun b => absurd (show Fate.never = Fate.borne from b) (by decide), inv.came⟩
  | closeEdge _ => exact ⟨inv.gone, inv.over, inv.notBorne, inv.came⟩
  | letGo _ => exact ⟨rfl, inv.over, inv.notBorne, inv.came⟩
  | delete _ _ => exact ⟨inv.gone, inv.over, inv.notBorne, inv.came⟩
  | report _ => exact ⟨inv.gone, inv.over, inv.notBorne, inv.came⟩
  | endFork =>
    exact ⟨inv.gone, fun _ o => absurd (show Fate.never = Fate.open_ from o) (by decide),
      fun b => absurd (show Fate.never = Fate.borne from b) (by decide),
      fun o => absurd (show false = true from o) (by decide)⟩

theorem unneeded_runs {w v : World} (inv : Unneeded w) (runs : Runs production w v) : Unneeded v := by
  induction runs with
  | refl => exact inv
  | step _ step ih => exact unneeded_step ih step

/-- From the instant at which the parent let the files go, the birth is decided or no attempt passed its checks. -/
structure LetGo (w : World) : Prop where
  gone : w.gone = true
  over : w.started = true → w.fate ≠ .open_

theorem let_go_runs {w v : World} (inv : LetGo w) (runs : Runs production w v) : LetGo v := by
  induction runs with
  | refl => exact inv
  | step _ step ih =>
    cases step with
    | openEdge => exact ⟨ih.gone, ih.over⟩
    | start _ kept => exact absurd (ih.gone.symm.trans kept) (by decide)
    | land _ => exact ⟨ih.gone, ih.over⟩
    | confirm _ _ =>
      exact ⟨ih.gone, fun _ o => absurd (show Fate.borne = Fate.open_ from o) (by decide)⟩
    | refuse _ =>
      exact ⟨ih.gone, fun _ o => absurd (show Fate.never = Fate.open_ from o) (by decide)⟩
    | closeEdge _ => exact ⟨ih.gone, ih.over⟩
    | letGo _ => exact ⟨rfl, ih.over⟩
    | delete _ _ => exact ⟨ih.gone, ih.over⟩
    | report _ => exact ⟨ih.gone, ih.over⟩
    | endFork => exact ⟨ih.gone, fun _ o => absurd (show Fate.never = Fate.open_ from o) (by decide)⟩

/-- **The order of a pass.** The parent is read at `u` and holds the files no more. The fork is read at `v`, no earlier, and
has no root. Then no fork that lives is ever reported born, whenever the deletion comes and whatever lands meanwhile. -/
theorem a_fork_without_a_root_is_read_after_its_parent {u v w : World} (parent : Runs production fresh u)
    (gone : u.gone = true) (between : Runs production u v) (rootless : v.object = false) (later : Runs production v w)
    (told : w.reported = true) : w.ended = true := by
  have atParent := inv_runs inv_fresh parent
  have let_ : LetGo u := ⟨gone, fun s o => absurd ((atParent.holds s o).2.symm.trans gone) (by decide)⟩
  have atFork := inv_runs atParent between
  have still := let_go_runs let_ between
  have unneeded : Unneeded v := ⟨still.gone, still.over,
    fun b => absurd ((atFork.stands b).1.symm.trans rootless) (by decide),
    fun o => absurd (o.symm.trans rootless) (by decide)⟩
  exact ((inv_runs atFork later).told told).elim id fun b => absurd b (unneeded_runs unneeded later).notBorne

/-! ## A walk visits both ends of a birth -/

/-- The catalog that each database was born on, by its owner and its place there, and which of them name the file. -/
structure Family (Database : Type) where
  bornOn : Database → Option (Database × Nat)
  names : Database × Nat → Prop

/-- Everyone was read whom a birth of a visited database names, from either end. -/
structure Visits {Database : Type} (family : Family Database) (visited : Database → Prop) : Prop where
  owner : ∀ {child : Database} {root : Database × Nat},
    visited child → family.bornOn child = some root → family.names root → visited root.1
  child : ∀ {child : Database} {root : Database × Nat},
    visited root.1 → family.bornOn child = some root → family.names root → visited child

/-- **A walk that came to a fork, or to the owner of its catalog, came to its parent.** The fork is born of a catalog of its
parent, or of the catalog that the parent was itself born on. -/
theorem a_fork_under_way_has_its_parent_visited {Database : Type} {family : Family Database} {visited : Database → Prop}
    {fork parent : Database} {root : Database × Nat} (walk : Visits family visited) (born : family.bornOn fork = some root)
    (named : family.names root) (bore : root.1 = parent ∨ family.bornOn parent = some root)
    (seen : visited fork ∨ visited root.1) : visited parent := by
  have owner : visited root.1 := seen.elim (fun fork => walk.owner fork born named) id
  cases bore with
  | inl same => exact same ▸ owner
  | inr inherited => exact walk.child owner inherited named

/-- The fork 1 and its parent 2 are born on a catalog of 0 that names the file. -/
def siblings : Family Nat := ⟨fun | 0 => none | _ + 1 => some (0, 0), fun _ => True⟩

/-- **Control.** A walk that follows a birth to its owner alone, and no list, never comes to the parent. -/
theorem a_walk_without_the_lists_misses_the_parent :
    (∀ {child : Nat} {root : Nat × Nat}, child ≠ 2 → siblings.bornOn child = some root → siblings.names root → root.1 ≠ 2) ∧
      siblings.bornOn 1 = some (0, 0) ∧ siblings.bornOn 2 = some (0, 0) ∧ siblings.names (0, 0) ∧ (1 : Nat) ≠ 2 := by
  refine ⟨?_, rfl, rfl, trivial, by decide⟩
  intro child root _ born _
  cases child with
  | zero =>
    have none_ : (none : Option (Nat × Nat)) = some root := born
    cases none_
  | succ _ =>
    have same : some (0, 0) = some root := born
    cases same
    exact (by decide : (0 : Nat) ≠ 2)

/-! ## An erase skips a disposed parent -/

/-- Every step but a new edge: the parent is closed to readers. -/
inductive Closed (w : World) : World → Prop
  | refl : Closed w w
  | step {u v : World} (runs : Closed w u) (step : Step production u v) (old : u.edge = false → v.edge = false) : Closed w v

/-- No edge is open, and the birth is decided or no attempt passed its checks. -/
structure Shut (w : World) : Prop where
  edge : w.edge = false
  over : w.started = true → w.fate ≠ .open_

theorem shut_step {w v : World} (inv : Shut w) (step : Step production w v) (old : w.edge = false → v.edge = false) :
    Shut v := by
  refine ⟨old inv.edge, ?_⟩
  cases step with
  | openEdge => exact inv.over
  | start edge _ => exact absurd (inv.edge.symm.trans edge) (by decide)
  | land _ => exact inv.over
  | confirm _ _ => exact fun _ o => absurd (show Fate.borne = Fate.open_ from o) (by decide)
  | refuse _ => exact fun _ o => absurd (show Fate.never = Fate.open_ from o) (by decide)
  | closeEdge _ => exact inv.over
  | letGo _ => exact inv.over
  | delete _ _ => exact inv.over
  | report _ => exact inv.over
  | endFork => exact fun _ o => absurd (show Fate.never = Fate.open_ from o) (by decide)

/-- The fork is not born, and no attempt can bear it. -/
structure Barren (w : World) : Prop where
  shut : Shut w
  notBorne : w.fate ≠ .borne
  came : w.object = true → w.started = true

theorem barren_step {w v : World} (inv : Barren w) (step : Step production w v) (old : w.edge = false → v.edge = false) :
    Barren v := by
  have shut := shut_step inv.shut step old
  cases step with
  | openEdge => exact ⟨shut, inv.notBorne, inv.came⟩
  | start _ _ => exact ⟨shut, inv.notBorne, fun _ => rfl⟩
  | land started => exact ⟨shut, inv.notBorne, fun _ => started⟩
  | confirm here undecided => exact absurd undecided (inv.shut.over (inv.came here))
  | refuse _ => exact ⟨shut, fun b => absurd (show Fate.never = Fate.borne from b) (by decide), inv.came⟩
  | closeEdge _ => exact ⟨shut, inv.notBorne, inv.came⟩
  | letGo _ => exact ⟨shut, inv.notBorne, inv.came⟩
  | delete _ _ => exact ⟨shut, inv.notBorne, inv.came⟩
  | report _ => exact ⟨shut, inv.notBorne, inv.came⟩
  | endFork =>
    exact ⟨shut, fun b => absurd (show Fate.never = Fate.borne from b) (by decide),
      fun o => absurd (show false = true from o) (by decide)⟩

theorem closed_runs {w v : World} (runs : Closed w v) : Runs production w v := by
  induction runs with
  | refl => exact .refl
  | step _ step _ ih => exact .step ih step

theorem shut_runs {w v : World} (inv : Shut w) (runs : Closed w v) : Shut v := by
  induction runs with
  | refl => exact inv
  | step _ step old ih => exact shut_step ih step old

theorem barren_runs {w v : World} (inv : Barren w) (runs : Closed w v) : Barren v := by
  induction runs with
  | refl => exact inv
  | step _ step old ih => exact barren_step ih step old

/-- **The order of an erase.** The parent is closed and has no open edge for the fork at `u`. The fork is read at `v`, no
earlier, and has no root. Then no fork that lives is ever reported born, so a puncture takes nothing from it. -/
theorem a_fork_that_an_erase_did_not_find_is_never_born {u v w : World} (parent : Runs production fresh u)
    (edge : u.edge = false) (between : Closed u v) (rootless : v.object = false) (later : Closed v w)
    (told : w.reported = true) : w.ended = true := by
  have atParent := inv_runs inv_fresh parent
  have atFork := inv_runs atParent (closed_runs between)
  have shut : Shut v :=
    shut_runs ⟨edge, fun s o => absurd ((atParent.holds s o).1.symm.trans edge) (by decide)⟩ between
  have barren : Barren v := ⟨shut, fun b => absurd ((atFork.stands b).1.symm.trans rootless) (by decide),
    fun o => absurd (o.symm.trans rootless) (by decide)⟩
  exact ((inv_runs atFork (closed_runs later)).told told).elim id fun b => absurd b (barren_runs barren later).notBorne

/-! ## The controls -/

/-- An attempt runs, and only the edge keeps the files. -/
def underWay : World := ⟨.open_, true, true, false, false, false, false, false⟩

/-- The fork is born, and the parent held the files by its edge alone. -/
def released : World := ⟨.borne, false, true, true, true, false, false, false⟩

/-- **Control.** The erase skips the disposed parent and does not look at its open edge. The fork has no root, so the walk
names no reader. It is born after the puncture, without a new edge, and reads the files. -/
theorem a_skipped_edge_hides_a_fork :
    Runs production fresh underWay ∧ underWay.edge = true ∧ underWay.object = false ∧
      ∃ w, Closed underWay w ∧ w.reported = true ∧ w.ended = false :=
  ⟨((Runs.refl (r := production) (w := fresh)).step .openEdge).step (.start rfl rfl), rfl, rfl, _,
    (((Closed.refl (w := underWay)).step (.land rfl) (fun kept => kept)).step (.confirm rfl rfl) (fun kept => kept)).step
      (.report ⟨rfl, rfl⟩) (fun kept => kept), rfl, rfl⟩

/-- The fork is read first and has no root. It is born, its edge closes, and the parent is read and holds nothing. The two
readings name no reader, and a living fork that is reported born reads the files. -/
theorem a_fork_read_before_its_parent_is_missed :
    Runs production fresh underWay ∧ underWay.object = false ∧ Runs production underWay released ∧
      released.edge = false ∧ released.gone = true ∧
      ∃ w, Runs production released w ∧ w.reported = true ∧ w.ended = false :=
  ⟨((Runs.refl (r := production) (w := fresh)).step .openEdge).step (.start rfl rfl), rfl,
    ((((Runs.refl (r := production) (w := underWay)).step (.land rfl)).step (.confirm rfl rfl)).step
      (.closeEdge (show Fate.borne ≠ Fate.open_ by decide))).step (.letGo rfl), rfl, rfl,
    _, (Runs.refl (r := production) (w := released)).step (.report ⟨rfl, rfl⟩), rfl, rfl⟩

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
