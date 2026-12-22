import RTDB.System.Compose.CutCoverage

set_option autoImplicit false

/-!
See spec/writer.allium and spec/reclamation.allium.

A crash between any two durable writes of a checkpoint, a register edit, a collection or a log trim recovers
the fold of every acknowledged record.

`Step` has one constructor for each durable write, so every state `Reach` admits is a crash point:

* `append`: a quorum acknowledges one record.
* `put`: a root object is written after its files, while the register holds the root
  (`flush.rs::stage_prepared_root`). `Faithful` is what a complete cut gives (`CutCoverage.rootable_iff`).
* `edit`: one write of `CollectionRecords::edit_roots`. `kept` and `newest` are the contract of
  `RootRegister::edited`, stated as in `Multi.RegisteredDrop`. It may stage a root again after a release.
* `damage` and `remove`: collection deletes one file, which the catalogs of `names` name, or the object of `r`. Both
  need every such root neither pending nor published (`reclaim::removal_step`). Collection may stop between the two.
  Under `ordered`, `damage` also needs every listed root of `names` to be one the register supplies
  (`WithdrawnRoots::hold`): a released root loses its object before any file it names. A root whose catalog cannot be
  read counts as one that names the file.
* `trim`: a log prefix goes below a published cut (`RootRegister::select`, `TrimCut`).

`Supplied` is `RootRegister::supplied`, the Verus contract of `RootRegister::supplies`. `Base` is what
`newest_replay_base` selects and `walk_through_mode` replays from.

The birth root counts as published until a later root is. The register does not name it. The selection takes a
birth image without asking the register, and `rank_roots` keeps its object while no later root is published.

`crash_anywhere` is the law, under `ordered`. Without the order, `newest_listed_is_broken` reaches a crash where the
newest listed root has lost a file, and `old_order_opens_no_database` stages that root again: the register supplies
it, a recovery takes it as its base, and the base cannot open.

Not proved here, and premises of a use: that the keepers return every record above `floor`, that the store returns what
was put, that `withdrawn_roots` sees every object that can still land (a claim precedes the object, and
`put_object` reads the register between them), and that replay equals `foldl step`. No link area ties these definitions
to the Rust contracts.
-/

namespace RTDB.System.Compose.CrashRecovery

variable {E S R : Type}

/-- The cut a root names and the state its files decode to when none is missing. -/
structure Image (S R : Type) where
  cut : R → Nat
  state : R → S

structure Disk (E R : Type) where
  acked : List E
  floor : Nat
  pending : R → Prop
  published : R → Prop
  listed : R → Prop
  whole : R → Prop

def Faithful (image : Image S R) (step : S → E → S) (init : S) (log : List E) (r : R) : Prop :=
  image.cut r ≤ log.length ∧ image.state r = (log.take (image.cut r)).foldl step init

def Supplied (image : Image S R) (d : Disk E R) (r : R) : Prop :=
  d.pending r ∨ d.published r ∨ ∃ c, d.published c ∧ image.cut r < image.cut c

inductive Step (ordered : Prop) (image : Image S R) (step : S → E → S) (init : S) : Disk E R → Disk E R → Prop
  | append {d : Disk E R} (e : E) :
      Step ordered image step init d { d with acked := d.acked ++ [e] }
  | put {d : Disk E R} (r : R) (staged : d.pending r) (correct : Faithful image step init d.acked r) :
      Step ordered image step init d
        { d with listed := fun x => d.listed x ∨ x = r, whole := fun x => d.whole x ∨ x = r }
  | edit {d : Disk E R} (pending published : R → Prop)
      (single : ∀ a b, published a → published b → image.cut a = image.cut b → a = b)
      (kept : ∀ r, d.published r → ∃ t, published t ∧ image.cut r ≤ image.cut t)
      (newest : ∃ t, published t ∧ (∀ x, published x → image.cut x ≤ image.cut t) ∧
        (d.published t ∨ (d.pending t ∧ d.listed t))) :
      Step ordered image step init d { d with pending := pending, published := published }
  | damage {d : Disk E R} (names : R → Prop) (free : ∀ r, names r → ¬ d.pending r)
      (unpublished : ∀ r, names r → ¬ d.published r)
      (objects_first : ordered → ∀ r, names r → d.listed r → Supplied image d r) :
      Step ordered image step init d { d with whole := fun x => d.whole x ∧ ¬ names x }
  | remove {d : Disk E R} (r : R) (free : ¬ d.pending r) (unpublished : ¬ d.published r) :
      Step ordered image step init d { d with listed := fun x => d.listed x ∧ x ≠ r }
  | trim {d : Disk E R} (n : Nat) (c : R) (named : d.published c) (below : n ≤ image.cut c) :
      Step ordered image step init d { d with floor := n }

def birth (E : Type) (b : R) : Disk E R :=
  ⟨[], 0, fun _ => False, fun x => x = b, fun x => x = b, fun x => x = b⟩

inductive Reach (ordered : Prop) (image : Image S R) (step : S → E → S) (init : S) (b : R) : Disk E R → Prop
  | born : Reach ordered image step init b (birth E b)
  | write {d e : Disk E R} (before : Reach ordered image step init b d) (one : Step ordered image step init d e) :
      Reach ordered image step init b e

/-- The newest published root `t` is complete, and so is every pending listed root at or above its cut. -/
structure Top (image : Image S R) (d : Disk E R) (t : R) : Prop where
  published : d.published t
  listed : d.listed t
  whole : d.whole t
  newest : ∀ x, d.published x → image.cut x ≤ image.cut t
  pending : ∀ r, d.pending r → d.listed r → image.cut t ≤ image.cut r → d.whole r
  floor : d.floor ≤ image.cut t

structure Inv (image : Image S R) (step : S → E → S) (init : S) (d : Disk E R) : Prop where
  faithful : ∀ r, d.listed r → Faithful image step init d.acked r
  single : ∀ a b, d.published a → d.published b → image.cut a = image.cut b → a = b
  top : ∃ t, Top image d t
  released : ∀ r, d.listed r → ¬ Supplied image d r → d.whole r

theorem Faithful.grows {image : Image S R} {step : S → E → S} {init : S} {log : List E} {r : R}
    (correct : Faithful image step init log r) (e : E) : Faithful image step init (log ++ [e]) r := by
  refine ⟨?_, ?_⟩
  · rw [List.length_append]
    exact Nat.le_trans correct.1 (Nat.le_add_right _ _)
  · rw [List.take_append_of_le_length correct.1]
    exact correct.2

/-- A listed root the register supplies, no older than the newest published one, has all its files. -/
theorem Top.complete {image : Image S R} {d : Disk E R} {t r : R} (top : Top image d t)
    (single : ∀ a b, d.published a → d.published b → image.cut a = image.cut b → a = b)
    (listed : d.listed r) (supplied : Supplied image d r) (above : image.cut t ≤ image.cut r) :
    d.whole r := by
  rcases supplied with held | named | ⟨c, named, later⟩
  · exact top.pending r held listed above
  · have same : r = t := single r t named top.published (Nat.le_antisymm (top.newest r named) above)
    rw [same]
    exact top.whole
  · exact absurd (Nat.lt_of_lt_of_le later (Nat.le_trans (top.newest c named) above)) (Nat.lt_irrefl _)

theorem birth_inv (image : Image S R) (step : S → E → S) (init : S) (b : R)
    (origin : image.cut b = 0) (empty : image.state b = init) :
    Inv image step init (birth E b) := by
  refine ⟨?_, ?_, ⟨b, ⟨rfl, rfl, rfl, ?_, ?_, Nat.zero_le _⟩⟩, fun _ listed _ => listed⟩
  · intro r listed
    have same : r = b := listed
    rw [same]
    refine ⟨?_, ?_⟩
    · rw [origin]
      exact Nat.zero_le _
    · show image.state b = (([] : List E).take (image.cut b)).foldl step init
      rw [List.take_nil]
      exact empty
  · intro x y first second _
    have left : x = b := first
    have right : y = b := second
    exact left.trans right.symm
  · intro x named
    have same : x = b := named
    rw [same]
    exact Nat.le_refl _
  · intro _ no
    exact False.elim no

theorem step_inv {image : Image S R} {step : S → E → S} {init : S} {d d' : Disk E R}
    (inv : Inv image step init d) (one : Step True image step init d d') : Inv image step init d' := by
  obtain ⟨faithful, single, ⟨t, top⟩, released⟩ := inv
  cases one with
  | append e =>
    exact ⟨fun r listed => (faithful r listed).grows e, single,
      ⟨t, ⟨top.published, top.listed, top.whole, top.newest, top.pending, top.floor⟩⟩, released⟩
  | put r staged correct =>
    refine ⟨?_, single,
      ⟨t, ⟨top.published, Or.inl top.listed, Or.inl top.whole, top.newest, ?_, top.floor⟩⟩, ?_⟩
    · intro x listed
      rcases listed with old | new
      · exact faithful x old
      · rw [new]
        exact correct
    · intro x held listed above
      rcases listed with old | new
      · exact Or.inl (top.pending x held old above)
      · exact Or.inr new
    · intro x listed lost
      rcases listed with old | new
      · exact Or.inl (released x old lost)
      · exact Or.inr new
  | edit pending published single' kept newest =>
    obtain ⟨n, named, latest, source⟩ := newest
    obtain ⟨u, usable, reaches⟩ := kept t top.published
    have above : image.cut t ≤ image.cut n := Nat.le_trans reaches (latest u usable)
    have every : ∀ r, d.listed r → image.cut t ≤ image.cut r → d.whole r := by
      intro r stored higher
      by_cases supplied : Supplied image d r
      · exact top.complete single stored supplied higher
      · exact released r stored supplied
    have listed : d.listed n := by
      rcases source with old | new
      · have same : n = t := single n t old top.published (Nat.le_antisymm (top.newest n old) above)
        rw [same]
        exact top.listed
      · exact new.2
    refine ⟨faithful, single',
      ⟨n, ⟨named, listed, every n listed above, latest, ?_, Nat.le_trans top.floor above⟩⟩, ?_⟩
    · intro r _ stored higher
      exact every r stored (Nat.le_trans above higher)
    · intro r stored lost
      apply every r stored
      apply Nat.le_of_not_lt
      intro lower
      exact lost (Or.inr (Or.inr ⟨n, named, Nat.lt_of_lt_of_le lower above⟩))
  | damage names free unpublished objects_first =>
    refine ⟨faithful, single,
      ⟨t, ⟨top.published, top.listed, ⟨top.whole, fun named => unpublished t named top.published⟩, top.newest, ?_,
        top.floor⟩⟩, ?_⟩
    · intro x held listed above
      exact ⟨top.pending x held listed above, fun named => free x named held⟩
    · intro x listed lost
      exact ⟨released x listed lost, fun named => lost (objects_first trivial x named listed)⟩
  | remove r free unpublished =>
    refine ⟨fun x listed => faithful x listed.1, single,
      ⟨t, ⟨top.published, ⟨top.listed, ?_⟩, top.whole, top.newest, ?_, top.floor⟩⟩,
      fun x listed lost => released x listed.1 lost⟩
    · intro same
      exact unpublished (same ▸ top.published)
    · intro x held listed above
      exact top.pending x held listed.1 above
  | trim n c named below =>
    exact ⟨faithful, single, ⟨t, ⟨top.published, top.listed, top.whole, top.newest, top.pending,
      Nat.le_trans below (top.newest c named)⟩⟩, released⟩

theorem reach_inv {image : Image S R} {step : S → E → S} {init : S} {b : R} {d : Disk E R}
    (origin : image.cut b = 0) (empty : image.state b = init) (reach : Reach True image step init b d) :
    Inv image step init d := by
  induction reach with
  | born => exact birth_inv image step init b origin empty
  | write _ one before => exact step_inv before one

/-- The newest listed root the register supplies. -/
structure Base (image : Image S R) (d : Disk E R) (r : R) : Prop where
  listed : d.listed r
  supplied : Supplied image d r
  newest : ∀ x, d.listed x → Supplied image d x → image.cut x ≤ image.cut r

def recovered (image : Image S R) (step : S → E → S) (d : Disk E R) (r : R) : S :=
  (d.acked.drop (image.cut r)).foldl step (image.state r)

theorem greatest (P : Nat → Prop) (bound : Nat) (below : ∀ n, P n → n ≤ bound) (found : ∃ n, P n) :
    ∃ n, P n ∧ ∀ m, P m → m ≤ n := by
  induction bound with
  | zero =>
    obtain ⟨n, holds⟩ := found
    exact ⟨n, holds, fun m other => Nat.le_trans (below m other) (Nat.zero_le n)⟩
  | succ bound ih =>
    by_cases last : P (bound + 1)
    · exact ⟨bound + 1, last, below⟩
    · apply ih
      intro n holds
      have differs : n ≠ bound + 1 := by
        intro same
        rw [same] at holds
        exact last holds
      have limit := below n holds
      omega

theorem base_exists {image : Image S R} {step : S → E → S} {init : S} {d : Disk E R}
    (inv : Inv image step init d) : ∃ r, Base image d r := by
  obtain ⟨faithful, _, ⟨t, top⟩, _⟩ := inv
  have bounded : ∀ n, (∃ r, d.listed r ∧ Supplied image d r ∧ image.cut r = n) → n ≤ d.acked.length := by
    intro n ⟨r, listed, _, same⟩
    rw [← same]
    exact (faithful r listed).1
  obtain ⟨n, ⟨r, listed, supplied, same⟩, most⟩ :=
    greatest (fun n => ∃ r, d.listed r ∧ Supplied image d r ∧ image.cut r = n) d.acked.length bounded
      ⟨image.cut t, t, top.listed, Or.inr (Or.inl top.published), rfl⟩
  refine ⟨r, listed, supplied, ?_⟩
  intro x stored kept
  rw [same]
  exact most (image.cut x) ⟨x, stored, kept, rfl⟩

theorem recovers {image : Image S R} {step : S → E → S} {init : S} {d : Disk E R} {r : R}
    (inv : Inv image step init d) (base : Base image d r) :
    d.whole r ∧ d.floor ≤ image.cut r ∧ recovered image step d r = d.acked.foldl step init := by
  obtain ⟨faithful, single, ⟨t, top⟩, _⟩ := inv
  have above : image.cut t ≤ image.cut r := base.newest t top.listed (Or.inr (Or.inl top.published))
  refine ⟨top.complete single base.listed base.supplied above, Nat.le_trans top.floor above, ?_⟩
  unfold recovered
  rw [(faithful r base.listed).2, ← List.foldl_append, List.take_append_drop]

/-- At every crash point recovery finds a base, all its files are there, the log keeps every record above it, and
the replay is the fold of every acknowledged record. -/
theorem crash_anywhere {image : Image S R} {step : S → E → S} {init : S} {b : R} {d : Disk E R}
    (origin : image.cut b = 0) (empty : image.state b = init) (reach : Reach True image step init b d) :
    (∃ r, Base image d r) ∧ ∀ r, Base image d r →
      d.whole r ∧ d.floor ≤ image.cut r ∧ recovered image step d r = d.acked.foldl step init :=
  have inv := reach_inv origin empty reach
  ⟨base_exists inv, fun _ base => recovers inv base⟩

namespace Control

/-- `false` is the birth root and `true` a root at cut 1. The state counts records. -/
def image : Image Nat Bool := ⟨fun r => cond r 1 0, fun r => cond r 1 0⟩

def count (n : Nat) (_ : Unit) : Nat := n + 1

def acknowledged : Disk Unit Bool := { birth Unit false with acked := [] ++ [()] }

def staged : Disk Unit Bool :=
  { acknowledged with pending := fun x => x = true, published := fun x => x = false }

def stored : Disk Unit Bool :=
  { staged with listed := fun x => staged.listed x ∨ x = true, whole := fun x => staged.whole x ∨ x = true }

def released : Disk Unit Bool :=
  { stored with pending := fun _ => False, published := fun x => x = false }

def crashed : Disk Unit Bool := { released with whole := fun x => released.whole x ∧ ¬ x = true }

theorem birth_only (x : Bool) (named : x = false) : image.cut x ≤ image.cut false := by
  rw [named]
  exact Nat.le_refl _

theorem reached : Reach False image count 0 false crashed := by
  have one : Reach False image count 0 false acknowledged := .write .born (.append ())
  have two : Reach False image count 0 false staged := by
    refine .write one (.edit (fun x => x = true) (fun x => x = false) ?_ ?_ ?_)
    · exact fun _ _ first second _ => Eq.trans first (Eq.symm second)
    · exact fun r named => ⟨r, named, Nat.le_refl _⟩
    · exact ⟨false, rfl, birth_only, Or.inl rfl⟩
  have three : Reach False image count 0 false stored :=
    .write two (.put true rfl ⟨Nat.le_refl 1, rfl⟩)
  have four : Reach False image count 0 false released := by
    refine .write three (.edit (fun _ => False) (fun x => x = false) ?_ ?_ ?_)
    · exact fun _ _ first second _ => Eq.trans first (Eq.symm second)
    · exact fun r named => ⟨r, named, Nat.le_refl _⟩
    · exact ⟨false, rfl, birth_only, Or.inl rfl⟩
  refine .write four (.damage (fun x => x = true) (fun _ _ no => no) (fun r named published => ?_) (fun no => False.elim no))
  have first : r = true := named
  have second : r = false := published
  exact absurd (first.symm.trans second) (by decide)

/-- The newest listed root has lost a file. The birth root and the log hold everything. -/
theorem newest_listed_is_broken :
    Reach False image count 0 false crashed ∧ crashed.listed true ∧
      (∀ x, crashed.listed x → image.cut x ≤ image.cut true) ∧ ¬ crashed.whole true ∧
      Base image crashed false ∧ recovered image count crashed false = 1 := by
  refine ⟨reached, Or.inr rfl, ?_, fun whole => whole.2 rfl, ⟨Or.inl rfl, Or.inr (Or.inl rfl), ?_⟩, rfl⟩
  · intro x _
    cases x
    · exact Nat.zero_le 1
    · exact Nat.le_refl 1
  · intro x _ supplied
    rcases supplied with no | named | ⟨c, named, later⟩
    · exact False.elim no
    · exact birth_only x named
    · exact absurd (Nat.lt_of_lt_of_le later (birth_only c named)) (Nat.not_lt_zero _)

/-- A writer stages the released root again. -/
def restaged : Disk Unit Bool :=
  { crashed with pending := fun x => x = true, published := fun x => x = false }

/-- Files before the object: a crash after the root is staged again leaves a base that has lost a file. -/
theorem old_order_opens_no_database :
    Reach False image count 0 false restaged ∧ Base image restaged true ∧ ¬ restaged.whole true := by
  refine ⟨.write reached (.edit (fun x => x = true) (fun x => x = false) ?_ ?_ ?_),
    ⟨Or.inr rfl, Or.inl rfl, ?_⟩, fun whole => whole.2 rfl⟩
  · exact fun _ _ first second _ => Eq.trans first (Eq.symm second)
  · exact fun r named => ⟨r, named, Nat.le_refl _⟩
  · exact ⟨false, rfl, birth_only, Or.inl rfl⟩
  · intro x _ _
    cases x
    · exact Nat.zero_le 1
    · exact Nat.le_refl 1

end Control

end RTDB.System.Compose.CrashRecovery
