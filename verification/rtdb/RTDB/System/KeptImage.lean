import RTDB.Reclaim.ProbedReading
import RTDB.Reclaim.SharedReach
import RTDB.System.StandingImage

set_option autoImplicit false

/-!
# A stored image stays for as long as it is needed

`StandingImage` lets the key of a segment go on a checkpoint whose image is published and whole. Its premise
`Presents.runs` says that everything done to the disk afterwards is a step of `Compose.CrashRecovery`. This file derives
that from what RTDB's deletions carry. It works on files, because a collection deletes files and not images.

* `a_presented_image_stays`: a root was published. At every later instant some published root is listed, has every file
  that it names, reaches at least as far, and its state is the fold of the records below its cut.
* `a_needed_root_keeps_its_files`: any one root keeps each of its files while something needs it: the register, a hold
  outside the register, or its own listed object once the register has given it up.
* `runs_of_moves`: the field `runs` of `StandingImage.Presents`.

## What a deletion carries

| Here | Production |
| --- | --- |
| `Walked`, `Walks` | `rtdb_blob::Walked` and the walks of `erasure/src/passes`. A walk that meets an object it cannot follow is `Gapped`. That a whole walk returned every name of the root is read in the source. |
| `Licence.reading` | `rtdb_blob::Listing`: only a reader that took the last page makes one. That the provider names every entry that stood throughout is a premise. |
| `Licence.follows` | `ReadSince` in `RemovalDecision::Delete`, compared with the probe by `RetirementProbe::close_after` (Verus area `page_reach`). |
| `Licence.unmoved` | The comparison with the admission that the probe saw. A closed name admits no upload, so it still holds when the object goes. `revision` counts admissions, not the closing itself. |
| `Licence.writers` | `UnitStore::admit_object` before a root names a file that nothing protected. Read in the source. |
| `Licence.covers` | The lists that `decide_object_removal` takes: roots, births and claims, and `WithdrawnRoots`. |
| `a_shared_file_is_free` | `Reclaim.SharedReach`. The walk that crosses gaps gives its premise by `Unreached.of_gap`. |
| `Move.object` | The ranking of `rank_roots`, then the second reading of the register after the probe. |
| `Move.edit` | `RootRegister::edited` (Verus): the newest covered cut never falls. |
| `Move.trim` | `TrimCut::held` (Verus), from `RootRegister::select`. |
| `Move.put`, field `files` | The writer: each file is stored before the root object that names it. Read in the source. |

`KeptRecords` is no part of this. A root holds rows and no frame. That the frames of a trimmed segment stay in a pack is
`DroppedRecord.nothing_lost`, over the same delete.

## What is not here

* How long a root is held. `Reclaim.RootRetention` and `Reclaim.HoldAdmission` say which roots the ranking keeps.
* A disposal. The host gave up the database, so no `Move` describes it, and nothing is promised.
* A replacement by an erase. `names` is what the walk of a root reaches, and it is fixed here. An erase that puts a
  successor in the place of an original changes it.
* A loss of the bucket or of a key.

Lean was not run on this file.
-/

namespace RTDB.System.KeptImage

open Compose.CrashRecovery (Image Disk Step Supplied Faithful Reach reach_inv)
open StandingImage (Writes)
open _root_.RTDB.Reclaim.ProbedReading (Name Guarded Unnamed free_at_close)
open _root_.RTDB.Reclaim.SharedReach (Lineage Unreached Visits unreached_iff)

/-! ## Walks -/

section
variable {R F : Type}

/-- What a walk over the catalog of a root returns. -/
structure Walked (F : Type) where
  seen : F → Prop
  gapped : Prop

/-- `w` is a walk of `r`. A name that it did not see lies behind a gap. -/
def Walks (names : R → F → Prop) (r : R) (w : Walked F) : Prop := ∀ f, names r f → w.seen f ∨ w.gapped

/-- `r` was walked to the end, and the walk did not see `f`. -/
def Clears (names : R → F → Prop) (r : R) (f : F) : Prop :=
  ∃ w : Walked F, Walks names r w ∧ ¬ w.gapped ∧ ¬ w.seen f

theorem Clears.absent {names : R → F → Prop} {r : R} {f : F} (clear : Clears names r f) : ¬ names r f := by
  obtain ⟨w, walk, whole, unseen⟩ := clear
  exact fun named => (walk f named).elim unseen whole

/-- Control: a gapped walk that saw nothing clears nothing. The root names the file. -/
theorem a_gap_hides_a_file : ∃ (names : Unit → Unit → Prop) (w : Walked Unit),
    Walks names () w ∧ ¬ w.seen () ∧ names () () :=
  ⟨fun _ _ => True, ⟨fun _ => False, True⟩, fun _ _ => Or.inr trivial, fun seen => seen, trivial⟩

end

/-! ## The disk with its files -/

section
variable {E S R F : Type}

structure Moment (E R F : Type) where
  acked : List E
  floor : Nat
  pending : R → Prop
  published : R → Prop
  listed : R → Prop
  /-- Holds outside the register: a fork edge, a birth, a pin, a reader's lease. -/
  held : R → Prop
  stored : F → Prop

/-- The disk of `CrashRecovery`. `whole` holds of roots whose files are all stored. -/
def Moment.disk (m : Moment E R F) (whole : R → Prop) : Disk E R :=
  ⟨m.acked, m.floor, m.pending, m.published, m.listed, whole⟩

def Moment.supplied (image : Image S R) (m : Moment E R F) (r : R) : Prop :=
  m.pending r ∨ m.published r ∨ ∃ c, m.published c ∧ image.cut r < image.cut c

/-- Something still needs `r`. The last case is a root that its writer gave up: its files wait for its object. -/
def Moment.needs (image : Image S R) (m : Moment E R F) (r : R) : Prop :=
  m.pending r ∨ m.published r ∨ m.held r ∨ (m.listed r ∧ ¬ m.supplied image r)

def Needed (image : Image S R) (names : R → F → Prop) (m : Moment E R F) (f : F) : Prop :=
  ∃ r, names r f ∧ m.needs image r

/-! ## The licence of a deletion -/

/-- What a deletion at instant `n` holds against `protects`. -/
structure Licence (protects : Nat → Prop) (n : Nat) where
  name : Name
  writers : Guarded name
  covers : ∀ t, t ≤ n → protects t → name.held t
  probe : Nat
  since : Nat
  answered : Nat
  reading : Unnamed name since answered
  follows : probe < since
  ordered : answered ≤ n
  unmoved : name.revision n = name.revision probe

theorem Licence.free {protects : Nat → Prop} {n : Nat} (licence : Licence protects n) : ¬ protects n :=
  fun taken => free_at_close licence.writers licence.reading licence.follows licence.ordered licence.unmoved
    (licence.covers n (Nat.le_refl n) taken)

/-- A licence can be had: a name that nobody ever protected. -/
def Licence.unused : Licence (fun _ => False) 1 where
  name := ⟨fun _ => False, fun _ => 0⟩
  writers := ⟨fun _ _ _ => Nat.le_refl 0, fun _ _ _ _ held => False.elim held⟩
  covers := fun _ _ taken => taken
  probe := 0
  since := 1
  answered := 1
  reading := ⟨1, Nat.le_refl 1, Nat.le_refl 1, fun held => held⟩
  follows := Nat.zero_lt_one
  ordered := Nat.le_refl 1
  unmoved := rfl

/-- Whole walks of every root that is needed at an instant show that the file is not. -/
theorem walks_free {image : Image S R} {names : R → F → Prop} {m : Moment E R F} {f : F}
    (clear : ∀ r, m.needs image r → Clears names r f) : ¬ Needed image names m f := by
  rintro ⟨r, named, need⟩
  exact (clear r need).absent named

/-- A file that databases share. The walk began at `origin`, and `member` is another database that it reached. The
current roots of `member` come from the walk of the lineage, and the roots that it gave up from their own walks. -/
theorem a_shared_file_is_free {image : Image S Nat} {names : Nat → Nat → Prop} {m : Moment E Nat Nat} {l : Lineage}
    {f origin member : Nat} (clear : Unreached l .any f origin) (shared : Visits l f origin member)
    (known : ∀ r, names r f → l.rootObjects r f = true)
    (projected : ∀ r, m.pending r ∨ m.published r ∨ m.held r → r ∈ l.memberRoots member)
    (withdrawn : ∀ r, m.listed r → ¬ m.supplied image r → Clears names r f) : ¬ Needed image names m f := by
  rintro ⟨r, named, need⟩
  have current : ¬ (m.pending r ∨ m.published r ∨ m.held r) := by
    intro live
    have released := (unreached_iff.mp clear).1 member shared r (projected r live)
    rw [known r named] at released
    cases released
  rcases need with staged | there | kept | ⟨listed, lost⟩
  · exact current (Or.inl staged)
  · exact current (Or.inr (Or.inl there))
  · exact current (Or.inr (Or.inr kept))
  · exact (withdrawn r listed lost).absent named

/-! ## The moves -/

/-- What happens to the disk from instant `n` to the next. A deletion has a licence. -/
inductive Move (image : Image S R) (step : S → E → S) (init : S) (names : R → F → Prop) (trace : Nat → Moment E R F)
    (n : Nat) : Prop
  | rest (next : trace (n + 1) = trace n)
  | append (e : E) (next : trace (n + 1) = { trace n with acked := (trace n).acked ++ [e] })
  | upload (f : F) (next : trace (n + 1) = { trace n with stored := fun g => (trace n).stored g ∨ g = f })
  | put (r : R) (staged : (trace n).pending r) (files : ∀ f, names r f → (trace n).stored f)
      (correct : Faithful image step init (trace n).acked r)
      (next : trace (n + 1) = { trace n with listed := fun x => (trace n).listed x ∨ x = r })
  | edit (pending published : R → Prop)
      (single : ∀ a b, published a → published b → image.cut a = image.cut b → a = b)
      (kept : ∀ r, (trace n).published r → ∃ t, published t ∧ image.cut r ≤ image.cut t)
      (newest : ∃ t, published t ∧ (∀ x, published x → image.cut x ≤ image.cut t) ∧
        ((trace n).published t ∨ ((trace n).pending t ∧ (trace n).listed t)))
      (next : trace (n + 1) = { trace n with pending := pending, published := published })
  | hold (held : R → Prop) (next : trace (n + 1) = { trace n with held := held })
  | trim (k : Nat) (c : R) (named : (trace n).published c) (below : k ≤ image.cut c)
      (next : trace (n + 1) = { trace n with floor := k })
  | file (f : F) (licence : Licence (fun t => Needed image names (trace t) f) n)
      (next : trace (n + 1) = { trace n with stored := fun g => (trace n).stored g ∧ g ≠ f })
  | object (r : R) (licence : Licence (fun t => (trace t).pending r ∨ (trace t).published r) n)
      (next : trace (n + 1) = { trace n with listed := fun x => (trace n).listed x ∧ x ≠ r })

/-- Each root of `whole` has all its files. -/
def Sound (names : R → F → Prop) (m : Moment E R F) (whole : R → Prop) : Prop :=
  ∀ r, whole r → ∀ f, names r f → m.stored f

variable {image : Image S R} {step : S → E → S} {init : S} {names : R → F → Prop} {trace : Nat → Moment E R F}

/-- Each move is nothing or one step of `CrashRecovery`. The deletion of a file is its `damage`, on the roots that name
the file. The deletion of a root object is its `remove`. -/
theorem Move.writes {n : Nat} (move : Move image step init names trace n) {whole : R → Prop}
    (sound : Sound names (trace n) whole) :
    ∃ after, Sound names (trace (n + 1)) after ∧
      Writes image step init ((trace n).disk whole) ((trace (n + 1)).disk after) := by
  cases move with
  | rest next =>
    rw [next]
    exact ⟨whole, sound, .refl⟩
  | append e next =>
    rw [next]
    exact ⟨whole, sound, .next .refl (Step.append e)⟩
  | upload f next =>
    rw [next]
    exact ⟨whole, fun r full g named => Or.inl (sound r full g named), .refl⟩
  | put r staged files correct next =>
    rw [next]
    refine ⟨fun x => whole x ∨ x = r, ?_, .next .refl (Step.put r staged correct)⟩
    intro x full g named
    rcases full with old | new
    · exact sound x old g named
    · rw [new] at named
      exact files g named
  | edit pending published single kept newest next =>
    rw [next]
    exact ⟨whole, sound, .next .refl (Step.edit pending published single kept newest)⟩
  | hold held next =>
    rw [next]
    exact ⟨whole, sound, .refl⟩
  | trim k c named below next =>
    rw [next]
    exact ⟨whole, sound, .next .refl (Step.trim k c named below)⟩
  | file f licence next =>
    have free : ¬ Needed image names (trace n) f := licence.free
    rw [next]
    refine ⟨fun x => whole x ∧ ¬ names x f, ?_, .next .refl (Step.damage (fun r => names r f) ?_ ?_ ?_)⟩
    · intro x full g named
      exact ⟨sound x full.1 g named, fun same => full.2 (same ▸ named)⟩
    · exact fun r named staged => free ⟨r, named, Or.inl staged⟩
    · exact fun r named there => free ⟨r, named, Or.inr (Or.inl there)⟩
    · exact fun _ r named listed => Classical.byContradiction fun lost =>
        free ⟨r, named, Or.inr (Or.inr (Or.inr ⟨listed, lost⟩))⟩
  | object r licence next =>
    have free : ¬ ((trace n).pending r ∨ (trace n).published r) := licence.free
    rw [next]
    exact ⟨whole, sound, .next .refl
      (Step.remove r (fun staged => free (Or.inl staged)) (fun there => free (Or.inr there)))⟩

/-- A move takes no file of a root that something needs. -/
theorem Move.keeps {n : Nat} (move : Move image step init names trace n) {r : R} (need : (trace n).needs image r)
    {g : F} (named : names r g) (there : (trace n).stored g) : (trace (n + 1)).stored g := by
  cases move with
  | upload f next =>
    rw [next]
    exact Or.inl there
  | file f licence next =>
    have free : ¬ Needed image names (trace n) f := licence.free
    rw [next]
    exact ⟨there, fun same => free ⟨r, same ▸ named, need⟩⟩
  | rest next => rw [next]; exact there
  | append e next => rw [next]; exact there
  | put x staged files correct next => rw [next]; exact there
  | edit pending published single kept newest next => rw [next]; exact there
  | hold held next => rw [next]; exact there
  | trim k c basis below next => rw [next]; exact there
  | object x licence next => rw [next]; exact there

/-! ## What stays -/

theorem writes_trans {a b d : Disk E R} (first : Writes image step init a b) (second : Writes image step init b d) :
    Writes image step init a d := by
  induction second with
  | refl => exact first
  | next _ one ih => exact .next ih one

/-- The run of the moves up to `m`, as a run of `CrashRecovery`. -/
theorem runs_of_moves {start : R → Prop} (sound : Sound names (trace 0) start) :
    ∀ m, (∀ i, i < m → Move image step init names trace i) →
      ∃ whole : Nat → R → Prop, whole 0 = start ∧ (∀ i, i ≤ m → Sound names (trace i) (whole i)) ∧
        ∀ i j, i ≤ j → j ≤ m →
          Writes image step init ((trace i).disk (whole i)) ((trace j).disk (whole j)) := by
  intro m
  induction m with
  | zero =>
    intro _
    refine ⟨fun _ => start, rfl, ?_, ?_⟩
    · intro i low
      have same : i = 0 := by omega
      rw [same]
      exact sound
    · intro i j order low
      have last : j = 0 := by omega
      have first : i = 0 := by omega
      rw [last, first]
      exact .refl
  | succ m ih =>
    intro moves
    obtain ⟨whole, origin, full, runs⟩ := ih fun i low => moves i (Nat.lt_succ_of_lt low)
    obtain ⟨after, held, one⟩ := (moves m (Nat.lt_succ_self m)).writes (full m (Nat.le_refl m))
    have old : ∀ i, i ≤ m → (if i = m + 1 then after else whole i) = whole i := by
      intro i low
      have other : ¬ i = m + 1 := by omega
      exact ite_eq_right other
    have new : (if m + 1 = m + 1 then after else whole (m + 1)) = after := ite_eq_left rfl
    refine ⟨fun i => if i = m + 1 then after else whole i, ?_, ?_, ?_⟩
    · exact (old 0 (Nat.zero_le m)).trans origin
    · intro i low
      show Sound names (trace i) (if i = m + 1 then after else whole i)
      by_cases last : i = m + 1
      · rw [last, new]
        exact held
      · rw [old i (by omega)]
        exact full i (by omega)
    · intro i j order low
      show Writes image step init ((trace i).disk (if i = m + 1 then after else whole i))
        ((trace j).disk (if j = m + 1 then after else whole j))
      by_cases last : j = m + 1
      · by_cases first : i = m + 1
        · rw [last, first]
          exact .refl
        · rw [last, new, old i (by omega)]
          exact writes_trans (runs i m (by omega) (Nat.le_refl m)) one
      · rw [old j (by omega), old i (by omega)]
        exact runs i j order (by omega)

theorem reach_on {b : R} {a d : Disk E R} (reach : Reach True image step init b a)
    (run : Writes image step init a d) : Reach True image step init b d := by
  induction run with
  | refl => exact reach
  | next _ one ih => exact .write ih one

/-- **A presented image stays.** The root `r` was published at instant `a`, and every deletion had its licence. At every
later instant `m` a published root is listed, has each file that it names, reaches at least as far as `r`, and decodes to
the fold of the records below its cut. No record above that cut was trimmed. -/
theorem a_presented_image_stays {birthRoot : R} (first : image.cut birthRoot = 0)
    (empty : image.state birthRoot = init) {start : R → Prop} (sound : Sound names (trace 0) start)
    (born : Reach True image step init birthRoot ((trace 0).disk start)) {a m : Nat} (later : a ≤ m)
    (moves : ∀ i, i < m → Move image step init names trace i) {r : R} (there : (trace a).published r) :
    ∃ t, (trace m).published t ∧ (trace m).listed t ∧ image.cut r ≤ image.cut t ∧
      (∀ f, names t f → (trace m).stored f) ∧ (trace m).floor ≤ image.cut t ∧
      Faithful image step init (trace m).acked t := by
  obtain ⟨whole, origin, full, runs⟩ := runs_of_moves sound m moves
  have opened : Reach True image step init birthRoot ((trace 0).disk (whole 0)) := by
    rw [origin]
    exact born
  have inv := reach_inv first empty (reach_on opened (runs 0 m (Nat.zero_le m) (Nat.le_refl m)))
  obtain ⟨t, top⟩ := inv.top
  obtain ⟨u, named, high⟩ := (runs a m later (Nat.le_refl m)).published there
  exact ⟨t, top.published, top.listed, Nat.le_trans high (top.newest u named), full m (Nat.le_refl m) t top.whole,
    top.floor, inv.faithful t top.listed⟩

/-- **A root keeps its files while it is needed.** The premise asks for the need at every instant before `m`. A root that
was let go once can have lost a file, and a hold taken again brings none back. -/
theorem a_needed_root_keeps_its_files {a : Nat} {r : R} {f : F} (named : names r f) (there : (trace a).stored f) :
    ∀ m, a ≤ m → (∀ i, a ≤ i → i < m → Move image step init names trace i ∧ (trace i).needs image r) →
      (trace m).stored f := by
  intro m later
  induction later with
  | refl => exact fun _ => there
  | @step k low ih =>
    intro moves
    obtain ⟨move, need⟩ := moves k low (Nat.lt_succ_self k)
    exact move.keeps need named (ih fun i above below => moves i above (Nat.lt_succ_of_lt below))

end

/-! ## Control -/

/-- One published root that names one file. -/
def standing : Moment Unit Unit Unit :=
  ⟨[], 0, fun _ => False, fun _ => True, fun _ => True, fun _ => False, fun _ => True⟩

/-- A licence for that file does not exist at any instant. Without one, the deletion leaves a published root whose file
is gone. -/
theorem an_unlicensed_deletion_breaks_the_root (image : Image Unit Unit) :
    (∀ n, Licence (fun _ => Needed image (fun _ _ => True) standing ()) n → False) ∧
      let after : Moment Unit Unit Unit := { standing with stored := fun g => standing.stored g ∧ g ≠ () }
      after.published () ∧ ¬ after.stored () :=
  ⟨fun _ licence => licence.free ⟨(), trivial, Or.inr (Or.inl trivial)⟩, trivial,
    fun kept => (show True ∧ () ≠ () from kept).2 rfl⟩

#print axioms Move.writes
#print axioms a_shared_file_is_free
#print axioms runs_of_moves
#print axioms a_presented_image_stays
#print axioms a_needed_root_keeps_its_files

end RTDB.System.KeptImage
