import RTDB.Algebra.Join
import RTDB.System.CommitStep
import RTDB.System.PresentedImage
import RTDB.System.RecoveredState

set_option autoImplicit false

/-!
# What a head opened from a checkpoint remembers

A writer that starts after a crash opens a root and folds the records after it. A client then sends the same
key again. If the opened head has lost the receipt, and does not know that the key expired, the key is
decided twice. `opened_head_remembers` says that this does not happen: the head shows each decision of the
log, or its bound reached the horizon of the key. That is `CommitStep.Remembers`, the premise under which
`commit_step` answers a retry. `retry_after_opening` puts the two together.

Three facts are joined.

* The image is the fold of the records that its checkpoint names. `PresentedImage.Folded` holds the
  comparison that the fold made, and `Inv.verified_agree` compares the checkpoint with the installed log.
* A fold drops a receipt only at a record that publishes a merge, and that merge was planned at a root whose
  bound had reached the key. The head that folds the record has at least that bound (`PlannedAt`).
* A root may omit a receipt that the fold shows only if the bound of the root itself reached the key
  (`Trims`).

`recovered_head_remembers` goes through `RecoveredState.recovered_state` instead. The state of a recovery is
the fold of the whole history from the birth image, so only the birth and the merges have to be looked at, and
nothing is assumed of the image that was opened. `RecoveredState.folded` gives the `Folded` of the first route
with no premise about the image below. The first route is still needed for a root that omits a receipt that was
due: `recovered_state` takes the state of a root to be exactly the fold (`Made`), and `Trims` does not.

`of_run` gives the same property for the head of a writer that never stopped, from `DecidedOnce.Run.sound`.
The theorems here do not assume that the log was judged. Replay does not repeat the lookup of a decision, so
nothing about an opened head can rest on it.

## The premises, and where production keeps them

| Premise | Source |
| --- | --- |
| `PlannedAt` | `CompactionJob::retry_floor` is the bound of the published root that the job was planned over (`maintenance/src/job.rs`), and `ledger::retain_unexpired` drops by it. A published root is an earlier point of the same log, and `keeping_witness_of` never lowers a bound. `Grants::of_receipts` lets no mask, marker or purge omit a receipt. |
| `Trims` | A root pairs the head's registers, frozen at the cut, with the catalog. No merge is published between a cut and its root: `publication_order` and `open_for_checkpoint` refuse with `cut_in_progress`, and `RootBasis::matches` requires the same catalog. So the catalog holds no drop that was planned above the bound of the cut. |
| `take` | The bound that a frame carries is widened once, by the writer, and stored. Replay folds the stored value, so the clock policy of the host that opens the root does not matter. |
| `inherits` | An empty database has decided nothing. A fork, a loss successor and an import copy their parent's receipts up to the birth, with the parent's bound. A filtered fork copies no receipt, so it has this only for its own records: see `a_filtered_child_decides_again`. |

Replay checks the history horizon of a published merge (`compaction_horizon`). It does not check the retry
bound, because the record does not carry it. So `PlannedAt` rests on the planner alone.

A receipt that an erase redacted, or that a restore undid, still occupies its slot, and `shows` counts it. A
receipt covers all of valid time and its slot is written once, so a merge always keeps it as a current row,
and it is never moved to the cold archive, which a head lookup does not read.

## A turn that lapsed

A dedicated turn lets its holder commit before others for a while. A writer records `Lapsed` for each stored
turn that ended before it cuts a root (`record_lapsed_turns`, `writer/src/pipeline/turns.rs`), so a root holds
only turns that were live at its cut. `Turns.late_commit_refused` says what follows: a turn that had ended by
the cut is refused by every head opened from that root, whatever its clock says. A clock at or past the lapse
refuses it as `Expired`, and an earlier one as `InvalidTicket` (`Book::admit`).

A turn that ended after the cut can still be in the root. A writer opened from it refuses the turn once its own
clock reaches the lapse. If that clock is behind the one of the writer before it, it can admit a commit that the
earlier writer refused as expired (`Turns.a_clock_behind_admits`). This does not decide a key twice. A turn
gives only an order among attempts, and the commit makes the same lookup as every other one.

Lean was not run on this file. The link area `witnessed_floor` ties `raise` and `Covers` to `HeadWitness`. None ties `take`,
`PlannedAt` or `Trims` to the Rust code.
-/

namespace RTDB.System.OpenedHead

open _root_.Logkeeper.Ideal
open RTDB.Core.DecidedOnce (Reached Covers)
open CommitStep (Remembers Looked Answer Judged Answered OneIn)
open PresentedImage (Folded)

/-- What a head knows of the decided slots: the position it stands at, the positions whose receipt it shows,
and the keeper bound that it folded. -/
structure Head where
  position : Nat
  shows : Nat → Prop
  floor : Option Int

/-- Folding a bound keeps the larger one (`HeadWitness`). -/
def raise : Option Int → Option Int → Option Int
  | none, b => b
  | some a, none => some a
  | some a, some b => some (max a b)

theorem raise_covers (held folded : Option Int) : Covers (raise held folded) held := by
  intro h was
  subst was
  cases folded with
  | none => exact ⟨h, rfl, Int.le_refl h⟩
  | some b => exact ⟨max h b, rfl, Int.le_max_left h b⟩

/-- A floor that folds bounds is a value that only rises, so `RTDB.Algebra.order_is_irrelevant` holds of it. -/
theorem raise_is_lawful : RTDB.Algebra.Joins Covers raise where
  refl _ h was := ⟨h, was, Int.le_refl h⟩
  through a b c above below h was := by
    obtain ⟨n, at_b, low⟩ := below h was
    obtain ⟨m, at_a, high⟩ := above n at_b
    exact ⟨m, at_a, Int.le_trans low high⟩
  left := raise_covers
  right a b h was := by
    subst was
    cases a with
    | none => exact ⟨h, rfl, Int.le_refl h⟩
    | some x => exact ⟨max x h, rfl, Int.le_max_right x h⟩
  least a b high above_a above_b := by
    cases a with
    | none => exact above_b
    | some x =>
      cases b with
      | none => exact above_a
      | some y =>
        intro h was
        obtain ⟨n, at_n, x_low⟩ := above_a x rfl
        obtain ⟨m, at_m, y_low⟩ := above_b y rfl
        have same : n = m := Option.some.inj (at_n.symm.trans at_m)
        have top : max x y = h := Option.some.inj was
        exact ⟨n, at_n, by omega⟩

variable {W R D X A Y : Type} {H : ChainHash D R} {d0 : D}

theorem span_length (f : Nat → R) : ∀ (n start : Nat), (RecoveredState.span f start n).length = n
  | 0, _ => rfl
  | n + 1, start => congrArg (· + 1) (span_length f n (start + 1))

section
variable (decides : R → Option A) (asked : A → Y) (horizon : Y → Option Int)
  (witnessed : R → Option Int) (drops : R → Nat → Prop)

/-- One record: a decision adds its receipt, a published merge takes its rows out, and a bound is folded. -/
def take (h : Head) (r : R) : Head where
  position := h.position + 1
  shows := fun p => (p = h.position + 1 ∧ (decides r).isSome = true) ∨ (h.shows p ∧ ¬ drops r p)
  floor := raise h.floor (witnessed r)

/-- The head remembers the decisions of `f` up to where it stands. -/
def Knows (f : Nat → R) (h : Head) : Prop :=
  Remembers decides asked horizon f h.position h.shows h.floor

/-- A receipt that the record `r` drops was due at some bound that the head already covers: the bound of the
root at which the merge was planned. -/
def PlannedAt (f : Nat → R) (h : Head) (r : R) : Prop :=
  ∀ p a, 0 < p → p ≤ h.position → decides (f p) = some a → drops r p →
    ∃ planned, Reached (horizon (asked a)) planned ∧ Covers h.floor planned

/-- `PlannedAt` at each record of a fold. -/
def PlannedAlong (f : Nat → R) : Head → List R → Prop
  | _, [] => True
  | h, r :: rest => PlannedAt decides asked horizon drops f h r ∧
      PlannedAlong f (take decides witnessed drops h r) rest

/-- The root `kept` that was written for the head `made`. -/
structure Trims (f : Nat → R) (made kept : Head) : Prop where
  position : kept.position = made.position
  covers : Covers kept.floor made.floor
  due : ∀ p a, 0 < p → p ≤ made.position → decides (f p) = some a → made.shows p →
    kept.shows p ∨ Reached (horizon (asked a)) kept.floor

/-- The head `opened` was read from the root of `c`. Its fold started from `parent`. -/
structure Opened (H : ChainHash D R) (d0 : D) (c : Checkpoint D R) (base : D) (parent opened : Head)
    (seen : List R) where
  made : Head
  folded : Folded H d0 (take decides witnessed drops) c parent.position base parent made seen
  inherits : Knows decides asked horizon c.root parent
  planned : PlannedAlong decides asked horizon witnessed drops c.root parent seen
  kept : Trims decides asked horizon c.root made opened

end

section
variable {decides : R → Option A} {asked : A → Y} {horizon : Y → Option Int}
  {witnessed : R → Option Int} {drops : R → Nat → Prop}

theorem Knows.record {f : Nat → R} {h : Head} {r : R} (knows : Knows decides asked horizon f h)
    (here : f (h.position + 1) = r) (planned : PlannedAt decides asked horizon drops f h r) :
    Knows decides asked horizon f (OpenedHead.take decides witnessed drops h r) := by
  intro i a pos within there
  have within : i ≤ h.position + 1 := within
  show ((i = h.position + 1 ∧ (decides r).isSome = true) ∨ (h.shows i ∧ ¬ drops r i)) ∨
    Reached (horizon (asked a)) (raise h.floor (witnessed r))
  by_cases new : i = h.position + 1
  · subst new
    rw [here] at there
    exact .inl (.inl ⟨rfl, by simp [there]⟩)
  · have old : i ≤ h.position := by omega
    have more := raise_covers h.floor (witnessed r)
    rcases knows i a pos old there with shown | reached
    · by_cases gone : drops r i
      · obtain ⟨planned, due, held⟩ := planned i a pos old there gone
        exact .inr ((due.mono held).mono more)
      · exact .inl (.inr ⟨shown, gone⟩)
    · exact .inr (reached.mono more)

/-- A fold keeps what its first head remembered, and adds the decisions that it folds. -/
theorem Knows.fold {f : Nat → R} : ∀ (later : List R) (h : Head), Knows decides asked horizon f h →
    (∀ i r, later[i]? = some r → f (h.position + i + 1) = r) →
    PlannedAlong decides asked horizon witnessed drops f h later →
    Knows decides asked horizon f (later.foldl (OpenedHead.take decides witnessed drops) h) ∧
      (later.foldl (OpenedHead.take decides witnessed drops) h).position = h.position + later.length
  | [], _, knows, _, _ => ⟨knows, rfl⟩
  | r :: rest, h, knows, holds, planned => by
    have first : f (h.position + 1) = r := holds 0 r (by simp)
    have more := Knows.fold rest (OpenedHead.take decides witnessed drops h r)
      (knows.record first planned.1) (by
        intro i x there
        have next := holds (i + 1) x (by simpa using there)
        show f (h.position + 1 + i + 1) = x
        rw [show h.position + 1 + i + 1 = h.position + (i + 1) + 1 by omega]
        exact next) planned.2
    refine ⟨more.1, ?_⟩
    rw [List.foldl_cons, more.2, List.length_cons]
    show h.position + 1 + rest.length = h.position + (rest.length + 1)
    omega

theorem Knows.trims {f : Nat → R} {made kept : Head} (knows : Knows decides asked horizon f made)
    (trims : Trims decides asked horizon f made kept) : Knows decides asked horizon f kept := by
  intro i a pos within there
  rw [trims.position] at within
  rcases knows i a pos within there with shown | reached
  · exact trims.due i a pos within there shown
  · exact .inr (reached.mono trims.covers)

/-- What a head remembers depends only on the records below it. -/
theorem Knows.agrees {f g : Nat → R} {h : Head} (same : Agree f g h.position)
    (knows : Knows decides asked horizon f h) : Knows decides asked horizon g h := by
  intro i a pos within there
  rw [← same i pos within] at there
  exact knows i a pos within there

/-- The head of a writer that decided its log itself. -/
theorem of_run {s : RTDB.Core.DecidedOnce.State Y} (run : RTDB.Core.DecidedOnce.Run horizon s) {f : Nat → R}
    {n : Nat} (reads : ∀ i, 0 < i → i ≤ n → s.decided i = (decides (f i)).map asked) :
    Knows decides asked horizon f ⟨n, s.present, s.floor⟩ := by
  intro i a pos within there
  have slot : s.decided i = some (asked a) := by
    rw [reads i pos within, there]
    rfl
  exact run.sound.kept i (asked a) slot

/-- An empty log is remembered by every head. -/
theorem of_empty (f : Nat → R) (shows : Nat → Prop) (floor : Option Int) :
    Knows decides asked horizon f ⟨0, shows, floor⟩ := by
  intro i _ pos within _
  exact absurd pos (Nat.not_lt_of_le within)

/-- A head just opened remembers the records of its image. -/
theorem Opened.knows {c : Checkpoint D R} {base : D} {parent opened : Head} {seen : List R}
    (o : Opened decides asked horizon witnessed drops H d0 c base parent opened seen) :
    Knows decides asked horizon c.root opened ∧ opened.position = c.through := by
  obtain ⟨knows, position⟩ := Knows.fold seen parent o.inherits o.folded.above o.planned
  have made : o.made = seen.foldl (OpenedHead.take decides witnessed drops) parent := o.folded.consumed.fold
  have ends : parent.position + seen.length = c.through := o.folded.consumed.position
  rw [← made] at knows position
  exact ⟨knows.trims o.kept, o.kept.position.trans (position.trans ends)⟩

/-- **An opened head remembers.** The current writer opened the root of a verified checkpoint and folded the
records `later`, up to the end of its log. -/
theorem opened_head_remembers (hash : ChainInjective H) {s : Sys Nat W R X} (reach : Reachable H d0 s)
    {T : Nat} (hot : s.head = .hot T) {c : Checkpoint D R} (verified : c.Verified H d0 s) {base : D}
    {parent opened : Head} {seen later : List R}
    (o : Opened decides asked horizon witnessed drops H d0 c base parent opened seen)
    (tail : ∀ i r, later[i]? = some r → s.log T (c.through + i + 1) = r)
    (planned : PlannedAlong decides asked horizon witnessed drops (s.log T) opened later)
    (whole : c.through + later.length = s.wlen T) :
    Remembers decides asked horizon (s.log T) (s.wlen T)
      (later.foldl (OpenedHead.take decides witnessed drops) opened).shows
      (later.foldl (OpenedHead.take decides witnessed drops) opened).floor := by
  obtain ⟨image, stands⟩ := o.knows
  have same : Agree c.root (s.log T) c.through := by
    intro p pos within
    have agreed := (reachable_inv hash reach).verified_agree hash verified p pos within
    unfold history at agreed
    rw [hot] at agreed
    exact agreed
  rw [← stands] at same tail whole
  obtain ⟨knows, position⟩ := Knows.fold later opened (image.agrees same) tail planned
  unfold Knows at knows
  rw [position, whole] at knows
  exact knows

/-- **A retry after a crash.** The slot of a durable decision is asked again of an opened head. The answer is
the position of that decision, or that the key expired. It is not decided again. -/
theorem retry_after_opening (hash : ChainInjective H) {s : Sys Nat W R X} (reach : Reachable H d0 s)
    {T : Nat} (hot : s.head = .hot T) {c : Checkpoint D R} (verified : c.Verified H d0 s) {base : D}
    {parent opened : Head} {seen later : List R}
    (o : Opened decides asked horizon witnessed drops H d0 c base parent opened seen)
    (tail : ∀ i r, later[i]? = some r → s.log T (c.through + i + 1) = r)
    (planned : PlannedAlong decides asked horizon witnessed drops (s.log T) opened later)
    (whole : c.through + later.length = s.wlen T)
    {p : Nat} {r : R} (answered : Answered decides asked horizon s p r) {a : A} (decided : decides r = some a)
    {answer : Answer}
    (looked : Looked decides asked horizon (s.log T) (s.wlen T) (asked a)
      (later.foldl (OpenedHead.take decides witnessed drops) opened).shows
      (later.foldl (OpenedHead.take decides witnessed drops) opened).floor answer) :
    answer = .expired ∨ answer = .row p :=
  answered.retry a decided T hot _ _ answer
    (opened_head_remembers hash reach hot verified o tail planned whole) looked

/-- **A recovered head remembers.** `recovered_state` gives `done`. The birth remembers what it inherited, and
each merge of the history was planned at a bound that its head covers. -/
theorem recovered_head_remembers {K : Type} (hash : ChainInjective H) {s : Sys Nat W R X}
    (reach : Reachable H d0 s) {T : Nat} (hot : s.head = .hot T)
    (unused : ∀ g, s.gen T = some g → s.wlen T + 1 = g.base) {origin : Nat}
    {image : Compose.CrashRecovery.Image Head K} {birth : Head} {disk : Compose.CrashRecovery.Disk R K} {root : K}
    {later : List R}
    (done : RecoveredState.Recovered s origin image (OpenedHead.take decides witnessed drops) birth disk root
      later)
    (born : birth.position = origin) (old : origin ≤ s.frontier)
    (inherits : Knows decides asked horizon (history s) birth)
    (planned : PlannedAlong decides asked horizon witnessed drops (history s) birth
      (RecoveredState.span (history s) origin (s.frontier - origin))) :
    Remembers decides asked horizon (s.log T) (s.wlen T)
      (later.foldl (OpenedHead.take decides witnessed drops) (image.state root)).shows
      (later.foldl (OpenedHead.take decides witnessed drops) (image.state root)).floor := by
  have ok := (reachable_inv hash reach).head_ok
  unfold HeadOk at ok
  rw [hot] at ok
  obtain ⟨-, -, ⟨g, gen, base⟩, -⟩ := ok
  have start := unused g gen
  obtain ⟨knows, position⟩ := Knows.fold
    (RecoveredState.span (history s) origin (s.frontier - origin)) birth inherits (by
      intro i r there
      obtain ⟨low, _⟩ := List.getElem?_eq_some_iff.mp there
      rw [span_length] at low
      rw [RecoveredState.span_holds (history s) (s.frontier - origin) origin i low] at there
      rw [born]
      exact Option.some.inj there) planned
  rw [← done.state] at knows position
  rw [span_length, born] at position
  have own : Agree (history s) (s.log T)
      (later.foldl (OpenedHead.take decides witnessed drops) (image.state root)).position := by
    intro p _ _
    unfold history
    rw [hot]
  have all := knows.agrees own
  unfold Knows at all
  rw [position, show origin + (s.frontier - origin) = s.wlen T by omega] at all
  exact all

/-- **A retry after any crash**, asked of the head that the recovery left. -/
theorem retry_after_recovery {s : Sys Nat W R X} {T : Nat} (hot : s.head = .hot T) {recovered : Head}
    (remembers : Remembers decides asked horizon (s.log T) (s.wlen T) recovered.shows recovered.floor)
    {p : Nat} {r : R} (answered : Answered decides asked horizon s p r) {a : A} (decided : decides r = some a)
    {answer : Answer}
    (looked : Looked decides asked horizon (s.log T) (s.wlen T) (asked a) recovered.shows recovered.floor
      answer) : answer = .expired ∨ answer = .row p :=
  answered.retry a decided T hot _ _ answer remembers looked

/-- What the opened writer decides next is judged, so `CommitStep.Judges` goes on past the crash. -/
theorem decides_after_opening (hash : ChainInjective H) {s : Sys Nat W R X} (reach : Reachable H d0 s)
    {T : Nat} (hot : s.head = .hot T) {c : Checkpoint D R} (verified : c.Verified H d0 s) {base : D}
    {parent opened : Head} {seen later : List R}
    (o : Opened decides asked horizon witnessed drops H d0 c base parent opened seen)
    (tail : ∀ i r, later[i]? = some r → s.log T (c.through + i + 1) = r)
    (planned : PlannedAlong decides asked horizon witnessed drops (s.log T) opened later)
    (whole : c.through + later.length = s.wlen T) {k : Y}
    (looked : Looked decides asked horizon (s.log T) (s.wlen T) k
      (later.foldl (OpenedHead.take decides witnessed drops) opened).shows
      (later.foldl (OpenedHead.take decides witnessed drops) opened).floor .fresh) :
    Judged decides asked horizon (s.log T) (s.wlen T) k :=
  ⟨_, _, opened_head_remembers hash reach hot verified o tail planned whole, looked⟩

end

/-! ## A turn that lapsed -/

namespace Turns

/-- The dedicated turns that a head stores: the lapse of each, by its sequence. -/
abbrev Stored := Nat → Option Int

/-- `Book::admit` for a ticket: its lapse is ahead, and the book holds the turn. -/
def Admits (stored : Stored) (now : Int) (sequence : Nat) (lapse : Int) : Prop :=
  now < lapse ∧ stored sequence = some lapse

/-- No turn of the root had ended when it was cut (`record_lapsed_turns`). -/
def Swept (root : Stored) (cut : Int) : Prop :=
  ∀ sequence lapse, root sequence = some lapse → cut < lapse

/-- Records after the root end turns, or reserve new ones above the position `high` of the root. -/
def Follows (high : Nat) (root later : Stored) : Prop :=
  ∀ sequence lapse, sequence ≤ high → later sequence = some lapse → root sequence = some lapse

theorem expired_refused {stored : Stored} {now lapse : Int} {sequence : Nat} (ended : lapse ≤ now) :
    ¬ Admits stored now sequence lapse :=
  fun admitted => absurd admitted.1 (Int.not_lt.mpr ended)

/-- **A late commit is refused after a recovery too.** The turn had ended when the root was cut. No clock `now`
of a writer opened from that root admits it. -/
theorem late_commit_refused {root later : Stored} {cut now lapse : Int} {high sequence : Nat}
    (swept : Swept root cut) (follows : Follows high root later) (below : sequence ≤ high)
    (ended : lapse ≤ cut) : ¬ Admits later now sequence lapse :=
  fun admitted => absurd (swept sequence lapse (follows sequence lapse below admitted.2))
    (Int.not_lt.mpr ended)

/-- `Swept` is needed. The root still holds a turn that ended at 5. The writer before it refused the turn at 5,
and one opened from the root, whose clock says 4, admits it. -/
theorem a_clock_behind_admits :
    ∃ root : Stored, ¬ Admits root 5 1 5 ∧ Admits root 4 1 5 ∧ ¬ Swept root 5 := by
  refine ⟨fun _ => some 5, expired_refused (Int.le_refl 5), ⟨by decide, rfl⟩, fun swept => ?_⟩
  exact absurd (swept 1 5 rfl) (by decide)

end Turns

/-! ## The premises are needed -/

namespace Control

/-- The key expires at 5. -/
def expires : Unit → Option Int := fun _ => some 5

/-- `Trims` is needed. The head dropped the receipt when its bound was 5, and remembers the slot by that
bound. A root that pairs the catalog after the drop with a bound from before it stands at the same position,
and a head opened from it decides the slot again. -/
theorem a_root_without_its_bound_decides_twice :
    ∃ made opened : Head,
      Knows (id : Option Unit → Option Unit) id expires (fun _ => some ()) made ∧
      opened.position = made.position ∧ opened.shows = made.shows ∧
      Looked (id : Option Unit → Option Unit) id expires (fun _ => some ()) 1 () opened.shows opened.floor
        .fresh := by
  refine ⟨⟨1, fun _ => False, some 5⟩, ⟨1, fun _ => False, some 4⟩, ?_, rfl, rfl, .fresh ?_ ?_⟩
  · intro _ _ _ _ _
    exact .inr ⟨5, 5, rfl, rfl, Int.le_refl 5⟩
  · rintro ⟨h, lo, due, bound, reached⟩
    have due : some (5 : Int) = some h := due
    cases due
    cases bound
    exact absurd reached (by decide)
  · intro _ _ _ _ _ shown
    exact False.elim shown

/-- `inherits` is needed. A filtered fork starts with its parent's bound but none of its receipts. A key that
the parent decided, and that has not expired, is fresh in the child. Production means this: the child is
another database, and a client key is bound to the birth of the database that it names. -/
theorem a_filtered_child_decides_again :
    ∃ child : Head,
      child.position = 1 ∧ child.floor = some 4 ∧
      ¬ Knows (id : Option Unit → Option Unit) id expires (fun _ => some ()) child ∧
      Looked (id : Option Unit → Option Unit) id expires (fun _ => some ()) 1 () child.shows child.floor
        .fresh := by
  have live : ¬ Reached (expires ()) (some 4) := by
    rintro ⟨h, lo, due, bound, reached⟩
    have due : some (5 : Int) = some h := due
    cases due
    cases bound
    exact absurd reached (by decide)
  refine ⟨⟨1, fun _ => False, some 4⟩, rfl, rfl, ?_, .fresh live ?_⟩
  · intro knows
    rcases knows 1 () (by decide) (Nat.le_refl 1) rfl with shown | reached
    · exact shown
    · exact live reached
  · intro _ _ _ _ _ shown
    exact False.elim shown

end Control

#print axioms opened_head_remembers
#print axioms retry_after_opening
#print axioms decides_after_opening
#print axioms recovered_head_remembers
#print axioms retry_after_recovery
#print axioms Turns.late_commit_refused
#print axioms Turns.a_clock_behind_admits
#print axioms Control.a_root_without_its_bound_decides_twice
#print axioms Control.a_filtered_child_decides_again

end RTDB.System.OpenedHead
