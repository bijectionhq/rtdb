import RTDB.Read.DatedFile

set_option autoImplicit false

/-!
# RTDB.Read.FileReach

A read that leaves files unread answers as a read of all of them.

The events of a table are the rows of its live files and of its live index, as
the caps and the erasures leave them. At a valid time and a cut
an entity shows the greatest event that covers both (`Current`). A read opens
some of the files and resolves what they hold.

`answer_kept` is the whole reason: a read that opens every file holding a current
event shows the same events as a read of all files. Each reader then owes one
fact, that it opens such a file:

* `point_reads_the_row`: a point read, a range read or a count at the head skips a
  file by its date and by its IID bounds (`seek.rs` `files_at`, `reader.rs`
  `visit_source_rows`). Verus `file_choice::kept` gives `opens`: it keeps each
  file that holds a version the read needs.
* `scan_reads_the_row`: a scan also drops a page that holds no match and nothing as
  new as a match (`select_pages`).
* `index_reads_the_row`: an index read takes its candidates from each file's
  section and resolves each candidate as a point read does.

A history asks for more: every version, not the ones that show. `a_history_reads_every_version` gives it for a reader that
skips by IID alone (`reader.rs` `Reader::history`), and `a_dated_file_holds_a_version` shows why it must not skip by date.

`Described` is what a file records of its rows. The bounds come from the page
builder, and a merge computes the date from the versions it sees
(`DatedFile.partial_history_bounds`). A cap makes the date say nothing, so a
capped file is never skipped by it.

`a_match_from_a_past_page_is_stale` is the history that an earlier `select_pages`
got wrong.

Levels and archived manifests need no case of their own: a level is not a field
of `File`, and a cold run is a `File` whose date its manifest records. The test of
a cold run (`standing.rs` `may_stand`) skips no run that passes `PassesDate`.
-/

namespace RTDB.Read.FileReach

open RTDB.Read.DatedFile

/-- The rank of an event among those of its entity: the position of its commit, then its ordinal in that commit. One commit
may write an entity more than once. `event_order.rs` `precedence` puts the system time first, and along a served history the
times and the positions rise together (`StampedHistory.monotone`). -/
structure Rank where
  position : Nat
  ordinal : Nat
  deriving DecidableEq

namespace Rank

instance : LT Rank := ⟨fun a b => a.position < b.position ∨ (a.position = b.position ∧ a.ordinal < b.ordinal)⟩
instance : LE Rank := ⟨fun a b => a.position < b.position ∨ (a.position = b.position ∧ a.ordinal ≤ b.ordinal)⟩

theorem lt_def {a b : Rank} :
    a < b ↔ a.position < b.position ∨ (a.position = b.position ∧ a.ordinal < b.ordinal) := Iff.rfl

theorem le_def {a b : Rank} :
    a ≤ b ↔ a.position < b.position ∨ (a.position = b.position ∧ a.ordinal ≤ b.ordinal) := Iff.rfl

instance (a b : Rank) : Decidable (a < b) :=
  inferInstanceAs (Decidable (a.position < b.position ∨ (a.position = b.position ∧ a.ordinal < b.ordinal)))

instance (a b : Rank) : Decidable (a ≤ b) :=
  inferInstanceAs (Decidable (a.position < b.position ∨ (a.position = b.position ∧ a.ordinal ≤ b.ordinal)))

theorem le_of_eq {a b : Rank} (same : a = b) : a ≤ b := by
  subst same
  exact Or.inr ⟨rfl, Nat.le_refl _⟩

theorem not_lt {a b : Rank} : ¬ a < b ↔ b ≤ a := by
  rw [lt_def, le_def]
  omega

theorem le_of_not_lt {a b : Rank} (no : ¬ a < b) : b ≤ a := not_lt.mp no

theorem not_le_of_lt {a b : Rank} (less : a < b) : ¬ b ≤ a := fun le => not_lt.mpr le less

theorem le_of_lt {a b : Rank} (less : a < b) : a ≤ b := by
  rw [lt_def] at less
  rw [le_def]
  omega

theorem lt_asymm {a b : Rank} (less : a < b) : ¬ b < a := not_lt.mpr (le_of_lt less)

theorem le_trans {a b c : Rank} (first : a ≤ b) (second : b ≤ c) : a ≤ c := by
  rw [le_def] at first second ⊢
  omega

theorem lt_of_le_of_lt {a b c : Rank} (first : a ≤ b) (second : b < c) : a < c := by
  rw [le_def] at first
  rw [lt_def] at second ⊢
  omega

theorem lt_of_lt_of_le {a b c : Rank} (first : a < b) (second : b ≤ c) : a < c := by
  rw [lt_def] at first ⊢
  rw [le_def] at second
  omega

end Rank

/-- One stored version, deletion or redaction. `order` is its rank among the events of its entity. -/
structure Event where
  iid : Nat
  lo : Int
  hi : Int
  start : Int
  order : Rank
  deriving DecidableEq

def Event.Covers (e : Event) (valid cut : Int) : Prop :=
  e.lo ≤ valid ∧ valid < e.hi ∧ e.start ≤ cut

/-- The event an entity shows. A put is the row, and a deletion says there is none. -/
def Current (events : List Event) (e : Event) (valid cut : Int) : Prop :=
  e ∈ events ∧ e.Covers valid cut ∧
    ∀ o ∈ events, o.iid = e.iid → o.Covers valid cut → o.order ≤ e.order

theorem greatest {events : List Event} (p : Event → Prop) {e : Event} (member : e ∈ events) (holds : p e) :
    ∃ t ∈ events, p t ∧ ∀ o ∈ events, p o → o.order ≤ t.order := by
  induction events generalizing e with
  | nil => cases member
  | cons first rest ih =>
    by_cases found : ∃ o ∈ rest, p o
    · obtain ⟨o, om, op⟩ := found
      obtain ⟨t, tm, tp, most⟩ := ih om op
      by_cases better : p first ∧ t.order < first.order
      · refine ⟨first, List.mem_cons_self .., better.1, ?_⟩
        intro x xm xp
        rcases List.mem_cons.mp xm with same | later
        · exact Rank.le_of_eq (congrArg Event.order same)
        · exact Rank.le_trans (most x later xp) (Rank.le_of_lt better.2)
      · refine ⟨t, List.mem_cons_of_mem _ tm, tp, ?_⟩
        intro x xm xp
        rcases List.mem_cons.mp xm with same | later
        · subst same
          exact Rank.le_of_not_lt (fun lt => better ⟨xp, lt⟩)
        · exact most x later xp
    · have here : p first := by
        rcases List.mem_cons.mp member with same | later
        · rw [← same]
          exact holds
        · exact absurd ⟨e, later, holds⟩ found
      refine ⟨first, List.mem_cons_self .., here, ?_⟩
      intro x xm xp
      rcases List.mem_cons.mp xm with same | later
      · exact Rank.le_of_eq (congrArg Event.order same)
      · exact absurd ⟨x, later, xp⟩ found

/-- Every covered entity shows some event, at least as great as any that covers it. -/
theorem shows_some {events : List Event} {e : Event} {valid cut : Int} (member : e ∈ events)
    (covers : e.Covers valid cut) : ∃ t, Current events t valid cut ∧ t.iid = e.iid ∧ e.order ≤ t.order := by
  obtain ⟨t, tm, tp, most⟩ :=
    greatest (fun x => x.iid = e.iid ∧ x.Covers valid cut) member ⟨rfl, covers⟩
  exact ⟨t, ⟨tm, tp.2, fun o om same oc => most o om ⟨same.trans tp.1, oc⟩⟩, tp.1, most e member ⟨rfl, covers⟩⟩

/-- **A read that opens every file holding a current event answers as a read of all files.** -/
theorem answer_kept {events opened : List Event} {valid cut : Int}
    (sub : ∀ e ∈ opened, e ∈ events)
    (reach : ∀ e, Current events e valid cut → e ∈ opened) (e : Event) :
    Current opened e valid cut ↔ Current events e valid cut := by
  constructor
  · intro ⟨member, covers, top⟩
    refine ⟨sub e member, covers, ?_⟩
    intro o om same oc
    obtain ⟨t, now, tiid, most⟩ := shows_some om oc
    exact Rank.le_trans most (top t (reach t now) (tiid.trans same) now.2.1)
  · intro now
    exact ⟨reach e now, now.2.1, fun o om => now.2.2 o (sub o om)⟩

/-- What a file or a page records. `date` is none where it has no date. -/
structure File where
  rows : List Event
  capped : Bool
  date : Option Int
  validFrom : Int
  validTo : Int
  startFrom : Int
  startTo : Int
  iidLo : Nat
  iidHi : Nat

def rowsOf (files : List File) : List Event := files.flatMap (fun f => f.rows)

theorem mem_rowsOf {files : List File} {e : Event} : e ∈ rowsOf files ↔ ∃ f ∈ files, e ∈ f.rows :=
  List.mem_flatMap

/-- The start times of the events that close `e` at a valid time. -/
def closers (events : List Event) (e : Event) (valid : Int) : List Int :=
  (events.filter (fun o =>
    decide (o.iid = e.iid ∧ o.lo ≤ valid ∧ valid < o.hi ∧ e.order < o.order))).map (fun o => o.start)

theorem mem_closers {events : List Event} {e : Event} {valid t : Int} : t ∈ closers events e valid ↔
    ∃ o, (o ∈ events ∧ o.iid = e.iid ∧ o.lo ≤ valid ∧ valid < o.hi ∧ e.order < o.order) ∧ o.start = t := by
  simp only [closers, List.mem_map, List.mem_filter, decide_eq_true_eq]

theorem closers_mono {few many : List Event} {e : Event} {valid : Int} (sub : ∀ x ∈ few, x ∈ many) :
    ∀ t ∈ closers few e valid, t ∈ closers many e valid := by
  intro t closes
  obtain ⟨o, ⟨member, rest⟩, start⟩ := mem_closers.mp closes
  exact mem_closers.mpr ⟨o, ⟨sub o member, rest⟩, start⟩

/-- What the records of a file say of its rows. `top` is past every cut. The date bounds the last instant at which each
row can be current, unless a cap hides versions. -/
structure Described (events : List Event) (top : Int) (f : File) : Prop where
  iids : ∀ e ∈ f.rows, f.iidLo ≤ e.iid ∧ e.iid ≤ f.iidHi
  valid : ∀ e ∈ f.rows, f.validFrom ≤ e.lo ∧ e.hi ≤ f.validTo
  starts : ∀ e ∈ f.rows, f.startFrom ≤ e.start ∧ e.start ≤ f.startTo
  dated : f.capped = false → ∀ d, f.date = some d → ∀ e ∈ f.rows, ∀ v, e.lo ≤ v → v < e.hi →
    min (v + 1) (closing top (closers events e v)) ≤ d

/-- Records still describe their rows when the history grows: a new event only closes a row earlier. -/
theorem Described.more {few many : List Event} {top : Int} {f : File} (sub : ∀ x ∈ few, x ∈ many)
    (described : Described few top f) : Described many top f where
  iids := described.iids
  valid := described.valid
  starts := described.starts
  dated := fun plain d dated e member v lo hi => by
    have bound := described.dated plain d dated e member v lo hi
    have earlier := closing_mono (top := top) (closers_mono (e := e) (valid := v) sub)
    omega

theorem lt_closing {top cut : Int} (times : List Int) (before : cut < top) (each : ∀ t ∈ times, cut < t) :
    cut < closing top times := by
  induction times with
  | nil => exact before
  | cons t rest ih =>
    have first := each t (List.mem_cons_self ..)
    have later := ih (fun x member => each x (List.mem_cons_of_mem _ member))
    simp only [closing]
    omega

theorem current_is_open {events : List Event} {e : Event} {valid cut top : Int} (before : cut < top)
    (now : Current events e valid cut) : cut < closing top (closers events e valid) := by
  refine lt_closing _ before ?_
  intro t member
  obtain ⟨o, picked, starts⟩ := List.mem_map.mp member
  obtain ⟨om, held⟩ := List.mem_filter.mp picked
  have facts : o.iid = e.iid ∧ o.lo ≤ valid ∧ valid < o.hi ∧ e.order < o.order := of_decide_eq_true held
  have later : cut < o.start := by
    apply Classical.byContradiction
    intro no
    exact absurd (now.2.2 o om facts.1 ⟨facts.2.1, facts.2.2.1, Int.not_lt.mp no⟩)
      (Rank.not_le_of_lt facts.2.2.2)
  exact starts ▸ later

/-- The date test. A cap makes the date unknown (`CatalogTrie::may_hold_at`, `CatalogTrie::bounding_recency`). -/
def PassesDate (f : File) (floor : Int) : Prop :=
  f.capped = true ∨ ∀ d, f.date = some d → floor < d

theorem current_passes_date {events : List Event} {top floor valid cut : Int} {f : File} {e : Event}
    (described : Described events top f) (member : e ∈ f.rows) (now : Current events e valid cut)
    (before : cut < top) (fromValid : floor ≤ valid) (fromCut : floor ≤ cut) : PassesDate f floor := by
  cases capped : f.capped with
  | true => exact Or.inl capped
  | false =>
    refine Or.inr (fun d dated => ?_)
    have bound := described.dated capped d dated e member valid now.2.1.1 now.2.1.2.1
    have opened := current_is_open before now
    omega

/-- What `files_at` and the IID tests of `visit_source_rows` ask of a file. -/
def PointOpens (f : File) (floor : Int) (iid : Nat) : Prop :=
  PassesDate f floor ∧ f.iidLo ≤ iid ∧ iid ≤ f.iidHi

theorem rows_sub {files opened : List File} (sub : ∀ f ∈ opened, f ∈ files) :
    ∀ x ∈ rowsOf opened, x ∈ rowsOf files := by
  intro x member
  obtain ⟨f, fm, held⟩ := mem_rowsOf.mp member
  exact mem_rowsOf.mpr ⟨f, sub f fm, held⟩

/-- **Point reads, range reads and counts.** Whatever its date, cap or level, the file of a current event is opened, and
the read shows an event exactly if the table does. A reader may skip a file that holds no row of the entity. Its IID filter
finds such files, and never denies one that holds a row (Verus `packed_bits`, `mark_entry`). -/
theorem point_reads_the_row {files opened : List File} {top floor valid cut : Int} {iid : Nat}
    (described : ∀ f ∈ files, Described (rowsOf files) top f)
    (sub : ∀ f ∈ opened, f ∈ files)
    (opens : ∀ f ∈ files, (∃ e ∈ f.rows, e.iid = iid) → PointOpens f floor iid → f ∈ opened)
    (before : cut < top) (fromValid : floor ≤ valid) (fromCut : floor ≤ cut)
    {e : Event} (asked : e.iid = iid) :
    Current (rowsOf opened) e valid cut ↔ Current (rowsOf files) e valid cut := by
  have smaller := rows_sub sub
  have reach : ∀ t, Current (rowsOf files) t valid cut → t.iid = iid → t ∈ rowsOf opened := by
    intro t now same
    obtain ⟨f, fm, held⟩ := mem_rowsOf.mp now.1
    have bounds := (described f fm).iids t held
    rw [same] at bounds
    exact mem_rowsOf.mpr ⟨f, opens f fm ⟨t, held, same⟩
      ⟨current_passes_date (described f fm) held now before fromValid fromCut, bounds⟩, held⟩
  constructor
  · intro ⟨member, covers, most⟩
    refine ⟨smaller e member, covers, ?_⟩
    intro o om same oc
    obtain ⟨t, now, tiid, above⟩ := shows_some om oc
    exact Rank.le_trans above
      (most t (reach t now (tiid.trans (same.trans asked))) (tiid.trans same) now.2.1)
  · intro now
    exact ⟨reach e now asked, now.2.1, fun o om => now.2.2 o (smaller o om)⟩

/-- **Histories.** A reader that skips a file, a branch or a page only where no wanted IID lies between its bounds has every
stored version of every wanted entity. -/
theorem a_history_reads_every_version {files opened : List File} {wanted : Nat → Prop}
    (bounds : ∀ f ∈ files, ∀ e ∈ f.rows, f.iidLo ≤ e.iid ∧ e.iid ≤ f.iidHi)
    (sub : ∀ f ∈ opened, f ∈ files)
    (opens : ∀ f ∈ files, (∃ iid, wanted iid ∧ f.iidLo ≤ iid ∧ iid ≤ f.iidHi) → f ∈ opened)
    {e : Event} (asked : wanted e.iid) : e ∈ rowsOf opened ↔ e ∈ rowsOf files := by
  constructor
  · exact rows_sub sub e
  · intro member
    obtain ⟨f, fm, held⟩ := mem_rowsOf.mp member
    exact mem_rowsOf.mpr ⟨f, opens f fm ⟨e.iid, asked, bounds f fm e held⟩, held⟩

/-- A file of one version that was replaced at 20. -/
def pastFile : File := ⟨[⟨1, 0, 1000, 10, ⟨1, 0⟩⟩], false, some 20, 0, 1000, 10, 10, 1, 1⟩

/-- Control: from 30 on the version of `pastFile` shows nowhere, so a point read skips the file. A history that did so would
lose the version. -/
theorem a_dated_file_holds_a_version :
    ¬ PassesDate pastFile 30 ∧ (⟨1, 0, 1000, 10, ⟨1, 0⟩⟩ : Event) ∈ rowsOf [pastFile] := by
  refine ⟨?_, mem_rowsOf.mpr ⟨pastFile, List.mem_singleton.mpr rfl, List.mem_singleton.mpr rfl⟩⟩
  intro passes
  rcases passes with capped | dated
  · have no : false = true := capped
    cases no
  · have past : (30 : Int) < 20 := dated 20 rfl
    exact absurd past (by decide)

/-- The temporal test of a page in a scan of valid times `[lo, hi)` and system times `[since, till)`. The Rust spec
`meets` of `reach_step.rs` has the same body. -/
def meets (validFrom validTo startFrom date lo hi since till : Int) : Prop :=
  validFrom < hi ∧ lo < validTo ∧ startFrom < till ∧ (lo < date ∨ since < date)

def Shows (f : File) (lo hi since till : Int) : Prop :=
  f.capped = true ∨
    (f.validFrom < hi ∧ lo < f.validTo ∧ f.startFrom < till ∧ ∀ d, f.date = some d → lo < d ∨ since < d)

/-- A page without a date ends never. The code gives it the last time there is. -/
theorem shows_meets {f : File} {lo hi since till date : Int} (plain : f.capped = false)
    (ends : f.date = some date ∨ f.date = none ∧ lo < date) :
    Shows f lo hi since till ↔ meets f.validFrom f.validTo f.startFrom date lo hi since till := by
  unfold Shows meets
  rw [plain]
  constructor
  · rintro (capped | ⟨low, high, start, dated⟩)
    · cases capped
    · refine ⟨low, high, start, ?_⟩
      rcases ends with known | ⟨_, past⟩
      · exact dated date known
      · exact Or.inl past
  · rintro ⟨low, high, start, dated⟩
    refine Or.inr ⟨low, high, start, fun d known => ?_⟩
    rcases ends with same | ⟨none_, _⟩
    · rw [same] at known
      exact Option.some.inj known ▸ dated
    · rw [none_] at known
      cases known

theorem current_shows {events : List Event} {top lo hi since till valid cut : Int} {f : File} {e : Event}
    (described : Described events top f) (member : e ∈ f.rows) (now : Current events e valid cut)
    (before : cut < top) (valids : lo ≤ valid ∧ valid < hi) (cuts : since ≤ cut ∧ cut < till) :
    Shows f lo hi since till := by
  cases capped : f.capped with
  | true => exact Or.inl capped
  | false =>
    have opened := current_is_open before now
    have spans := described.valid e member
    have starts := (described.starts e member).1
    have reached := now.2.1.1
    have within := now.2.1.2.1
    have begun := now.2.1.2.2
    refine Or.inr ⟨by omega, by omega, by omega, fun d dated => ?_⟩
    have bound := described.dated capped d dated e member valid now.2.1.1 now.2.1.2.1
    omega

/-- **Scans.** `content` says that a page may hold a match. A page that shows something is read if it may hold a match, if
it holds an event as new as the oldest of a matching page, or if the scan reads a page that shows nothing (`stale`). Then
each event the filter `wanted` accepts is shown exactly if the table shows it. -/
theorem scan_reads_the_row {files opened : List File} {top lo hi since till valid cut : Int}
    {content : File → Prop} {wanted : Event → Prop} {stale : Prop}
    (described : ∀ f ∈ files, Described (rowsOf files) top f)
    (sub : ∀ f ∈ opened, f ∈ files)
    (sound : ∀ f ∈ files, ∀ e ∈ f.rows, wanted e → content f)
    (opens : ∀ f ∈ files, Shows f lo hi since till →
      (content f ∨ stale ∨
        ∃ m ∈ files, Shows m lo hi since till ∧ content m ∧ m.startFrom ≤ f.startTo) → f ∈ opened)
    (fresh : ¬ stale → ∀ f ∈ opened, Shows f lo hi since till ∨ till ≤ f.startFrom)
    (ordered : ∀ a ∈ rowsOf files, ∀ b ∈ rowsOf files, a.iid = b.iid → a.start < b.start → a.order < b.order)
    (before : cut < top) (valids : lo ≤ valid ∧ valid < hi) (cuts : since ≤ cut ∧ cut < till)
    {e : Event} (want : wanted e) :
    Current (rowsOf opened) e valid cut ↔ Current (rowsOf files) e valid cut := by
  have smaller := rows_sub sub
  constructor
  · intro ⟨member, covers, most⟩
    refine ⟨smaller e member, covers, ?_⟩
    intro o om same oc
    obtain ⟨t, now, tiid, above⟩ := shows_some om oc
    obtain ⟨f, fm, held⟩ := mem_rowsOf.mp now.1
    obtain ⟨m, mm, inside⟩ := mem_rowsOf.mp member
    have shown := current_shows (described f fm) held now before valids cuts
    by_cases older : t.start < e.start
    · -- An older event is a lesser one, so nothing above `e` was left out.
      exact Rank.le_trans above (Rank.le_of_lt (ordered t now.1 e (smaller e member) (tiid.trans same) older))
    · have newer : e.start ≤ t.start := Int.not_lt.mp older
      have starts := ((described m (sub m mm)).starts e inside).1
      have ends := ((described f fm).starts t held).2
      have covered : e.start ≤ cut := covers.2.2
      have read : f ∈ opened := by
        by_cases old : stale
        · exact opens f fm shown (Or.inr (Or.inl old))
        · rcases fresh old m mm with showing | later
          · have reaches : m.startFrom ≤ f.startTo := Int.le_trans starts (Int.le_trans newer ends)
            exact opens f fm shown
              (Or.inr (Or.inr ⟨m, sub m mm, showing, sound m (sub m mm) e inside want, reaches⟩))
          · have ended := cuts.2
            exact False.elim (by omega)
      exact Rank.le_trans above
        (most t (mem_rowsOf.mpr ⟨f, read, held⟩) (tiid.trans same) now.2.1)
  · intro now
    obtain ⟨f, fm, held⟩ := mem_rowsOf.mp now.1
    have shown := current_shows (described f fm) held now before valids cuts
    exact ⟨mem_rowsOf.mpr ⟨f, opens f fm shown (Or.inl (sound f fm e held want)), held⟩, now.2.1,
      fun o om => now.2.2 o (smaller o om)⟩

/-- Temporal selection needs bounds on every candidate and permission to use them. -/
def CanPrune (bypass complete : Bool) : Prop :=
  bypass = false ∧ complete = true

/-- Bypass or incomplete metadata keeps the entire IID selection, including its order. -/
theorem unpruned_candidates {P : Type} (eligible selected : List P) (bypass complete : Bool)
    (keep : bypass = true ∨ complete = false) [Decidable (CanPrune bypass complete)] :
    (if CanPrune bypass complete then selected else eligible) = eligible := by
  apply ite_eq_right
  rintro ⟨enabled, bounded⟩
  rcases keep with h | h <;> simp_all

/-- The decision `reach_step::may_supersede` takes for a page that shows a version but may hold no match: read it when
the scan is stale or when its newest version (`newest`) is as new as the oldest matching page (`oldest`). The Rust
spec `supersedes` of `reach_step.rs` has the same body (link `link_supersedes`). -/
def Supersedes (newest oldest : Int) (stale : Bool) : Prop :=
  stale = true ∨ oldest ≤ newest

/-- **Page pruning.** `select_pages` reads a page that shows something when it may hold a match (`content`) and
otherwise as `Supersedes` decides, against `oldest`, the least start of the matching pages it read
(`least`). Every page `scan_reads_the_row` needs is then read: a pruned page holds no match and supersedes none. -/
theorem pruned_page_holds_no_match_and_supersedes_none {files opened : List File} {lo hi since till oldest : Int}
    {content : File → Prop} {stale : Bool}
    (least : ∀ m ∈ files, Shows m lo hi since till → content m → oldest ≤ m.startFrom)
    (decides : ∀ f ∈ files, Shows f lo hi since till → (content f ∨ Supersedes f.startTo oldest stale) → f ∈ opened) :
    ∀ f ∈ files, Shows f lo hi since till →
      (content f ∨ stale = true ∨ ∃ m ∈ files, Shows m lo hi since till ∧ content m ∧ m.startFrom ≤ f.startTo) →
        f ∈ opened := by
  intro f fm shown need
  apply decides f fm shown
  rcases need with matching | old | ⟨m, mm, showing, matched, reaches⟩
  · exact Or.inl matching
  · exact Or.inr (Or.inl old)
  · exact Or.inr (Or.inr (Int.le_trans (least m mm showing matched) reaches))

/-- **Scans through `select_pages`.** A scan that reads pages by `select_pages`' decisions shows each wanted event
exactly when the table does. -/
theorem select_pages_reads_the_row {files opened : List File} {top lo hi since till valid cut oldest : Int}
    {content : File → Prop} {wanted : Event → Prop} {stale : Bool}
    (described : ∀ f ∈ files, Described (rowsOf files) top f)
    (sub : ∀ f ∈ opened, f ∈ files)
    (sound : ∀ f ∈ files, ∀ e ∈ f.rows, wanted e → content f)
    (least : ∀ m ∈ files, Shows m lo hi since till → content m → oldest ≤ m.startFrom)
    (decides : ∀ f ∈ files, Shows f lo hi since till → (content f ∨ Supersedes f.startTo oldest stale) → f ∈ opened)
    (fresh : ¬ stale = true → ∀ f ∈ opened, Shows f lo hi since till ∨ till ≤ f.startFrom)
    (ordered : ∀ a ∈ rowsOf files, ∀ b ∈ rowsOf files, a.iid = b.iid → a.start < b.start → a.order < b.order)
    (before : cut < top) (valids : lo ≤ valid ∧ valid < hi) (cuts : since ≤ cut ∧ cut < till)
    {e : Event} (want : wanted e) :
    Current (rowsOf opened) e valid cut ↔ Current (rowsOf files) e valid cut :=
  scan_reads_the_row described sub sound (pruned_page_holds_no_match_and_supersedes_none least decides) fresh ordered
    before valids cuts want

/-- **Index reads.** Every file holding a match nominates its entity, through its section or by its rows. Each nominated
entity is then resolved as a point read resolves it, so the index read shows the matches the table shows. -/
theorem index_reads_the_row {files : List File} {opened : Nat → List File} {nominated : Nat → Prop}
    {wanted : Event → Prop} {top floor valid cut : Int}
    (described : ∀ f ∈ files, Described (rowsOf files) top f)
    (sub : ∀ iid, ∀ f ∈ opened iid, f ∈ files)
    (opens : ∀ iid, ∀ f ∈ files, (∃ e ∈ f.rows, e.iid = iid) → PointOpens f floor iid → f ∈ opened iid)
    (nominates : ∀ f ∈ files, ∀ e ∈ f.rows, wanted e → nominated e.iid)
    (before : cut < top) (fromValid : floor ≤ valid) (fromCut : floor ≤ cut) (e : Event) :
    (nominated e.iid ∧ Current (rowsOf (opened e.iid)) e valid cut ∧ wanted e) ↔
      (Current (rowsOf files) e valid cut ∧ wanted e) := by
  have same : Current (rowsOf (opened e.iid)) e valid cut ↔ Current (rowsOf files) e valid cut :=
    point_reads_the_row described (sub e.iid) (opens e.iid) before fromValid fromCut rfl
  constructor
  · intro ⟨_, shown, want⟩
    exact ⟨same.mp shown, want⟩
  · intro ⟨shown, want⟩
    obtain ⟨f, fm, held⟩ := mem_rowsOf.mp shown.1
    exact ⟨nominates f fm e held want, same.mpr shown, want⟩

/-- A match, the event that superseded it, and the only other match, of another entity. -/
def oldMatch : Event := ⟨1, 0, 1000, 10, ⟨1, 0⟩⟩
def newerEvent : Event := ⟨1, 0, 1000, 20, ⟨2, 0⟩⟩
def otherMatch : Event := ⟨2, 0, 1000, 60, ⟨1, 0⟩⟩

/-- The page of `newerEvent` ends at 50, before the only other match starts at 60, so a scan that ignores `stale` drops it.
The page of `oldMatch` is past its date. Read all the same, it shows at 100 a match that the table does not show. -/
theorem a_match_from_a_past_page_is_stale :
    Current [oldMatch, otherMatch] oldMatch 100 100 ∧
      ¬ Current [oldMatch, newerEvent, otherMatch] oldMatch 100 100 := by
  constructor
  · refine ⟨List.mem_cons_self .., ⟨by decide, by decide, by decide⟩, ?_⟩
    intro o om same _
    rcases List.mem_cons.mp om with first | rest
    · exact Rank.le_of_eq (congrArg Event.order first)
    · rcases List.mem_cons.mp rest with second | nothing
      · rw [second] at same
        exact absurd same (by decide)
      · cases nothing
  · intro now
    have above := now.2.2 newerEvent (List.mem_cons_of_mem _ (List.mem_cons_self ..)) rfl
      ⟨by decide, by decide, by decide⟩
    exact absurd above (by decide)

#print axioms answer_kept
#print axioms point_reads_the_row
#print axioms scan_reads_the_row
#print axioms index_reads_the_row
#print axioms a_history_reads_every_version

/-! ### Kind summaries

A page's column summary records each kind of value the column holds on the page (numbers, date-times, times of day,
durations, bytes) and, where it can, the kind's bounds (`format/src/metadata.rs` `LeafMetadata::measure`). A reader
asks what the summary says of one kind through `rtdb_format::kind_summary::kind_held` (Verus area `kind_summary`):
an empty column holds nothing; a recorded kind holds its bounds, or is unbounded without them; a kind the summary
omits holds nothing when the summary records another kind; a summary that records no kind bounds nothing.
`kindHeld_covers` discharges, for the kind decision, the premise above that zone maps are sound: given only that the
writer records every present kind with bounds that hold (`Complete`), the answer covers every value of the kind.
`incomplete_summary_misses` is the control: without `Complete`, the omitted-kind rule loses a value. -/

inductive Held where
  | absent
  | unbounded
  | within (low high : Int)

def Held.Covers : Held → Int → Prop
  | .absent, _ => False
  | .unbounded, _ => True
  | .within low high, value => low ≤ value ∧ value ≤ high

def kindHeld (empty recorded recordsSome : Bool) (bounds : Option (Int × Int)) : Held :=
  if empty then .absent
  else if recorded then
    match bounds with
    | some (low, high) => .within low high
    | none => .unbounded
  else if recordsSome then .absent
  else .unbounded

/-- What the writer records: every kind present on the page is recorded, and its bounds, when recorded, hold its
values. `summary kind = none` means the kind is not recorded; `some none` means recorded without bounds. -/
def Complete {Kind : Type} (values : List (Kind × Int)) (summary : Kind → Option (Option (Int × Int))) : Prop :=
  ∀ kind value, (kind, value) ∈ values →
    ∃ bounds, summary kind = some bounds ∧ ∀ low high, bounds = some (low, high) → low ≤ value ∧ value ≤ high

/-- The summary's answer for `kind` covers every value of that kind on the page, whatever `recordsSome` says. -/
theorem kindHeld_covers {Kind : Type} {values : List (Kind × Int)} {summary : Kind → Option (Option (Int × Int))}
    {empty recordsSome : Bool} (complete : Complete values summary) (emptyExact : empty = true → values = [])
    {kind : Kind} {value : Int} (member : (kind, value) ∈ values) :
    (kindHeld empty (summary kind).isSome recordsSome ((summary kind).bind id)).Covers value := by
  obtain ⟨bounds, recorded, within⟩ := complete kind value member
  have notEmpty : empty = false := by
    cases empty with
    | false => rfl
    | true => simp [emptyExact rfl] at member
  rw [recorded]
  cases bounds with
  | none => simp [kindHeld, notEmpty, Held.Covers]
  | some pair =>
    obtain ⟨low, high⟩ := pair
    simp [kindHeld, notEmpty, Held.Covers, within low high rfl]

/-- Where the summary records no kind but `kind`, every value on the page is of that kind (`holds_only`). -/
theorem holdsOnly_sound {Kind : Type} {values : List (Kind × Int)} {summary : Kind → Option (Option (Int × Int))}
    (complete : Complete values summary) {kind : Kind} (only : ∀ other, (summary other).isSome → other = kind)
    {other : Kind} {value : Int} (member : (other, value) ∈ values) : other = kind := by
  obtain ⟨bounds, recorded, _⟩ := complete other value member
  exact only other (by simp [recorded])

/-- Control: a summary that records one present kind and omits another answers `absent` for a value it holds. -/
theorem incomplete_summary_misses :
    ¬ (kindHeld false ((fun kind : Bool => if kind then some (none : Option (Int × Int)) else none) false).isSome true
        (((fun kind : Bool => if kind then some (none : Option (Int × Int)) else none) false).bind id)).Covers 1 := by
  simp [kindHeld, Held.Covers]

end RTDB.Read.FileReach
