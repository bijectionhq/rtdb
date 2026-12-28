import RTDB.Read.RunDerivation
import RTDB.Repr.Catalog

set_option autoImplicit false

/-!
# A section served as complete holds each row of its cut

An index is built while the table is written. A read may use it from the commit that activates it, and a table that is
dropped and defined again, or an index whose name is defined again, starts from runs that other definitions left. What
keeps a row from being lost is one fact of each run (`OrderedPostings.Run.Kept`): a run that says that it has the section
has the entry of each event that it owns. This file shows that each step that makes a run keeps that fact.

* A live segment holds the section only while each write of its table since the generation has derived it. A write that
  did not leaves a gap, and the segment then stays without the section (`a_write_keeps_the_segment`,
  `a_join_keeps_the_segment`).
* A flush publishes the section of a complete segment, a backfill derives the section of a whole run in one record, and a
  merge gives its output the section only where no input lacks it (`Made`). A build that stops leaves no section, so it
  may go on in another process.
* So each run is kept, whatever the order of these steps (`a_made_run_is_kept`), and a read that no missing section
  refuses posts each standing row once (`a_served_section_holds_each_row_of_its_cut`).
* The writer admits a backfill only where the job masked the latest erase of the table, so its entries name no erased
  version (`an_admitted_backfill_names_no_erased_version`). Verus `erase_standing` decides it, and link area
  `catalog_publish` proves its `erase_follows_plan` equal to `Repr.Catalog.eraseFollowsPlan`.
* A merge under an erase carries no entry of an erased version, and the count of every other version stays
  (`a_carried_section_names_no_erased_version`, `a_carry_keeps_each_count`).
* What such a merge leaves out changes no read beside the files that it did not read, where the mask of the read covers
  the mask of the merge (`a_merge_beside_unread_files_reads_alike`).
* Where each run has the section or predates the generation, no read is refused (`a_covered_index_is_served`). An
  activation asks for this (`an_activated_index_is_served`), but a wrong answer to it costs a repair and never a row.
* A read takes the newest router of a place that was activated at or below its cut (`the_newest_router_is_chosen`,
  `the_chosen_serves`).

A table that is defined again has a new generation, so the rows of the older one derive no entry, which is the premise
`earlier`. An index that is defined again with the same projection has the same key, and its older sections still hold
what the events of their runs derive.

Read and not proved here: a projection's identity covers each column, value and rule that an entry depends on, so one key
has one derivation. The writer refuses a backfill whose run is no longer live or whose key is no longer maintained. Each is
one lookup by name in the state at the head, and the record is offered again where that state moved. An erase masks both entries of a version in each read, so it changes no count of a
version that stands.
-/

namespace RTDB.Read.SectionHistory

open RTDB.Read.SignedCount
open RTDB.Read.PairedEntries
open RTDB.Read.OrderedPostings

variable {Version : Type}

/-! ## The live segment -/

/-- One write of rows of the table: its position, whether it derived the projection, and what its events derive. -/
structure Wrote (Version : Type) where
  position : Nat
  indexed : Bool
  derives : List (Entry Version)

/-- `LiveSegment` for one key: the last write of the table, and the section with its mark. -/
structure Segment (Version : Type) where
  last : Option Nat
  entries : List (Entry Version)
  complete : Bool

def Segment.start : Segment Version := ⟨none, [], false⟩

/-- The segment has no row of the generation. -/
def Segment.below (generation : Nat) (segment : Segment Version) : Bool :=
  match segment.last with
  | none => true
  | some last => decide (last < generation)

/-- `LiveSegment::covers`. Link area `section_status` proves the Rust `segment_covers` equal to it. -/
def Segment.covers (generation : Nat) (segment : Segment Version) : Bool :=
  segment.below generation || segment.complete

/-- `LiveIndex::apply` and each write of `apply_group`. Link area `section_status` proves the Rust mark `marked` equal to
`complete`. -/
def Segment.step (generation : Nat) (segment : Segment Version) (wrote : Wrote Version) : Segment Version :=
  if wrote.indexed then ⟨some wrote.position, segment.entries ++ wrote.derives, segment.covers generation⟩
  else ⟨some wrote.position, segment.entries, segment.complete && decide (wrote.position < generation)⟩

/-- `LiveSegment::merged`. -/
def Segment.merged (generation : Nat) (older newer : Segment Version) : Segment Version :=
  ⟨match newer.last with
    | some last => some last
    | none => older.last,
   older.entries ++ newer.entries, older.covers generation && newer.covers generation⟩

/-- The segment has every entry of `all` where it is complete, and nothing to have where it lies below the generation. -/
structure Holds (generation : Nat) (segment : Segment Version) (all : List (Entry Version)) : Prop where
  below : segment.below generation = true → segment.entries = [] ∧ all = []
  complete : segment.complete = true → segment.entries = all

theorem a_segment_that_covers_holds_all {generation : Nat} {segment : Segment Version} {all : List (Entry Version)}
    (holds : Holds generation segment all) (covers : segment.covers generation = true) : segment.entries = all := by
  simp only [Segment.covers, Bool.or_eq_true] at covers
  cases covers with
  | inl low =>
    have both := holds.below low
    exact both.1.trans both.2.symm
  | inr whole => exact holds.complete whole

theorem a_new_segment_holds_nothing (generation : Nat) : Holds generation (Segment.start : Segment Version) [] where
  below := fun _ => ⟨rfl, rfl⟩
  complete := fun _ => rfl

theorem a_write_keeps_the_segment {generation : Nat} {segment : Segment Version} {all : List (Entry Version)}
    (holds : Holds generation segment all) (wrote : Wrote Version)
    (ascending : ∀ last, segment.last = some last → last ≤ wrote.position)
    (earlier : wrote.position < generation → wrote.derives = []) :
    Holds generation (segment.step generation wrote) (all ++ wrote.derives) := by
  have low : wrote.position < generation → segment.entries = [] ∧ all = [] := by
    intro under
    apply holds.below
    cases is : segment.last with
    | none => simp [Segment.below, is]
    | some last =>
      have before := ascending last is
      have beneath : last < generation := by omega
      simp [Segment.below, is, beneath]
  constructor
  · intro under
    have beneath : wrote.position < generation := by
      cases marked : wrote.indexed <;> simpa [Segment.step, Segment.below, marked] using under
    have both := low beneath
    have nothing := earlier beneath
    cases marked : wrote.indexed <;> simp [Segment.step, marked, both.1, both.2, nothing]
  · intro whole
    cases marked : wrote.indexed with
    | true =>
      have covers : segment.covers generation = true := by simpa [Segment.step, marked] using whole
      simp [Segment.step, marked, a_segment_that_covers_holds_all holds covers]
    | false =>
      have kept : segment.complete = true ∧ wrote.position < generation := by
        simpa [Segment.step, marked] using whole
      simp [Segment.step, marked, holds.complete kept.1, earlier kept.2]

theorem a_join_keeps_the_segment {generation : Nat} {older newer : Segment Version} {first second : List (Entry Version)}
    (old : Holds generation older first) (new : Holds generation newer second)
    (ascending : ∀ before last, older.last = some before → newer.last = some last → before ≤ last) :
    Holds generation (older.merged generation newer) (first ++ second) := by
  constructor
  · intro under
    have newLow : newer.below generation = true := by
      cases is : newer.last with
      | none => simp [Segment.below, is]
      | some last => simpa [Segment.below, Segment.merged, is] using under
    have oldLow : older.below generation = true := by
      cases is : older.last with
      | none => simp [Segment.below, is]
      | some before =>
        cases next : newer.last with
        | none => simpa [Segment.below, Segment.merged, is, next] using under
        | some last =>
          have order := ascending before last is next
          have beneath : last < generation := by simpa [Segment.below, Segment.merged, next] using under
          have beneathToo : before < generation := by omega
          simp [Segment.below, is, beneathToo]
    have one := old.below oldLow
    have two := new.below newLow
    simp [Segment.merged, one.1, one.2, two.1, two.2]
  · intro whole
    have both : older.covers generation = true ∧ newer.covers generation = true := by
      simpa [Segment.merged] using whole
    simp [Segment.merged, a_segment_that_covers_holds_all old both.1, a_segment_that_covers_holds_all new both.2]

/-! ## The steps that make a run -/

/-- How the catalog comes to a run. `bound` is the last position that the descriptor names, if it names one. -/
inductive Made (generation : Nat) : Run Version → Prop where
  /-- A flush of a live segment, which publishes the section where the segment is complete. -/
  | flushed (segment : Segment Version) (derives : List (Entry Version)) (bound : Option Nat)
      (holds : Holds generation segment derives) (since : ∀ entry ∈ derives, generation ≤ entry.written)
      (bounded : ∀ last, bound = some last → ∀ entry ∈ derives, entry.written ≤ last) :
      Made generation ⟨segment.complete, bound, derives, segment.entries⟩
  /-- A backfill of the whole run, by a replay of the retained history (`RunDerivation`). -/
  | backfilled (run : Run Version) (made : Made generation run) :
      Made generation { run with advertised := true, carries := run.derives }
  /-- The retirement of the section of a stage that nobody maintains. -/
  | retired (run : Run Version) (made : Made generation run) :
      Made generation { run with advertised := false, carries := [] }
  /-- A merge that carries the sections of its inputs, none of which lacks its own. -/
  | carried (runs : List (Run Version)) (bound : Option Nat) (sections : List (Entry Version))
      (made : ∀ run ∈ runs, Made generation run) (joined : OrderedPostings.read generation runs = some sections)
      (bounded : ∀ last, bound = some last → ∀ entry ∈ runs.flatMap Run.derives, entry.written ≤ last) :
      Made generation ⟨true, bound, runs.flatMap Run.derives, sections⟩
  /-- A merge that leaves its output without the section. -/
  | dropped (runs : List (Run Version)) (bound : Option Nat) (made : ∀ run ∈ runs, Made generation run)
      (bounded : ∀ last, bound = some last → ∀ entry ∈ runs.flatMap Run.derives, entry.written ≤ last) :
      Made generation ⟨false, bound, runs.flatMap Run.derives, []⟩

theorem the_runs_derive_since {generation : Nat} {runs : List (Run Version)} (kept : ∀ run ∈ runs, run.Kept generation) :
    ∀ entry ∈ runs.flatMap Run.derives, generation ≤ entry.written := by
  intro entry held
  obtain ⟨run, among, inside⟩ := List.mem_flatMap.mp held
  exact (kept run among).since entry inside

/-- Whatever the order of the steps, a run that has the section has the entry of each event that it owns. -/
theorem a_made_run_is_kept {generation : Nat} {run : Run Version} (made : Made generation run) : run.Kept generation := by
  induction made with
  | flushed segment derives _ holds since bounded =>
    refine ⟨?_, since, bounded⟩
    intro whole
    have same : segment.entries = derives := holds.complete whole
    exact Eq.subst (motive := fun entries => List.Perm entries derives) same.symm (List.Perm.refl derives)
  | backfilled _ _ kept => exact ⟨fun _ => List.Perm.refl _, kept.since, kept.bounded⟩
  | retired _ _ kept => exact ⟨by simp, kept.since, kept.bounded⟩
  | carried runs _ sections _ joined bounded kept =>
    exact ⟨fun _ => a_served_read_holds_every_entry runs kept sections joined, the_runs_derive_since kept, bounded⟩
  | dropped _ _ _ bounded kept => exact ⟨by simp, the_runs_derive_since kept, bounded⟩

/-! ## A backfill beside an erase -/

open RTDB.Repr.Catalog (eraseFollowsPlan)

/-- A job that read its rows at `base` and that names the erase it masked has masked the erase at this position. -/
def Masks (base : Nat) (witness : Option Nat) (erase : Nat) : Prop :=
  erase ≤ base ∨ ∃ covered, witness = some covered ∧ erase ≤ covered

/-- An admitted publication masked each erase up to the latest one. -/
theorem an_admitted_publication_masks_every_erase {base latest position : Nat} {witness : Option Nat}
    (admitted : ¬ eraseFollowsPlan base latest position witness) {erase : Nat} (known : erase ≤ latest) :
    Masks base witness erase := by
  by_cases within : latest ≤ base
  · exact Or.inl (Nat.le_trans known within)
  · have later : base < latest := Nat.lt_of_not_le within
    cases witness with
    | none => exact (admitted (Or.inr ⟨later, trivial⟩)).elim
    | some covered =>
      have reaches : ¬ covered < latest := fun short => admitted (Or.inr ⟨later, short⟩)
      exact Or.inr ⟨covered, rfl, Nat.le_trans known (Nat.le_of_not_lt reaches)⟩

/-- **An admitted backfill names no erased version.** `erases` gives the position and the version of each erase of the table,
and `built` is what the job does: it derives no entry of a version that an erase it masked names. -/
theorem an_admitted_backfill_names_no_erased_version {base latest position : Nat} {witness : Option Nat}
    {erases : List (Nat × Version)} {carries : List (Entry Version)} (known : ∀ erase ∈ erases, erase.1 ≤ latest)
    (built : ∀ entry ∈ carries, ∀ erase ∈ erases, Masks base witness erase.1 → entry.version ≠ erase.2)
    (admitted : ¬ eraseFollowsPlan base latest position witness) :
    ∀ entry ∈ carries, ∀ erase ∈ erases, entry.version ≠ erase.2 :=
  fun entry held erase among =>
    built entry held erase among (an_admitted_publication_masks_every_erase admitted (known erase among))

/-! ## A merge beside an erase -/

/-- Whether a merge carries a key's sections to its output. Rust `carry_step::carries`, by link area `section_carry`. -/
def carries (maintained masked closes occupancy : Bool) (generation : Nat) (droppedBelow : Option Nat) : Bool :=
  !maintained && !masked && (!closes || occupancy) && (occupancy || match droppedBelow with
    | some below => decide (below ≤ generation)
    | none => true)

/-- Whether a carried section keeps an entry. Rust `carry_step::keeps_entry`, by link area `section_carry`. -/
def keepsEntry (erased closed : Bool) : Bool := !erased && !closed

/-- What the merge under a mask makes of the entries that its inputs join to. -/
def unerased (erased : Version → Bool) (closed : Entry Version → Bool) (entries : List (Entry Version)) :
    List (Entry Version) :=
  entries.filter fun entry => keepsEntry (erased entry.version) (closed entry)

theorem a_carried_section_names_no_erased_version (erased : Version → Bool) (closed : Entry Version → Bool)
    (entries : List (Entry Version)) : ∀ entry ∈ unerased erased closed entries, erased entry.version = false := by
  intro entry held
  have kept := (List.mem_filter.mp held).2
  cases is : erased entry.version with
  | false => rfl
  | true => simp [keepsEntry, is] at kept

/-- A version that the mask does not erase, and that has no posting of a closed unit, keeps its count at every cut. -/
theorem a_carry_keeps_each_count [DecidableEq Version] (erased : Version → Bool) (closed : Entry Version → Bool)
    (cut : Nat) (version : Version) (stands : erased version = false) :
    ∀ entries : List (Entry Version), (∀ entry ∈ entries, entry.version = version → closed entry = false) →
      net cut version (unerased erased closed entries) = net cut version entries
  | [], _ => rfl
  | entry :: rest, opened => by
    have later := a_carry_keeps_each_count erased closed cut version stands rest
      fun other held => opened other (List.mem_cons_of_mem entry held)
    unfold unerased at later ⊢
    cases kept : keepsEntry (erased entry.version) (closed entry) with
    | true => simp only [List.filter_cons, kept, ite_true, net, later]
    | false =>
      have other : entry.version ≠ version := by
        intro same
        have clear := opened entry (List.mem_cons_self ..) same
        rw [same, stands, clear] at kept
        exact Bool.noConfusion kept
      simp [kept, net, other, later]

/-- **A merge beside files that it does not read.** The merge reads `merged` under one mask, and `unread` are the entries of
every other file. A read whose mask covers the mask of the merge gets the same entries as if the merge had left nothing
out: a retraction that went names a version that the read hides in the unread files too, and one that stayed alone there
is hidden with its version. -/
theorem a_merge_beside_unread_files_reads_alike {erased later : Version → Bool} {closed shut : Entry Version → Bool}
    (follows : ∀ version, erased version = true → later version = true) (shuts : ∀ entry, closed entry = true → shut entry = true)
    (merged unread : List (Entry Version)) :
    unerased later shut (unerased erased closed merged ++ unread) = unerased later shut (merged ++ unread) := by
  have same : unerased later shut (unerased erased closed merged) = unerased later shut merged := by
    unfold unerased
    rw [List.filter_filter]
    apply List.filter_congr
    intro entry _
    have masks := follows entry.version
    have closes := shuts entry
    cases first : erased entry.version <;> cases second : closed entry <;>
      cases third : later entry.version <;> cases fourth : shut entry <;> simp_all [keepsEntry]
  unfold unerased at same ⊢
  rw [List.filter_append, List.filter_append, same]

/-- Why the mask of a read must cover that of the merge. The merge left out the erased version 1 and its assertion, and the
unread file has its retraction. A read under no mask counts that retraction alone. -/
theorem an_older_mask_counts_an_orphan :
    let merged : List (Entry Nat) := [⟨1, 1, true⟩, ⟨2, 2, true⟩]
    let unread : List (Entry Nat) := [⟨1, 2, false⟩]
    let erased : Nat → Bool := fun version => decide (version = 1)
    total 2 (merged ++ unread) = 1 ∧ total 2 (unerased erased (fun _ => false) merged ++ unread) = 0 := by
  intro merged unread erased
  constructor <;> rfl

/-- What an activation asks for: where no run lacks the section, no read is refused. -/
theorem a_covered_index_is_served {generation : Nat} : ∀ runs : List (Run Version),
    (∀ run ∈ runs, SectionStatus.status run.advertised run.lastWritten generation ≠ .missing) →
      ∃ served, OrderedPostings.read generation runs = some served
  | [], _ => ⟨[], rfl⟩
  | run :: rest, covered => by
    obtain ⟨later, found⟩ := a_covered_index_is_served rest fun other held => covered other (List.mem_cons_of_mem run held)
    cases is : SectionStatus.status run.advertised run.lastWritten generation with
    | missing => exact absurd is (covered run (List.mem_cons_self ..))
    | predates => exact ⟨later, by simp [OrderedPostings.read, is, found]⟩
    | advertised => exact ⟨run.carries ++ later, by simp [OrderedPostings.read, is, found]⟩

/-- Where no input lacks the section, the merge has the sections to join, and its output is made as `Made.carried` says. -/
theorem a_merge_of_whole_inputs_is_made {generation : Nat} (runs : List (Run Version)) (bound : Option Nat)
    (made : ∀ run ∈ runs, Made generation run)
    (whole : ∀ run ∈ runs, SectionStatus.status run.advertised run.lastWritten generation ≠ .missing)
    (bounded : ∀ last, bound = some last → ∀ entry ∈ runs.flatMap Run.derives, entry.written ≤ last) :
    ∃ sections, OrderedPostings.read generation runs = some sections ∧
      Made generation ⟨true, bound, runs.flatMap Run.derives, sections⟩ := by
  obtain ⟨sections, joined⟩ := a_covered_index_is_served runs whole
  exact ⟨sections, joined, Made.carried runs bound sections made joined bounded⟩

/-! ## What a read gets -/

/-- In a read that no missing section refuses, the entries of a version add one while it stands at the cut, and nothing
otherwise. -/
theorem a_served_section_holds_each_row_of_its_cut [DecidableEq Version] {generation : Nat}
    {rows : List (History Version)} {runs : List (Run Version)} (made : ∀ run ∈ runs, Made generation run)
    (once : (rows.map History.version).Nodup) (later : ∀ row ∈ rows, ∀ edit ∈ row.edits, row.born < edit.written)
    (whole : (runs.flatMap Run.derives).Perm (rows.flatMap History.entries)) {served : List (Entry Version)}
    (answer : OrderedPostings.read generation runs = some served) (cut : Nat) (row : History Version) (held : row ∈ rows) :
    net cut row.version served = if row.life.stands cut then 1 else 0 :=
  a_standing_row_is_posted_once ⟨once, later, fun run among => a_made_run_is_kept (made run among), whole⟩ answer cut row held

/-- `Preparation`: a stage that is still live, a typed evolution without one, or a SQL declaration without one. -/
inductive Prepared where
  | staged
  | evolved
  | declared

/-- Rust `activation_step::covered`, by link area `section_activation`. -/
def covered (owners missing : Nat) : Bool := decide (0 < owners) && decide (missing = 0)

/-- Rust `activation_step::activates`, by link area `section_activation`. -/
def activates (prepared : Prepared) (held missing owners : Nat) : Bool :=
  covered owners missing && match prepared with
    | .staged => true
    | .evolved => false
    | .declared => decide (held = 0)

/-- Whether a router that is active since `activated` serves a read at `cut`. Rust `activation_step::serves`, by link area
`section_activation`. -/
def serves (activated : Option Nat) (cut : Nat) : Bool :=
  match activated with
  | some at_ => decide (at_ ≤ cut)
  | none => false

/-- Whether a router of one place takes the place of the one held so far. Rust `activation_step::takes_over`, by link area
`section_activation`. -/
def takesOver (held offered : Option Nat) (cut : Nat) : Bool :=
  serves offered cut && match held with
    | some old => match offered with
      | some at_ => decide (old < at_)
      | none => false
    | none => true

/-- The activation that a walk over the routers of one place ends with. -/
def chosen (cut : Nat) : Option Nat → List (Option Nat) → Option Nat
  | held, [] => held
  | held, offered :: rest => chosen cut (if takesOver held offered cut then offered else held) rest

theorem the_chosen_serves (cut : Nat) : ∀ (routers : List (Option Nat)) (held : Option Nat),
    (∀ at_, held = some at_ → at_ ≤ cut) → ∀ at_, chosen cut held routers = some at_ → at_ ≤ cut
  | [], _, start => start
  | offered :: rest, held, start => by
    apply the_chosen_serves cut rest
    intro at_ is
    cases takes : takesOver held offered cut with
    | false => simp only [takes] at is; exact start at_ is
    | true =>
      simp only [takes, ite_true] at is
      subst is
      exact of_decide_eq_true (Bool.and_eq_true_iff.mp takes).1

theorem the_chosen_never_goes_back (cut : Nat) : ∀ (routers : List (Option Nat)) (old : Nat),
    ∃ at_, chosen cut (some old) routers = some at_ ∧ old ≤ at_
  | [], old => ⟨old, rfl, Nat.le_refl old⟩
  | offered :: rest, old => by
    unfold chosen
    cases takes : takesOver (some old) offered cut with
    | false => exact the_chosen_never_goes_back cut rest old
    | true =>
      cases offered with
      | none => simp [takesOver, serves] at takes
      | some at_ =>
        have newer : old < at_ := by
          have both := Bool.and_eq_true_iff.mp takes
          exact of_decide_eq_true both.2
        obtain ⟨last, is, above⟩ := the_chosen_never_goes_back cut rest at_
        exact ⟨last, by simpa using is, Nat.le_trans (Nat.le_of_lt newer) above⟩

/-- A read at a cut is served by the newest router of the place that was activated at or below it. -/
theorem the_newest_router_is_chosen (cut : Nat) : ∀ (routers : List (Option Nat)) (held : Option Nat) (at_ : Nat),
    some at_ ∈ routers → at_ ≤ cut → ∃ last, chosen cut held routers = some last ∧ at_ ≤ last
  | [], _, _, among, _ => nomatch among
  | offered :: rest, held, at_, among, below => by
    rcases List.mem_cons.mp among with here | later
    · subst here
      unfold chosen
      cases held with
      | none =>
        have takes : takesOver none (some at_) cut = true := by simp [takesOver, serves, below]
        simpa [takes] using the_chosen_never_goes_back cut rest at_
      | some old =>
        cases takes : takesOver (some old) (some at_) cut with
        | true => simpa using the_chosen_never_goes_back cut rest at_
        | false =>
          have kept : at_ ≤ old := by simpa [takesOver, serves, below] using takes
          obtain ⟨last, is, above⟩ := the_chosen_never_goes_back cut rest old
          exact ⟨last, by simpa using is, Nat.le_trans kept above⟩
    · exact the_newest_router_is_chosen cut rest _ at_ later below

/-! ## Which erase takes a learned model -/

/-- Whether an erase takes a model. Rust `activation_step::takes_model`, by link area `section_activation`. -/
def takesModel (byUnit lostRow sameGeneration samePlace : Bool) : Bool :=
  byUnit || (lostRow && (!sameGeneration || samePlace))

/-- Whether a model can hold a row that the history no longer keeps, below the floor that was `raised` or the one that the
window `reached`. Rust `activation_step::outlives_rows`. -/
def outlivesRows (staged raised reached : Nat) (changed : Bool) : Bool :=
  changed && (decide (staged < raised) || decide (staged < reached))

/-- A model staged before the removal of a row is taken once either history floor has reached the removal. -/
theorem no_model_outlives_a_removed_row {staged removed raised reached : Nat} (before : staged < removed)
    (passed : removed ≤ raised ∨ removed ≤ reached) : outlivesRows staged raised reached true = true := by
  simp [outlivesRows]
  omega

/-- Whether a place is trained again. Rust `activation_step::trains_again`. -/
def trainsAgain (now : Int) (taken : Option Int) (pause : Nat) : Bool :=
  match taken with
  | some at_ => decide ((pause : Int) ≤ now ∧ at_ ≤ now - pause)
  | none => true

/-- A place may train again exactly from the end of the pause.
If the removal predates time zero, the pause starts at zero. -/
theorem retraining_threshold (now taken : Int) (pause : Nat) :
    trainsAgain now (some taken) pause = true ↔ max 0 taken + (pause : Int) ≤ now := by
  simp only [trainsAgain, decide_eq_true_eq, Int.max_def]
  split <;> omega

/-- A row that an erase takes whole and that was a sample of a model. A model of the
standing definition took its samples at its place. For one of an earlier definition the place of the row is not known. -/
theorem no_erased_sample_keeps_its_model {byUnit lostRow sameGeneration samePlace : Bool} (lost : lostRow = true)
    (sampled : sameGeneration = true → samePlace = true) : takesModel byUnit lostRow sameGeneration samePlace = true := by
  subst lost
  cases sameGeneration
  · simp [takesModel]
  · simp [takesModel, sampled rfl]

/-- How many runs lack the section. -/
def lacking (generation : Nat) : List (Run Version) → Nat
  | [] => 0
  | run :: rest =>
    (if SectionStatus.status run.advertised run.lastWritten generation = .missing then 1 else 0) + lacking generation rest

theorem none_lacks {generation : Nat} : ∀ {runs : List (Run Version)}, lacking generation runs = 0 →
    ∀ run ∈ runs, SectionStatus.status run.advertised run.lastWritten generation ≠ .missing
  | [], _, _, held => nomatch held
  | first :: rest, zero, run, held => by
    unfold lacking at zero
    rcases List.mem_cons.mp held with here | later
    · subst here
      intro is
      simp only [is, ite_true] at zero
      omega
    · exact none_lacks (by omega) run later

/-- Where the coverage counts every run of the cut, an index that becomes active refuses no read of them. -/
theorem an_activated_index_is_served {generation : Nat} {runs : List (Run Version)} {prepared : Prepared}
    {held owners : Nat} (active : activates prepared held (lacking generation runs) owners = true) :
    ∃ served, OrderedPostings.read generation runs = some served := by
  have complete : covered owners (lacking generation runs) = true := by
    unfold activates at active
    exact (Bool.and_eq_true_iff.mp active).1
  exact a_covered_index_is_served runs (none_lacks (of_decide_eq_true (Bool.and_eq_true_iff.mp complete).2))

/-! ## Controls -/

/-- An index is dropped and defined again with one write between. The segment stays incomplete for its life. If the last
write alone set the mark, a read would count two of three rows. -/
theorem a_segment_that_forgets_a_gap_loses_a_row :
    ((((Segment.start : Segment Nat).step 0 ⟨1, true, [⟨1, 1, true⟩]⟩).step 0 ⟨2, false, [⟨2, 2, true⟩]⟩).step 0
        ⟨3, true, [⟨3, 3, true⟩]⟩).complete = false ∧
      total 3 [(⟨1, 1, true⟩ : Entry Nat), ⟨3, 3, true⟩] = 2 ∧
      total 3 [(⟨1, 1, true⟩ : Entry Nat), ⟨2, 2, true⟩, ⟨3, 3, true⟩] = 3 := by
  refine ⟨?_, ?_, ?_⟩ <;> rfl

/-- A backfill that was planned at 3 and masked the erase at 4 is refused once 5 erases a row, and admitted where it masked 5. -/
theorem a_backfill_with_an_older_mask_is_refused :
    eraseFollowsPlan 3 5 9 (some 4) ∧ ¬ eraseFollowsPlan 3 5 9 (some 5) := by
  constructor
  · exact Or.inr ⟨by decide, show 4 < 5 by decide⟩
  · intro follows
    rcases follows with late | short
    · exact absurd late (by decide)
    · exact Nat.lt_irrefl 5 short.2

#print axioms a_made_run_is_kept
#print axioms an_admitted_backfill_names_no_erased_version
#print axioms a_carried_section_names_no_erased_version
#print axioms a_carry_keeps_each_count
#print axioms a_merge_of_whole_inputs_is_made
#print axioms a_served_section_holds_each_row_of_its_cut
#print axioms a_covered_index_is_served
#print axioms an_activated_index_is_served
#print axioms no_erased_sample_keeps_its_model
#print axioms no_model_outlives_a_removed_row
#print axioms retraining_threshold
#print axioms the_chosen_serves
#print axioms the_newest_router_is_chosen

end RTDB.Read.SectionHistory
