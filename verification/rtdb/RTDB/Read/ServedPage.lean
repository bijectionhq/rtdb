import RTDB.Read.Fresh
import RTDB.Read.VisibleWindow
import RTDB.Read.PageBytes

set_option autoImplicit false

/-!
# RTDB.Read.ServedPage

What a served row page says: at each key of its range and each instant the read asks for, exactly the row that the
fold of the log shows at the page's cut.

`reference` is that fold. `Served` is what the serving code establishes for one page. Each field names the law that
gives it:

* `selects` and `misses_nothing`: the walk (Verus `primary_walk`, `a_walk_misses_nothing`; `root_cover`,
  `inventory_whole`), a point read being a page of one key (`a_point_misses_nothing`).
* `resolves`: one key's versions (Verus `visible_slices`, `a_row_shows_its_timeline`,
  `a_settled_window_needs_no_older_version` and `a_closed_run_moves_no_start`; `closure_sound_at`).

`a_read_back_page_resolves` carries `resolves` from the versions written to those decoded from the file
(`RTDB.Read.PageBytes`). The fields are the premises of a page. `RTDB.Read.PageLaws.served_by` derives them from the statements those laws
conclude, and `RTDB.Read.KeyLog` says that a key's log is the writes of the journal at that key.
-/

namespace RTDB.Read.ServedPage

open RTDB.Read.VisibleWindow

variable {K V : Type}

/-- The row the log's fold shows at a key and an instant, at a cut. A delete, an erase and a row the reader may not see
show none. -/
def reference (log : K → List (Version V)) (visible : V → Bool) (cut : Nat) (k : K) (t : Int) : Option (Nat × Option V) :=
  primaryAt t none visible some ((history (V := V)).readCut Version.at_ cut (log k))

/-- One page at a cut: the keys its walk reported and the versions each resolved to. -/
structure Page (K V : Type) where
  cut : Nat
  keys : List K
  resolved : K → List (Version V)

/-- What the page answers. -/
def Page.answer [DecidableEq K] (page : Page K V) (visible : V → Bool) (k : K) (t : Int) : Option (Nat × Option V) :=
  if k ∈ page.keys then primaryAt t none visible some (show_ (page.resolved k)) else none

/-- What the serving code establishes for a page over the keys `selected` and the instants `asked`. -/
structure Served (log : K → List (Version V)) (selected : K → Prop) (asked : Int → Prop) (page : Page K V) : Prop where
  selects : ∀ k, k ∈ page.keys → selected k
  misses_nothing : ∀ k t, selected k → asked t →
    ((history (V := V)).readCut Version.at_ page.cut (log k) t).isSome = true → k ∈ page.keys
  resolves : ∀ k t, k ∈ page.keys → asked t →
    show_ (page.resolved k) t = (history (V := V)).readCut Version.at_ page.cut (log k) t

/-- A served page is the fold at its cut: no row is missing, none is stale and none is extra. -/
theorem served_page_is_the_fold [DecidableEq K] {log : K → List (Version V)} {selected : K → Prop} {asked : Int → Prop}
    {page : Page K V} (served : Served log selected asked page) (visible : V → Bool)
    (k : K) (t : Int) (inside : selected k) (instant : asked t) :
    page.answer visible k t = reference log visible page.cut k t := by
  unfold Page.answer reference
  by_cases reported : k ∈ page.keys
  · rw [ite_eq_left reported]
    simp only [primaryAt, served.resolves k t reported instant]
  · rw [ite_eq_right reported]
    have absent : (history (V := V)).readCut Version.at_ page.cut (log k) t = none := by
      cases found : (history (V := V)).readCut Version.at_ page.cut (log k) t with
      | none => rfl
      | some v => exact absurd (served.misses_nothing k t inside instant (by rw [found]; rfl)) reported
    simp [primaryAt, absent]

/-- A page answers nothing outside its range. -/
theorem nothing_outside [DecidableEq K] {log : K → List (Version V)} {selected : K → Prop} {asked : Int → Prop}
    {page : Page K V} (served : Served log selected asked page) (visible : V → Bool)
    (k : K) (t : Int) (outside : ¬ selected k) : page.answer visible k t = none := by
  unfold Page.answer
  exact ite_eq_right fun reported => outside (served.selects k reported)

/-- Pages at one cut whose ranges cover the read's range: each key of it is answered by the fold on a page that selects
it, and by nothing on a page that does not. With disjoint ranges that is one page. -/
theorem pages_cover_the_range [DecidableEq K] {log : K → List (Version V)} {asked : Int → Prop} {cut : Nat}
    (pages : List ((K → Prop) × Page K V)) (range : K → Prop)
    (served : ∀ p ∈ pages, Served log p.1 asked p.2 ∧ p.2.cut = cut)
    (cover : ∀ k, range k → ∃ p ∈ pages, p.1 k)
    (visible : V → Bool) (k : K) (t : Int) (inside : range k) (instant : asked t) :
    (∃ p ∈ pages, p.1 k ∧ p.2.answer visible k t = reference log visible cut k t) ∧
      ∀ p ∈ pages, ¬ p.1 k → p.2.answer visible k t = none := by
  refine ⟨?_, fun p member outside => nothing_outside (served p member).1 visible k t outside⟩
  obtain ⟨p, member, selects⟩ := cover k inside
  refine ⟨p, member, selects, ?_⟩
  rw [served_page_is_the_fold (served p member).1 visible k t selects instant, (served p member).2]

/-- A fresh read's page leaves out no version acknowledged before the read was invoked: its position is at or below the
cut (`RTDB.Read.Fresh.CoversAcks`), so the fold at the cut reads it. -/
theorem fresh_page_reads_every_acknowledged_version {ackAt : Nat → Nat → Prop} {view : RTDB.Read.Fresh.HeadObservation}
    {log : K → List (Version V)} {cut : Nat} (covers : RTDB.Read.Fresh.CoversAcks ackAt view) (reached : view.head ≤ cut)
    {k : K} {version : Version V} (written : version ∈ log k)
    {ackTime : Nat} (before : ackTime < view.invoked) (acked : ackAt ackTime version.at_) :
    version ∈ (log k).filter (fun e => decide (e.at_ ≤ cut)) :=
  List.mem_filter.mpr ⟨written, decide_eq_true (Nat.le_trans (covers ackTime version.at_ before acked) reached)⟩

/-- The versions a page resolves are decoded from a data page read through its directory digest
(`RTDB.Read.PageBytes.read`, Verus `event_page`). A decoded page is the written one, so versions that resolve the fold
when written still resolve it once read back from the file; any other bytes are refused and never served. -/
theorem a_read_back_page_resolves {D : Type} [DecidableEq D] {log : K → List (Version V)} {asked : Int → Prop}
    {cut : Nat} (c : RTDB.Recovery.CanonicalPages.Codec (List (Version V)))
    (round : RTDB.Recovery.CanonicalPages.RoundTrips c) (digest : List UInt8 → D) (k : K)
    (written : List (Version V)) (returned : List UInt8)
    (distinct : RTDB.Read.PageBytes.Distinct digest (c.enc written) returned)
    (resolvesWritten : ∀ t, asked t → show_ written t = (history (V := V)).readCut Version.at_ cut (log k) t)
    {decoded : List (Version V)}
    (fromFile : RTDB.Read.PageBytes.read c digest (digest (c.enc written)) returned = some decoded) :
    ∀ t, asked t → show_ decoded t = (history (V := V)).readCut Version.at_ cut (log k) t := by
  have same : decoded = written := by
    rcases RTDB.Read.PageBytes.read_is_written_or_refused c round digest written returned distinct with h | h
    · rw [h] at fromFile
      exact (Option.some.inj fromFile).symm
    · rw [h] at fromFile
      cases fromFile
  rw [same]
  exact resolvesWritten

/-- Control: a walk that misses a stored key serves a page that differs from the fold. -/
theorem a_missed_key_is_not_the_fold :
    let log : Nat → List (Version Nat) := fun _ => [⟨0, 10, false, 1, 7⟩]
    let page : Page Nat Nat := ⟨1, [], fun _ => []⟩
    page.answer (fun _ => true) 0 5 ≠ reference log (fun _ => true) 1 0 5 := by decide

/-- Control: a key resolved without its newest version serves a stale row. -/
theorem a_stale_key_is_not_the_fold :
    let log : Nat → List (Version Nat) := fun _ => [⟨0, 10, false, 2, 8⟩, ⟨0, 10, false, 1, 7⟩]
    let page : Page Nat Nat := ⟨2, [0], fun _ => [⟨0, 10, false, 1, 7⟩]⟩
    page.answer (fun _ => true) 0 5 ≠ reference log (fun _ => true) 2 0 5 := by decide

end RTDB.Read.ServedPage
