import RTDB.System.Compose.FeedCopy

set_option autoImplicit false

/-!
# RTDB.Read.ErasedCopy

See spec/read.allium.

What a reader holds who applies every page of a table that has erases. `Read.FeedCopy` starts from a list of the events of
a key. Here that list is made from the log and the erase ledger: the puts and deletes of the batches, each with the first
entry that hides it, and a marker at the version of each entry that names the row.

* `an_entry_that_hides_by_name_leaves_a_marker` is the law of the store. The entry that masks a version of a row by its name
  is the one that makes the marker, at the version of the entry. So `Recorded` of `FeedCopy` is no premise for these.
* `the_pages_are_the_log`: whatever heads served the pages, the reader was given each event of the log once and in order.
* `every_page_gives_the_rows_or_an_erase_is_unnamed`: at each key the reader holds the selected newest row, or a version of
  the key is hidden and no entry named the row since.
* `at_the_head_every_page_gives_the_rows`: where each hidden row was named by the head, the reader who reaches it holds the
  table, with erases and all.

## Which erase names the row, by path

| Path | The entry |
| --- | --- |
| by row, by exact versions, a whole range or table | names each row that it hides (`record_boundaries`) |
| while the database is suspended | the same record as an ordinary erase |
| by unit | names the rows, or it `closes` the unit and owes them. Later entries name the rows in parts. The last of them resolves the erase. |
| of an ancestor | the masks hold it at once. It has no version on this line until a record reflects it. |
| a purge | removes what an entry already hides and names no row |
| an expiry | is no erase. The sweep writes a delete, which is an event of the log. |

## What stays an assumption

| Premise | Where it comes from |
| --- | --- |
| `Kept.later` | Read: an entry names versions that the head held when it was decided, and one of an ancestor stands at its reflection. |
| `Kept.named` | Read: the resolution of an erase by unit names each row that the closed unit hid. `Erase.Exec` states when it is due, and `Erase.NamingEntries` (`every_ended_row_is_named`) that it misses none whose units are posted. Every unit of a record is posted from the first one on that was checked before its append (`every_unit_is_posted`). Rows that an earlier build took from a native write are the exception. |
| an entry is known | Read: a head shows no page past an entry that its masks lack (`check_erasure_pending`), and a cursor before a retired entry expires (`erases_named_from`). |
| `marks` | Read: the page has one marker for each version at which an entry names the row (`RangeErasures::boundaries_of`). The masks and these names come from one function, `LineageErasures::record_boundaries`. |
| the range | That of `FeedCopy` and `FeedLog`, without the premise that no batch erases. |

A version is known here by its commit and its operation. Two equal writes of a row in one commit count as one version.
-/

namespace RTDB.Read.ErasedCopy

open RTDB.Read.FeedCopy
open RTDB.Read.FeedTold (kept)

/-! ## Pages of a log -/

section Pages
variable {α : Type} {ver : Nat → List (Nat × α)}

/-- The events through version `n`, oldest first. Slot `i` is version `i + 1`. -/
def log (ver : Nat → List (Nat × α)) : Nat → List (Nat × α)
  | 0 => []
  | n + 1 => log ver n ++ ver n

abbrev Own (ver : Nat → List (Nat × α)) : Prop := ∀ i x, x ∈ ver i → x.1 = i + 1

theorem below (own : Own ver) : ∀ (n : Nat) (x : Nat × α), x ∈ log ver n → 0 < x.1 ∧ x.1 ≤ n
  | 0, _, mem => absurd mem List.not_mem_nil
  | n + 1, x, mem => by
    have either : x ∈ log ver n ++ ver n := mem
    rcases List.mem_append.1 either with old | new
    · have := below own n x old
      omega
    · have := own n x new
      omega

theorem holds {i : Nat} {x : Nat × α} (mem : x ∈ ver i) : ∀ {n : Nat}, i < n → x ∈ log ver n
  | 0, less => absurd less (Nat.not_lt_zero _)
  | n + 1, less => by
    show x ∈ log ver n ++ ver n
    by_cases last : i = n
    · subst last
      exact List.mem_append_right _ mem
    · exact List.mem_append_left _ (holds mem (by omega))

theorem rises (own : Own ver) : ∀ n : Nat, (log ver n).Pairwise fun a b => a.1 ≤ b.1
  | 0 => List.Pairwise.nil
  | n + 1 => by
    show (log ver n ++ ver n).Pairwise _
    refine List.pairwise_append.2 ⟨rises own n, ?_, fun a am b bm => ?_⟩
    · refine List.Pairwise.imp_of_mem (R := fun _ _ => True) (fun {a b} am bm _ => ?_) (List.pairwise_of_forall fun _ _ => trivial)
      have := own n a am
      have := own n b bm
      omega
    · have := below own n a am
      have := own n b bm
      omega

theorem more_after (own : Own ver) {m n : Nat} (le : m ≤ n) :
    ∃ more, log ver n = log ver m ++ more ∧ ∀ x, x ∈ more → m < x.1 := by
  obtain ⟨d, rfl⟩ := Nat.exists_eq_add_of_le le
  clear le
  induction d with
  | zero => exact ⟨[], (List.append_nil _).symm, fun _ mem => absurd mem List.not_mem_nil⟩
  | succ d before =>
    obtain ⟨more, split, above⟩ := before
    refine ⟨more ++ ver (m + d), ?_, fun x mem => ?_⟩
    · show log ver (m + d) ++ ver (m + d) = log ver m ++ (more ++ ver (m + d))
      rw [split, List.append_assoc]
    · rcases List.mem_append.1 mem with old | new
      · exact above x old
      · have := own (m + d) x new
        omega

def window (after through : Nat) (x : Nat × α) : Bool := !decide (x.1 ≤ after) && decide (x.1 ≤ through)

/-- **A page of a later head adds exactly what is missing.** -/
theorem a_page_adds_the_window (own : Own ver) {after through n : Nat} (forward : after ≤ through) (reaches : through ≤ n) :
    log ver after ++ (log ver n).filter (window after through) = log ver through := by
  obtain ⟨between, whole, mid⟩ := more_after own forward
  obtain ⟨more, all, late⟩ := more_after own reaches
  have old : (log ver after).filter (window after through) = [] :=
    List.filter_eq_nil_iff.2 fun x mem => by simp [window, (below own after x mem).2]
  have new : between.filter (window after through) = between :=
    List.filter_eq_self.2 fun x mem => by
      have within := (below own through x (by rw [whole]; exact List.mem_append_right _ mem)).2
      simp [window, Nat.not_le.2 (mid x mem), within]
  have beyond : more.filter (window after through) = [] :=
    List.filter_eq_nil_iff.2 fun x mem => by simp [window, Nat.not_le.2 (late x mem)]
  rw [all, List.filter_append, beyond, List.append_nil, whole, List.filter_append, old, new, List.nil_append]

/-- What a reader was given from the start through a version, each event with the head that served it. The second number is
the head of the last page. A page is served by the same head or a later one. -/
inductive Given (ver : Nat → List (Nat × α)) : Nat → Nat → List (Nat × (Nat × α)) → Prop where
  | start : Given ver 0 0 []
  | page {after last through n : Nat} {got : List (Nat × (Nat × α))} (before : Given ver after last got)
      (forward : after ≤ through) (reaches : through ≤ n) (later : last ≤ n) :
      Given ver through n (got ++ ((log ver n).filter (window after through)).map fun x => (n, x))

/-- **The pages are the log**, with a head for each version that is no older than the version. -/
theorem the_pages_are_the_log (own : Own ver) {through n : Nat} {got : List (Nat × (Nat × α))}
    (read : Given ver through n got) :
    ∃ head : Nat → Nat, got = (log ver through).map (fun x => (head x.1, x)) ∧ (∀ p, p ≤ head p) ∧
      (∀ p q, p ≤ q → head p ≤ head q) ∧ through ≤ n ∧ ∀ p, p ≤ through → head p ≤ n := by
  induction read with
  | start => exact ⟨id, rfl, fun p => Nat.le_refl p, fun _ _ le => le, Nat.le_refl 0, fun _ le => le⟩
  | @page after last through n got before forward reaches later same =>
    obtain ⟨head, made, ahead, rising, _, bound⟩ := same
    have joined := a_page_adds_the_window own forward reaches
    have over : ∀ p, ¬ p ≤ after → (if p ≤ after then head p else max p n) = max p n :=
      fun p out => ite_eq_right_of_eq_false _ _ (eq_false out)
    have under : ∀ p, p ≤ after → (if p ≤ after then head p else max p n) = head p :=
      fun p inside => ite_eq_left_of_eq_true _ _ (eq_true inside)
    refine ⟨fun p => if p ≤ after then head p else max p n, ?_, fun p => ?_, fun p q le => ?_, reaches, fun p le => ?_⟩
    · have first : (log ver after).map (fun x => (head x.1, x)) =
          (log ver after).map fun x => (if x.1 ≤ after then head x.1 else max x.1 n, x) :=
        List.map_congr_left fun x mem => by rw [under x.1 (below own after x mem).2]
      have second : ((log ver n).filter (window after through)).map (fun x => (n, x)) =
          ((log ver n).filter (window after through)).map fun x => (if x.1 ≤ after then head x.1 else max x.1 n, x) :=
        List.map_congr_left fun x mem => by
          have inside : window after through x = true := (List.mem_filter.1 mem).2
          have bounds : ¬ x.1 ≤ after ∧ x.1 ≤ through := by
            have both := Bool.and_eq_true_iff.1 inside
            exact ⟨by simpa using both.1, of_decide_eq_true both.2⟩
          rw [over x.1 bounds.1, Nat.max_eq_right (Nat.le_trans bounds.2 reaches)]
      show got ++ ((log ver n).filter (window after through)).map (fun x => (n, x)) =
        (log ver through).map fun x => (if x.1 ≤ after then head x.1 else max x.1 n, x)
      rw [made, first, second, ← List.map_append, joined]
    · show p ≤ if p ≤ after then head p else max p n
      by_cases low : p ≤ after
      · rw [under p low]
        exact ahead p
      · rw [over p low]
        exact Nat.le_max_left p n
    · show (if p ≤ after then head p else max p n) ≤ if q ≤ after then head q else max q n
      by_cases high : q ≤ after
      · rw [under p (Nat.le_trans le high), under q high]
        exact rising p q le
      · rw [over q high]
        by_cases low : p ≤ after
        · rw [under p low]
          exact Nat.le_trans (Nat.le_trans (bound p low) later) (Nat.le_max_right q n)
        · rw [over p low]
          exact Nat.max_le.2 ⟨Nat.le_trans le (Nat.le_max_left q n), Nat.le_max_right q n⟩
    · show (if p ≤ after then head p else max p n) ≤ n
      by_cases low : p ≤ after
      · rw [under p low]
        exact Nat.le_trans (bound p low) later
      · rw [over p low]
        exact Nat.max_le.2 ⟨Nat.le_trans le reaches, Nat.le_refl n⟩

end Pages

/-! ## The events of a key, from the log and the ledger -/

section Ledger
open RTDB.System.Compose
open RTDB.System.Compose.StampedHistory (batchFrames Positioned)
open RTDB.Read.CatalogHistory (batchFrames_append)
open RTDB.Read.FeedLog (written writesOf)

variable {V : Type} {table : RTDB.Core.TableRef} {h : List (Database.Slot V)}

/-- One entry of the erase ledger, at its version on this line. `names` gives the versions that it erases of a row that it
names. `closes` holds for a version that it hides by its unit and whose row it leaves to a later entry. -/
structure Entry (V : Type) where
  version : Nat
  names : RTDB.Core.Iid → Option (Nat × RTDB.Core.Op V → Bool)
  closes : RTDB.Core.Iid → Nat × RTDB.Core.Op V → Bool

def Entry.erases (e : Entry V) (iid : RTDB.Core.Iid) (c : Nat × RTDB.Core.Op V) : Bool :=
  match e.names iid with
  | some covers => covers c
  | none => false

def Entry.hides (e : Entry V) (iid : RTDB.Core.Iid) (c : Nat × RTDB.Core.Op V) : Bool := e.closes iid c || e.erases iid c

/-- The version of the first entry that hides this write of the row. -/
def goneAt (entries : List (Entry V)) (iid : RTDB.Core.Iid) (c : Nat × RTDB.Core.Op V) : Option Nat :=
  (entries.find? fun e => e.hides iid c).map Entry.version

/-- The event of one row that a put or a delete is. -/
def keyed (entries : List (Entry V)) (iid : RTDB.Core.Iid) : Nat × RTDB.Core.Op V → Option (Nat × Line V)
  | (p, .put named row valid value) =>
    if row = iid then some (p, .write ⟨some value, goneAt entries iid (p, .put named row valid value), fun _ => true⟩) else none
  | (p, .delete named row valid) =>
    if row = iid then some (p, .write ⟨none, goneAt entries iid (p, .delete named row valid), fun _ => true⟩) else none
  | _ => none

/-- The marker of the row at version `p`, where an entry there names it. -/
def marks (entries : List (Entry V)) (iid : RTDB.Core.Iid) (p : Nat) : List (Nat × Line V) :=
  if entries.any (fun e => decide (e.version = p) && (e.names iid).isSome) then [(p, .erase)] else []

/-- The puts and deletes of the table in slot `i` of the log. -/
def writesAt (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) (i : Nat) : List (Nat × RTDB.Core.Op V) :=
  (batchFrames (h[i]?).toList).flatMap (writesOf table)

/-- What a feed gives of the row at version `i + 1`: the marker first, and then the writes. -/
def events (entries : List (Entry V)) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) (iid : RTDB.Core.Iid)
    (i : Nat) : List (Nat × Line V) :=
  marks entries iid (i + 1) ++ (writesAt table h i).filterMap (keyed entries iid)

variable {entries : List (Entry V)} {iid : RTDB.Core.Iid}

theorem keyed_is {c : Nat × RTDB.Core.Op V} {x : Nat × Line V} (made : keyed entries iid c = some x) :
    ∃ image, x = (c.1, .write ⟨image, goneAt entries iid c, fun _ => true⟩) := by
  obtain ⟨p, op⟩ := c
  cases op with
  | put named row valid value =>
    have line : (if row = iid then
        some (p, Line.write ⟨some value, goneAt entries iid (p, .put named row valid value), fun _ => true⟩) else none) =
          some x := made
    split at line
    · cases line
      exact ⟨_, rfl⟩
    · cases line
  | delete named row valid =>
    have line : (if row = iid then
        some (p, Line.write ⟨none, goneAt entries iid (p, .delete named row valid), fun _ => true⟩) else none) =
          some x := made
    split at line
    · cases line
      exact ⟨_, rfl⟩
    · cases line
  | _ =>
    have line : (none : Option (Nat × Line V)) = some x := made
    cases line

theorem written_at (placed : Positioned 0 h) {i : Nat} {c : Nat × RTDB.Core.Op V} (mem : c ∈ writesAt table h i) :
    c.1 = i + 1 := by
  unfold writesAt at mem
  obtain ⟨f, fm, made⟩ := List.mem_flatMap.1 mem
  rw [write_position made]
  cases found : h[i]? with
  | none =>
    rw [found] at fm
    exact absurd fm List.not_mem_nil
  | some slot =>
    rw [found] at fm
    cases slot with
    | none => exact absurd fm List.not_mem_nil
    | some g =>
      have either : f ∈ if g.stored.entry.isBatch then [g] else [] := fm
      split at either
      · have := List.mem_singleton.1 either
        subst this
        have := placed i f found
        omega
      · exact absurd either List.not_mem_nil

theorem events_own (placed : Positioned 0 h) : Own (events entries table h iid) := by
  intro i x mem
  rcases List.mem_append.1 mem with marker | write
  · unfold marks at marker
    split at marker
    · exact congrArg Prod.fst (List.mem_singleton.1 marker)
    · exact absurd marker List.not_mem_nil
  · obtain ⟨c, there, made⟩ := List.mem_filterMap.1 write
    obtain ⟨image, same⟩ := keyed_is made
    rw [same]
    exact written_at placed there

/-- Each entry that names the row makes a marker at its version. -/
theorem a_named_row_has_a_marker {e : Entry V} (member : e ∈ entries) (named : (e.names iid).isSome = true)
    (real : 0 < e.version) {n : Nat} (reached : e.version ≤ n) :
    (e.version, Line.erase) ∈ log (events entries table h iid) n := by
  obtain ⟨i, own⟩ := Nat.exists_eq_succ_of_ne_zero (Nat.ne_of_gt real)
  have found : entries.any (fun x => decide (x.version = i + 1) && (x.names iid).isSome) = true :=
    List.any_eq_true.2 ⟨e, member, by simp [own, named]⟩
  refine holds (i := i) (List.mem_append_left _ ?_) (by omega)
  unfold marks
  rw [ite_eq_left_of_eq_true _ _ (eq_true found), own]
  exact List.mem_singleton.2 rfl

/-- **An entry that hides a row by its name leaves a marker of the row at its own version.** -/
theorem an_entry_that_hides_by_name_leaves_a_marker {e : Entry V} (member : e ∈ entries) {c : Nat × RTDB.Core.Op V}
    (erases : e.erases iid c = true) (after : c.1 < e.version) {n : Nat} (reached : e.version ≤ n) :
    (e.version, Line.erase) ∈ log (events entries table h iid) n := by
  have named : (e.names iid).isSome = true := by
    cases found : e.names iid with
    | some _ => rfl
    | none => simp [Entry.erases, found] at erases
  exact a_named_row_has_a_marker member named (Nat.lt_of_le_of_lt (Nat.zero_le _) after) reached

theorem the_writes_are_the_log (n : Nat) : written table h (n + 1) = written table h n ++ writesAt table h n := by
  unfold written writesAt
  rw [List.take_add_one, batchFrames_append, List.flatMap_append]

theorem a_line_is_a_write {q : Nat} {w : Write V} : ∀ {n : Nat}, (q, Line.write w) ∈ log (events entries table h iid) n →
    ∃ c, c ∈ written table h n ∧ keyed entries iid c = some (q, .write w)
  | 0, mem => absurd mem List.not_mem_nil
  | n + 1, mem => by
    rw [the_writes_are_the_log]
    have either : (q, Line.write w) ∈ log (events entries table h iid) n ++ events entries table h iid n := mem
    rcases List.mem_append.1 either with old | new
    · obtain ⟨c, there, made⟩ := a_line_is_a_write old
      exact ⟨c, List.mem_append_left _ there, made⟩
    · rcases List.mem_append.1 new with marker | write
      · unfold marks at marker
        split at marker
        · cases List.mem_singleton.1 marker
        · exact absurd marker List.not_mem_nil
      · obtain ⟨c, there, made⟩ := List.mem_filterMap.1 write
        exact ⟨c, List.mem_append_right _ there, made⟩

theorem newest_over : ∀ (a : List (Nat × Line V)) {b b' : List (Nat × Line V)}, newest b = newest b' →
    newest (a ++ b) = newest (a ++ b')
  | [], _, _, same => same
  | (_, .write _) :: _, _, _, _ => rfl
  | (_, .erase) :: rest, _, _, same => newest_over rest same

theorem newest_past_markers (p : Nat) (older : List (Nat × Line V)) :
    newest ((marks entries iid p).reverse ++ older) = newest older := by
  unfold marks
  split <;> rfl

/-- The newest write of the row over the log through version `n`. -/
def newestWrite (entries : List (Entry V)) (table : RTDB.Core.TableRef) (h : List (Database.Slot V)) (iid : RTDB.Core.Iid)
    (n : Nat) : Write V :=
  newest ((written table h n).filterMap (keyed entries iid)).reverse

theorem the_newest_event_is_the_newest_write : ∀ n : Nat,
    newest (log (events entries table h iid) n).reverse = newestWrite entries table h iid n
  | 0 => by simp [log, newestWrite, written, batchFrames]
  | n + 1 => by
    show newest (log (events entries table h iid) n ++ events entries table h iid n).reverse =
      newest ((written table h (n + 1)).filterMap (keyed entries iid)).reverse
    rw [the_writes_are_the_log, List.filterMap_append, List.reverse_append, List.reverse_append]
    have parts : (events entries table h iid n).reverse =
        ((writesAt table h n).filterMap (keyed entries iid)).reverse ++ (marks entries iid (n + 1)).reverse :=
      List.reverse_append
    rw [parts, List.append_assoc]
    exact newest_over _ ((newest_past_markers _ _).trans (the_newest_event_is_the_newest_write n))

/-- What the reader holds at the row after these pages. -/
def held (S : V → Bool) (whole : Bool) (got : List (Nat × (Nat × Line V))) : Option V :=
  copy S whole (got.map fun x => (x.1, x.2.2)).reverse

/-- **Whoever applies every page holds the selected row, or an erase of the row is not named yet.** The row is its newest
write through the last version read, as the head of the last page reads it. -/
theorem every_page_gives_the_rows_or_an_erase_is_unnamed (S : V → Bool) (whole : Bool) (placed : Positioned 0 h)
    {through n : Nat} {got : List (Nat × (Nat × Line V))} (read : Given (events entries table h iid) through n got) :
    held S whole got = kept S ((newestWrite entries table h iid through).shown n) ∨
      ∃ c g, c ∈ written table h through ∧ goneAt entries iid c = some g ∧ g ≤ n ∧
        ∀ m, (m, Line.erase) ∈ log (events entries table h iid) through → c.1 < m → m < g := by
  have own : Own (events entries table h iid) := events_own placed
  obtain ⟨head, made, ahead, rising, _, last⟩ := the_pages_are_the_log own read
  have all : (log (events entries table h iid) through).reverse.filter (fun x => decide (x.1 ≤ through)) =
      (log (events entries table h iid) through).reverse :=
    List.filter_eq_self.2 fun x mem => decide_eq_true (below own through x (List.mem_reverse.1 mem)).2
  have same : (got.map fun x => (x.1, x.2.2)).reverse =
      served head (log (events entries table h iid) through).reverse through := by
    unfold served
    rw [all, made, List.map_reverse]
    exact congrArg List.reverse List.map_map
  have order : (log (events entries table h iid) through).reverse.Pairwise fun a b => b.1 ≤ a.1 :=
    List.pairwise_reverse.2 (rises own through)
  have row : rowAt (log (events entries table h iid) through).reverse through n =
      (newestWrite entries table h iid through).shown n := by
    unfold rowAt
    rw [all, the_newest_event_is_the_newest_write]
  have alive : ∀ q w, (q, Line.write w) ∈ (log (events entries table h iid) through).reverse →
      ∀ v, w.image = some v → S v = true → w.live v = true := by
    intro q w mem v _ _
    obtain ⟨c, _, own_⟩ := a_line_is_a_write (List.mem_reverse.1 mem)
    obtain ⟨image, line⟩ := keyed_is own_
    cases line
    rfl
  unfold held
  rw [same]
  rcases a_copy_is_exact_or_no_marker_came S whole order alive ahead rising last with exact_ | ⟨q, w, g, inside, gone, _, within, none_⟩
  · exact Or.inl (by rw [exact_, row])
  · obtain ⟨c, there, own_⟩ := a_line_is_a_write (List.mem_reverse.1 inside)
    obtain ⟨image, line⟩ := keyed_is own_
    cases line
    refine Or.inr ⟨c, g, there, gone, within, fun m marker later => ?_⟩
    have reached := (below own through _ marker).2
    exact Nat.lt_of_not_le fun above => absurd (none_ m (List.mem_reverse.2 marker) later above) (Nat.not_lt.2 reached)

/-- What the ledger keeps through head `n`: an entry hides only older versions, and a row that it hides by a unit is named by
an entry at or below the head. -/
structure Kept (entries : List (Entry V)) (iid : RTDB.Core.Iid) (n : Nat) : Prop where
  later : ∀ e, e ∈ entries → ∀ c, e.hides iid c = true → c.1 < e.version
  named : ∀ e, e ∈ entries → ∀ c, e.closes iid c = true → e.version ≤ n →
    ∃ after, after ∈ entries ∧ e.version ≤ after.version ∧ after.version ≤ n ∧ (after.names iid).isSome = true

/-- **Whoever applies every page up to the head holds the selected rows of the table, with erases and all.** -/
theorem at_the_head_every_page_gives_the_rows (S : V → Bool) (whole : Bool) (placed : Positioned 0 h) {n : Nat}
    (kept_ : Kept entries iid n) {got : List (Nat × (Nat × Line V))} (read : Given (events entries table h iid) n n got) :
    held S whole got = kept S ((newestWrite entries table h iid n).shown n) := by
  rcases every_page_gives_the_rows_or_an_erase_is_unnamed S whole placed read with exact_ | ⟨c, g, _, gone, within, none_⟩
  · exact exact_
  · obtain ⟨e, found, own⟩ := Option.map_eq_some_iff.1 gone
    subst own
    have member : e ∈ entries := List.mem_of_find?_eq_some found
    have hides : e.hides iid c = true := by simpa using List.find?_some found
    have older := kept_.later e member c hides
    have either : e.closes iid c = true ∨ e.erases iid c = true := by simpa [Entry.hides] using hides
    rcases either with closed | erased
    · obtain ⟨after, there, le, reached, named⟩ := kept_.named e member c closed within
      have marker := a_named_row_has_a_marker (table := table) (h := h) there named
        (by omega) reached
      have := none_ after.version marker (by omega)
      omega
    · have marker := an_entry_that_hides_by_name_leaves_a_marker (table := table) (h := h) member erased older within
      exact absurd (none_ e.version marker older) (Nat.lt_irrefl _)

end Ledger

#print axioms an_entry_that_hides_by_name_leaves_a_marker
#print axioms the_pages_are_the_log
#print axioms every_page_gives_the_rows_or_an_erase_is_unnamed
#print axioms at_the_head_every_page_gives_the_rows

end RTDB.Read.ErasedCopy
