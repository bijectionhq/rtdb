import RTDB.Read.EraseNotice

set_option autoImplicit false

/-!
# RTDB.Read.SeriesCopy

See spec/read.allium.

What a reader holds who follows a table of instant series. An erase of a sample leaves no marker with a key, as it does for a
row. Two things stand for it. The table has one mark, the version of the newest erase that took a sample of it, and a page that
would pass the mark ends the feed (`erase_notice`). An edit over an erased sample is told as an address without a key
(`names_series`), and then the reader compares his copy with a read.

* `a_copy_is_exact_or_the_reader_reads_again`: at each address of a sample he holds the sample of the table, or he was told to
  compare, or the mark lies above the head of his last read, and his feed ends there.
* `a_reader_past_the_mark_is_exact_or_compares`: so once his pages reach the head that served them, the feed has ended or only
  the first two are left.
* `one_mark_covers_each_erase`: the table keeps no mark of an older erase, and a page can pass its version in silence. The
  newest mark lies at or above it and ends the feed later.
* `a_reader_compares_only_beside_an_erase`: a page that no erase touched gives a copy without a second read.
* `a_named_edit_beside_an_erase_has_a_standing_sample`: so a series is named beside an erase only where a sample of it is still
  there to read.

`named` is that of `rtdb_typed::changes::told`, linked by the area `feed_told`. `EraseNotice.notice` is what the contract of
`erase_notice` states.

## The range

* One address, which is a place, a series and an instant, and a reader who asks for its place. He reads every row, or he reads
  the label of each edit. An edit takes samples under its own label only, because the judge refuses any other
  (`require_series_labels`), so no edit that he is not told of takes a sample that he reads.
  A reader of labels gets no address without a key: his feed ends there, and he reads again.
* A read starts the copy over (`old` and `m`). It follows each end of a feed: the mark, an expired cursor, a restore, and
  a cursor that names an edit by its address, as an earlier build wrote it. A mark between the cap of a
  restore and its marker ends the feed of a reader at the cap. A mark above the marker ends it once the pages after the marker
  reach it (`one_mark_covers_each_erase`, and Verus `feed_end`). The judge refuses a drop of such a table. A reader who starts empty has `old = []`, and `m` is the head of his first page. The mark does not end that
  page, because each of its edits is served by a head that holds the erase.
* A reader who opens a feed at any cursor and holds nothing (`ChangesOpen.holds_nothing`) has `old = []` too, and `m` is the head
  that the server saw when the feed opened. A mark at or below `m` ends no page, and a mark above it ends the feed (`open_`).
  `bound` is why: `open_window` refuses a page at a head below `m`. He knows nothing of an address whose last edit lies at or
  below his cursor, and what he holds of the others is what `follow` gives. An edit without a key ends the feed of a reader
  of labels here as well.
* A sample that expires stays in the copy, as a row does, until an edit removes it. A read judges the expiry at its own time.

## What stays an assumption

| Premise | Where it comes from |
| --- | --- |
| `rising`, `bound` | As in `Read.FeedCopy`: a page is served by a head at or above its end, and a later page by the same head or a later one. |
| `marked` | Read: each erase of a sample moves the mark of its table to its version (`InstantSeriesManifest::erased_at`). A mark never falls, and it goes only when the floor of the feed has passed it, and then each cursor below it has expired. |
| the edits | Read: `collect_touches` gives each edit of `manifest.events` in the window, in the order of the submission, and refuses a cursor below the oldest one. |
| what an edit sees | Read: `altered`, `erased` and `stands` are of the head that serves the page (`RemovalSeen`), and an edit that is not named gives an address without a key. |
| `asked`, `holder` | Read: a page that would pass the mark asks `erase_notice` with no name of a row, and ends on its answer. A reader who can have read a sample of the table reads its label or may have read it (`reads_erased_sample`). |
| an erased put | Read: a sample that an erase took does not uncover the one that it had replaced. |
-/

namespace RTDB.Read.SeriesCopy

variable {V : Type}

/-- An edit that shows no sample is told with its series. -/
def named (altered erased stands : Bool) : Bool := !altered && (stands || !erased)

/-- What a head sees of an edit that shows no sample. -/
structure Seen where
  /-- An erase took the key of the edit. -/
  altered : Bool
  /-- An erase took a sample that the edit removed, or a sample of the table since the edit. -/
  erased : Bool
  /-- A sample that the edit removed is in the history, and no erase reached it. -/
  stands : Bool

def Seen.told (seen : Seen) : Bool := named seen.altered seen.erased seen.stands

/-- One edit as it concerns one address. `seen` is what each head sees of it. -/
inductive Edit (V : Type) where
  /-- A sample at the address, and the version of the erase that takes it. -/
  | put (v : V) (gone : Option Nat)
  /-- A removal of a point or a span that covers the address. -/
  | remove (seen : Nat → Seen)
  /-- An edit of another address. -/
  | elsewhere (seen : Nat → Seen)

def taken (gone : Option Nat) (n : Nat) : Bool :=
  match gone with
  | some g => decide (g ≤ n)
  | none => false

/-- The sample of the table at the address, over edits newest first, as head `n` reads it. -/
def stands (n : Nat) : List (Edit V) → Option V
  | [] => none
  | .put v gone :: _ => if taken gone n then none else some v
  | .remove _ :: _ => none
  | .elsewhere _ :: older => stands n older

/-- What the reader holds at the address, and whether he was told to compare. Each edit comes with the head that served it. -/
def follow (start : Option V) : List (Nat × Edit V) → Option V × Bool
  | [] => (start, false)
  | (h, .put v gone) :: older =>
    if taken gone h then ((follow start older).1, true) else (some v, (follow start older).2)
  | (h, .remove seen) :: older =>
    if (seen h).told then (none, (follow start older).2) else ((follow start older).1, true)
  | (h, .elsewhere seen) :: older => ((follow start older).1, (follow start older).2 || !(seen h).told)

/-- An erase after head `m` and through head `n` takes a sample of the address. -/
def Lost (m n : Nat) (log : List (Edit V)) : Prop := ∃ v g, Edit.put v (some g) ∈ log ∧ m < g ∧ g ≤ n

theorem lost_later {m n k : Nat} {log : List (Edit V)} (le : n ≤ k) : Lost m n log → Lost m k log
  | ⟨v, g, inside, above, within⟩ => ⟨v, g, inside, above, Nat.le_trans within le⟩

theorem lost_under {m n : Nat} {log : List (Edit V)} (e : Edit V) : Lost m n log → Lost m n (e :: log)
  | ⟨v, g, inside, above, within⟩ => ⟨v, g, List.mem_cons_of_mem _ inside, above, within⟩

/-- A later head reads the same sample, or an erase took it since. -/
theorem stands_later {m h n : Nat} (mh : m ≤ h) (hn : h ≤ n) : ∀ log : List (Edit V),
    stands h log = stands n log ∨ Lost m n log
  | [] => Or.inl rfl
  | .remove _ :: _ => Or.inl rfl
  | .elsewhere _ :: older => by
    rcases stands_later mh hn older with same | lost
    · exact Or.inl same
    · exact Or.inr (lost_under _ lost)
  | .put v none :: _ => Or.inl rfl
  | .put v (some g) :: _ => by
    by_cases early : g ≤ h
    · exact Or.inl (by simp [stands, taken, early, Nat.le_trans early hn])
    · by_cases due : g ≤ n
      · exact Or.inr ⟨v, g, List.mem_cons_self, by omega, due⟩
      · exact Or.inl (by simp [stands, taken, early, due])

/-- **The copy is exact, or the reader was told to compare, or an erase took a sample since he was given it.** -/
theorem exact_or_compares_or_lost (old : List (Edit V)) (m : Nat) : ∀ (events : List (Nat × Edit V)) (n : Nat),
    (events.Pairwise fun a b => b.1 ≤ a.1) → (∀ x, x ∈ events → m ≤ x.1 ∧ x.1 ≤ n) → m ≤ n →
    (follow (stands m old) events).2 = true ∨
      (follow (stands m old) events).1 = stands n (events.map Prod.snd ++ old) ∨ Lost m n (events.map Prod.snd ++ old)
  | [], _, _, _, le => Or.inr (stands_later (Nat.le_refl m) le old)
  | (h, e) :: rest, n, rising, bound, _ => by
    obtain ⟨first, order⟩ := List.pairwise_cons.1 rising
    obtain ⟨low, high⟩ := bound (h, e) List.mem_cons_self
    have before := exact_or_compares_or_lost old m rest h order
      (fun x mem => ⟨(bound x (List.mem_cons_of_mem _ mem)).1, first x mem⟩) low
    have now : (follow (stands m old) ((h, e) :: rest)).2 = true ∨
        (follow (stands m old) ((h, e) :: rest)).1 = stands h (e :: (rest.map Prod.snd ++ old)) ∨
          Lost m h (e :: (rest.map Prod.snd ++ old)) := by
      rcases before with compares | exact_ | lost
      · refine Or.inl ?_
        cases e with
        | put v gone => cases hides : taken gone h <;> simp [follow, hides, compares]
        | remove seen => cases names : (seen h).told <;> simp [follow, names, compares]
        | elsewhere seen => simp [follow, compares]
      · cases e with
        | put v gone =>
          cases hides : taken gone h with
          | true => exact Or.inl (by simp [follow, hides])
          | false => exact Or.inr (Or.inl (by simp [follow, stands, hides]))
        | remove seen =>
          cases names : (seen h).told with
          | true => exact Or.inr (Or.inl (by simp [follow, stands, names]))
          | false => exact Or.inl (by simp [follow, names])
        | elsewhere seen => exact Or.inr (Or.inl exact_)
      · exact Or.inr (Or.inr (lost_under e lost))
    rcases now with compares | exact_ | lost
    · exact Or.inl compares
    · rcases stands_later low high (e :: (rest.map Prod.snd ++ old)) with same | lost
      · exact Or.inr (Or.inl (exact_.trans same))
      · exact Or.inr (Or.inr lost)
    · exact Or.inr (Or.inr (lost_later high lost))

/-- **The newest mark of the table covers each erase of a sample.** An older erase needs none of its own. -/
theorem one_mark_covers_each_erase {log : List (Edit V)} {m n mark : Nat}
    (marked : ∀ v g, Edit.put v (some g) ∈ log → g ≤ n → g ≤ mark ∧ mark ≤ n) (lost : Lost m n log) : m < mark ∧ mark ≤ n := by
  obtain ⟨v, g, inside, above, within⟩ := lost
  obtain ⟨least, held⟩ := marked v g inside within
  exact ⟨Nat.lt_of_lt_of_le above least, held⟩

/-- **A reader holds the sample of the table, or was told to compare, or his feed ends at the mark.** `m` is the head of his last
read, `n` the head of his last page, and `mark` the mark of the table there. -/
theorem a_copy_is_exact_or_the_reader_reads_again {old : List (Edit V)} {events : List (Nat × Edit V)} {m n mark : Nat}
    (rising : events.Pairwise fun a b => b.1 ≤ a.1) (bound : ∀ x, x ∈ events → m ≤ x.1 ∧ x.1 ≤ n) (le : m ≤ n)
    (marked : ∀ v g, Edit.put v (some g) ∈ events.map Prod.snd ++ old → g ≤ n → g ≤ mark ∧ mark ≤ n) :
    (follow (stands m old) events).2 = true ∨ (follow (stands m old) events).1 = stands n (events.map Prod.snd ++ old) ∨
      (m < mark ∧ mark ≤ n) := by
  rcases exact_or_compares_or_lost old m events n rising bound le with compares | exact_ | lost
  · exact Or.inl compares
  · exact Or.inr (Or.inl exact_)
  · exact Or.inr (Or.inr (one_mark_covers_each_erase marked lost))

/-- **A feed that reached its head and did not end** leaves an exact copy, or a reader who compares. `asked` says that a page
passes the mark only where `erase_notice` does not end the feed, and `holder` that the reader may hold a sample. -/
theorem a_reader_past_the_mark_is_exact_or_compares {old : List (Edit V)} {events : List (Nat × Edit V)} {m n mark : Nat}
    (rising : events.Pairwise fun a b => b.1 ≤ a.1) (bound : ∀ x, x ∈ events → m ≤ x.1 ∧ x.1 ≤ n) (le : m ≤ n)
    (marked : ∀ v g, Edit.put v (some g) ∈ events.map Prod.snd ++ old → g ≤ n → g ≤ mark ∧ mark ≤ n)
    {reads mayRead : Bool} (asked : m < mark → mark ≤ n → EraseNotice.notice reads mayRead false false ≠ .ended)
    (holder : EraseNotice.mayHold reads mayRead false = true) :
    (follow (stands m old) events).2 = true ∨ (follow (stands m old) events).1 = stands n (events.map Prod.snd ++ old) := by
  rcases a_copy_is_exact_or_the_reader_reads_again rising bound le marked with compares | exact_ | ends
  · exact Or.inl compares
  · exact Or.inr exact_
  · exact (asked ends.1 ends.2 (by simp [EraseNotice.notice, EraseNotice.shows, holder])).elim

theorem an_edit_beside_no_erase_is_named {seen : Seen} (kept : seen.altered = false) (none_ : seen.erased = false) :
    seen.told = true := by
  simp [Seen.told, named, kept, none_]

/-- **An edit beside an erase is named only where a sample that it removed still stands.** -/
theorem a_named_edit_beside_an_erase_has_a_standing_sample {seen : Seen} (told : seen.told = true) (beside : seen.erased = true) :
    seen.altered = false ∧ seen.stands = true := by
  simpa [Seen.told, named, beside] using told

/-- Head `h` sees no erase at the edit. -/
def Untouched (h : Nat) : Edit V → Prop
  | .put _ gone => taken gone h = false
  | .remove seen => (seen h).altered = false ∧ (seen h).erased = false
  | .elsewhere seen => (seen h).altered = false ∧ (seen h).erased = false

/-- **A reader compares only beside an erase.** -/
theorem a_reader_compares_only_beside_an_erase (start : Option V) : ∀ events : List (Nat × Edit V),
    (∀ x, x ∈ events → Untouched x.1 x.2) → (follow start events).2 = false
  | [], _ => rfl
  | (h, e) :: rest, untouched => by
    have before := a_reader_compares_only_beside_an_erase start rest fun x mem => untouched x (List.mem_cons_of_mem _ mem)
    have here : Untouched h e := untouched (h, e) List.mem_cons_self
    cases e with
    | put v gone =>
      have shown : taken gone h = false := here
      simp [follow, shown, before]
    | remove seen =>
      have both : (seen h).altered = false ∧ (seen h).erased = false := here
      simp [follow, an_edit_beside_no_erase_is_named both.1 both.2, before]
    | elsewhere seen =>
      have both : (seen h).altered = false ∧ (seen h).erased = false := here
      simp [follow, an_edit_beside_no_erase_is_named both.1 both.2, before]

/-! ## Controls -/

/-- Sample `1` is read, sample `2` replaces it, and an erase at version 5 takes `2`. A page of head 5 gives an address without a
key. The reader still holds `1`, which the table has no more, and only the comparison says so. -/
theorem an_erased_put_leaves_the_old_sample_in_the_copy :
    follow (stands 1 [Edit.put 1 none]) [(5, .put 2 (some 5))] = (some 1, true) ∧
      stands 5 [Edit.put 2 (some 5), .put 1 none] = none := by
  decide

/-- Sample `1` is read by head 1 and erased at version 5. No edit follows, so without the mark nothing tells of it. -/
theorem without_the_mark_an_erase_is_silent :
    follow (stands 1 [Edit.put 1 (some 5)]) [] = (some 1, false) ∧ stands 5 [Edit.put 1 (some 5)] = none := by
  decide

#print axioms a_copy_is_exact_or_the_reader_reads_again
#print axioms one_mark_covers_each_erase
#print axioms a_reader_past_the_mark_is_exact_or_compares
#print axioms a_named_edit_beside_an_erase_has_a_standing_sample
#print axioms a_reader_compares_only_beside_an_erase

end RTDB.Read.SeriesCopy
