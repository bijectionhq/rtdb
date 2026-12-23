import RTDB.System.Compose.FeedCopy
import RTDB.Read.EraseNotice

set_option autoImplicit false

/-!
# RTDB.Read.ScopedCopy

See spec/read.allium.

What a reader of some labels holds who follows the scoped feed (`ServingScope::changes`), and what he may learn at most. A batch
names the labels of the rows that it writes, ends and erases, or it names the unknown label, which meets every scope. The feed
looks at the batches that name a label of the scope and at no other. The scope knows a cut by a number: it counts those batches.

* `a_scope_holds_its_rows_or_ends`: he holds at each key the row that he may read. The one exception is an erase of an image
  that he may hold, and his feed ends there.
* `one_number_one_table`: two cuts with one number show the scope the same rows.
* `a_scope_learns_no_more_than_the_veiled_log` and `the_veiled_log_has_the_same_numbers`: in a veiled log each image under a
  label outside the scope is gone, and of the names of a batch only one thing is left: whether it meets the scope. The feed and
  the numbers are the same over it. So this is the most that he learns: the images that he may read, and that a batch met his
  scope. A batch that names the unknown label tells him that something happened, where nothing of his has changed. No page and
  no number depends on a label, a value or an erase of a row outside his scope.

`Read.EraseNotice.one_position_one_snapshot` has the numbers without the erases that a later head holds.

## The range

* One key of a table with a label column, without valid time. The typed feeds do not count by number. For a reader of labels
  they have `Read.FeedCopy` and `Read.FeedAdmits`, with a selection that includes what his labels admit.
* A drop is an end of the feed, as an erase is: it names the unknown label, so it has a number of its own
  (`an_unknown_label_meets_each_scope`), and the page before it ends below that number (`ServingScope::drop_end`). A drop that an
  earlier build recorded names no label. The scope passes it, so a reader from before it keeps the rows, and `named` does not hold.
* No restore lies between the cuts. The count starts again at the record of a restore, above every number given before
  (`typed/src/changes/scoped_number.rs`), and a cursor that the restore undid is refused.

## What stays an assumption

| Premise | Where it comes from |
| --- | --- |
| `Named.wrote` | Read: a put names the label that it writes. |
| `Named.ended` | Read: `ended_labels` reads the labels of the images that stand at the base of the decision, and `ends_unknown_labels` names the unknown label where it cannot read them. |
| `recorded` | Read: an erase names the label of each version that it takes, or the unknown label. For the erase of an ancestor no batch names them, and there the feed ends for every reader of labels (`Remains::Unknown`). |
| `told` | Read: `ServingScope::changes` turns an image that the scope may not read, or that an erase hides, into a delete, and gives no row where neither the image nor its predecessor can be read. |
-/

namespace RTDB.Read.ScopedCopy

open RTDB.Read.FeedCopy (Write never)
open RTDB.Read.EraseNotice (seen)

variable {L V : Type} [DecidableEq L]

/-- One batch at its version: the labels that it names, `none` for the unknown one, and what it did to the key. -/
structure Batch (L V : Type) where
  at_ : Nat
  names : List (Option L)
  write : Option (Write (L × V))

def reads (read : List L) (l : L) : Bool := decide (l ∈ read)

/-- `BatchScope::meets`: an unknown label meets each scope that reads any label. -/
def met (read : List L) : Option L → Bool
  | none => !read.isEmpty
  | some l => decide (l ∈ read)

def meets (read : List L) (b : Batch L V) : Bool := b.names.any (met read)

/-- The newest write of the key, over batches newest first. -/
def newest : List (Batch L V) → Write (L × V)
  | [] => never
  | b :: older => b.write.getD (newest older)

/-- What the feed gives of one write: the image that it closes and the one that it opens, if the scope may read either. -/
def say (meet : Bool) (was now : Option V) (rest : List (Option V × Option V)) : List (Option V × Option V) :=
  match meet, was, now with
  | false, _, _ => rest
  | true, none, none => rest
  | true, some u, now => (some u, now) :: rest
  | true, none, some v => (none, some v) :: rest

/-- What the feed gives of the key, newest first. Each batch comes with the head that served it, and `old` are the batches
below the cursor. -/
def told (read : List L) (old : List (Batch L V)) : List (Nat × Batch L V) → List (Option V × Option V)
  | [] => []
  | (h, b) :: rest =>
    match b.write with
    | some w => say (meets read b) (seen (reads read) ((newest (rest.map Prod.snd ++ old)).shown h))
        (seen (reads read) (w.shown h)) (told read old rest)
    | none => told read old rest

/-- What a reader holds who held `start` and applies these. -/
def hold (start : Option V) : List (Option V × Option V) → Option V
  | [] => start
  | (_, now) :: _ => now

/-- What a batch owes for its write over `p`, the write before it. -/
structure Named (b : Batch L V) (p : Write (L × V)) : Prop where
  wrote : ∀ w l v, b.write = some w → w.image = some (l, v) → some l ∈ b.names ∨ none ∈ b.names
  ended : ∀ l v, b.write.isSome = true → p.image = some (l, v) → p.hidden b.at_ = false → some l ∈ b.names ∨ none ∈ b.names

def NamedAll (old : List (Batch L V)) : List (Batch L V) → Prop
  | [] => True
  | b :: rest => Named b (newest (rest ++ old)) ∧ NamedAll old rest

/-! ## One batch -/

omit [DecidableEq L] in
theorem nonempty {read : List L} {l : L} (mem : l ∈ read) : (!read.isEmpty) = true := by
  cases held : read with
  | nil =>
    rw [held] at mem
    exact absurd mem List.not_mem_nil
  | cons _ _ => rfl

theorem named_meets {read : List L} {b : Batch L V} {l : L} (name : some l ∈ b.names ∨ none ∈ b.names)
    (may : reads read l = true) : meets read b = true := by
  rcases name with own | unknown
  · exact List.any_eq_true.2 ⟨some l, own, may⟩
  · exact List.any_eq_true.2 ⟨none, unknown, nonempty (of_decide_eq_true may)⟩

omit [DecidableEq L] in
theorem shown_image {w : Write (L × V)} {n : Nat} {x : L × V} (shows : w.shown n = some x) :
    w.image = some x ∧ w.hidden n = false := by
  cases hides : w.hidden n with
  | true => simp [Write.shown, hides] at shows
  | false => exact ⟨by simpa [Write.shown, hides] using shows, rfl⟩

omit [DecidableEq L] in
theorem standing_before {w : Write (L × V)} {m n : Nat} (le : m ≤ n) (stands : w.hidden n = false) : w.hidden m = false := by
  cases gone : w.gone with
  | none => simp [Write.hidden, gone]
  | some g =>
    have late : ¬ g ≤ n := by simpa [Write.hidden, gone] using stands
    have later : m < g := by omega
    simp [Write.hidden, gone, later]

theorem unseen {read : List L} {x : Option (L × V)} (no : ∀ l v, x = some (l, v) → reads read l = false) :
    seen (reads read) x = none := by
  cases x with
  | none => rfl
  | some row =>
    obtain ⟨l, v⟩ := row
    simp [seen, no l v rfl]

/-- A batch that meets no label of the scope writes and replaces nothing that the scope may read. -/
theorem passed {read : List L} {b : Batch L V} {p w : Write (L × V)} {h : Nat} (named : Named b p) (wrote : b.write = some w)
    (le : b.at_ ≤ h) (other : meets read b = false) :
    seen (reads read) (w.shown h) = none ∧ seen (reads read) (p.shown h) = none := by
  constructor
  · refine unseen fun l v shows => ?_
    cases may : reads read l with
    | false => rfl
    | true =>
      have meet := named_meets (named.wrote w l v wrote (shown_image shows).1) may
      rw [other] at meet
      cases meet
  · refine unseen fun l v shows => ?_
    cases may : reads read l with
    | false => rfl
    | true =>
      obtain ⟨image, stands⟩ := shown_image shows
      have meet := named_meets (named.ended l v (by simp [wrote]) image (standing_before le stands)) may
      rw [other] at meet
      cases meet

/-! ## The copy -/

/-- An image that the scope may read, and that an erase after the head `m` and through the head `n` takes. -/
def Due (read : List L) (m n : Nat) (log : List (Batch L V)) : Prop :=
  ∃ b w l v g, b ∈ log ∧ b.write = some w ∧ w.image = some (l, v) ∧ reads read l = true ∧ w.gone = some g ∧ m < g ∧ g ≤ n

omit [DecidableEq L] in
theorem newest_batch : ∀ {log : List (Batch L V)} {x : L × V}, (newest log).image = some x →
    ∃ b, b ∈ log ∧ b.write = some (newest log)
  | [], _, image => by simp [newest, never] at image
  | b :: older, x, image => by
    cases wrote : b.write with
    | some w => exact ⟨b, List.mem_cons_self, by simp [newest, wrote]⟩
    | none =>
      have same : newest (b :: older) = newest older := by simp [newest, wrote]
      rw [same] at image ⊢
      obtain ⟨b', inside, own⟩ := newest_batch image
      exact ⟨b', List.mem_cons_of_mem _ inside, own⟩

theorem seen_later {read : List L} {m h n : Nat} {log : List (Batch L V)} (mh : m ≤ h) (hn : h ≤ n) :
    seen (reads read) ((newest log).shown h) = seen (reads read) ((newest log).shown n) ∨ Due read m n log := by
  cases gone : (newest log).gone with
  | none => exact Or.inl (by simp [Write.shown, Write.hidden, gone])
  | some g =>
    by_cases early : g ≤ h
    · exact Or.inl (by simp [Write.shown, Write.hidden, gone, early, Nat.le_trans early hn])
    · by_cases due : g ≤ n
      · cases image : (newest log).image with
        | none => exact Or.inl (by simp [Write.shown, image])
        | some row =>
          obtain ⟨l, v⟩ := row
          cases may : reads read l with
          | false =>
            have no : ∀ k, seen (reads read) ((newest log).shown k) = none := fun k => unseen fun l' v' shows => by
              have same := (shown_image shows).1
              rw [image] at same
              cases same
              exact may
            exact Or.inl (by rw [no h, no n])
          | true =>
            obtain ⟨b, inside, wrote⟩ := newest_batch image
            exact Or.inr ⟨b, newest log, l, v, g, inside, wrote, image, may, gone, by omega, due⟩
      · exact Or.inl (by simp [Write.shown, Write.hidden, gone, early, due])

/-- Over the batches that a reader was given, each by a head no older than the one before. He read the table from head `m`. -/
theorem heard_or_due (read : List L) (old : List (Batch L V)) (m : Nat) : ∀ (events : List (Nat × Batch L V)) (n : Nat),
    (events.Pairwise fun a b => b.1 ≤ a.1) → (∀ x, x ∈ events → m ≤ x.1 ∧ x.1 ≤ n ∧ x.2.at_ ≤ x.1) → m ≤ n →
    NamedAll old (events.map Prod.snd) →
    hold (seen (reads read) ((newest old).shown m)) (told read old events) =
        seen (reads read) ((newest (events.map Prod.snd ++ old)).shown n) ∨
      Due read m n (events.map Prod.snd ++ old)
  | [], _, _, _, le, _ => seen_later (Nat.le_refl m) le
  | (h, b) :: rest, n, rising, bound, _, named => by
    obtain ⟨first, order⟩ := List.pairwise_cons.1 rising
    obtain ⟨low, high, own⟩ := bound (h, b) List.mem_cons_self
    obtain ⟨names, tail⟩ := named
    have before := heard_or_due read old m rest h order (fun x mem => by
      have held := bound x (List.mem_cons_of_mem _ mem)
      exact ⟨held.1, first x mem, held.2.2⟩) low tail
    have now : hold (seen (reads read) ((newest old).shown m)) (told read old ((h, b) :: rest)) =
          seen (reads read) ((newest (b :: (rest.map Prod.snd ++ old))).shown h) ∨
        Due read m h (b :: (rest.map Prod.snd ++ old)) := by
      rcases before with exact_ | ⟨b', w, l, v, g, inside, more⟩
      · refine Or.inl ?_
        cases wrote : b.write with
        | none =>
          have same : newest (b :: (rest.map Prod.snd ++ old)) = newest (rest.map Prod.snd ++ old) := by simp [newest, wrote]
          have quiet : told read old ((h, b) :: rest) = told read old rest := by simp only [told, wrote]
          rw [same, quiet]
          exact exact_
        | some w =>
          have same : newest (b :: (rest.map Prod.snd ++ old)) = w := by simp [newest, wrote]
          have said : told read old ((h, b) :: rest) =
              say (meets read b) (seen (reads read) ((newest (rest.map Prod.snd ++ old)).shown h))
                (seen (reads read) (w.shown h)) (told read old rest) := by simp only [told, wrote]
          rw [same, said]
          cases meet : meets read b with
          | false =>
            obtain ⟨new, was⟩ := passed names wrote own meet
            rw [new]
            exact exact_.trans was
          | true =>
            cases was : seen (reads read) ((newest (rest.map Prod.snd ++ old)).shown h) with
            | some u => cases seen (reads read) (w.shown h) <;> rfl
            | none =>
              cases new : seen (reads read) (w.shown h) with
              | some v => rfl
              | none => exact exact_.trans was
      · exact Or.inr ⟨b', w, l, v, g, List.mem_cons_of_mem _ inside, more⟩
    rcases now with exact_ | ⟨b', w, l, v, g, inside, wrote, image, may, gone, above, within⟩
    · rcases seen_later (read := read) (log := b :: (rest.map Prod.snd ++ old)) low high with same | due
      · exact Or.inl (exact_.trans same)
      · exact Or.inr due
    · exact Or.inr ⟨b', w, l, v, g, inside, wrote, image, may, gone, above, Nat.le_trans within high⟩

/-- **A reader of labels holds the rows that he may read, or his feed ends at an erase.** `ends g` says that the batch at `g` is
an erase that names a label of the scope, and the feed ends there with the answer of an expired cursor. -/
theorem a_scope_holds_its_rows_or_ends (read : List L) {old : List (Batch L V)} {m n : Nat} {events : List (Nat × Batch L V)}
    {ends : Nat → Bool} (rising : events.Pairwise fun a b => b.1 ≤ a.1)
    (bound : ∀ x, x ∈ events → m ≤ x.1 ∧ x.1 ≤ n ∧ x.2.at_ ≤ x.1) (le : m ≤ n) (named : NamedAll old (events.map Prod.snd))
    (recorded : ∀ b w l v g, b ∈ events.map Prod.snd ++ old → b.write = some w → w.image = some (l, v) →
      reads read l = true → w.gone = some g → ends g = true) :
    hold (seen (reads read) ((newest old).shown m)) (told read old events) =
        seen (reads read) ((newest (events.map Prod.snd ++ old)).shown n) ∨
      ∃ g, m < g ∧ g ≤ n ∧ ends g = true := by
  rcases heard_or_due read old m events n rising bound le named with exact_ | ⟨b, w, l, v, g, inside, wrote, image, may, gone, above, within⟩
  · exact Or.inl exact_
  · exact Or.inr ⟨g, above, within, recorded b w l v g inside wrote image may gone⟩

/-! ## The number of a scope -/

/-- `scoped_number` over the batches above the newest restore record. -/
def number (restored : Nat) (read : List L) (log : List (Batch L V)) : Nat := restored + log.countP (meets read)

theorem silent {read : List L} {old : List (Batch L V)} {n : Nat} : ∀ {later : List (Batch L V)},
    (∀ b, b ∈ later → b.at_ ≤ n ∧ meets read b = false) → NamedAll old later →
    seen (reads read) ((newest (later ++ old)).shown n) = seen (reads read) ((newest old).shown n)
  | [], _, _ => rfl
  | b :: rest, other, named => by
    obtain ⟨names, tail⟩ := named
    obtain ⟨le, meet⟩ := other b List.mem_cons_self
    have before := silent (n := n) (fun x mem => other x (List.mem_cons_of_mem _ mem)) tail
    rw [← before]
    cases wrote : b.write with
    | none =>
      have same : newest (b :: rest ++ old) = newest (rest ++ old) := by simp [newest, wrote]
      rw [same]
    | some w =>
      have same : newest (b :: rest ++ old) = w := by simp [newest, wrote]
      obtain ⟨new, was⟩ := passed names wrote le meet
      rw [same, new, was]

/-- **One number, one table**: two cuts that the scope knows by one number show it the same rows, as any one head reads them. -/
theorem one_number_one_table {read : List L} {old later : List (Batch L V)} {restored n : Nat}
    (same : number restored read (later ++ old) = number restored read old) (within : ∀ b, b ∈ later → b.at_ ≤ n)
    (named : NamedAll old later) :
    seen (reads read) ((newest (later ++ old)).shown n) = seen (reads read) ((newest old).shown n) := by
  have none_ : later.countP (meets read) = 0 := by
    unfold number at same
    rw [List.countP_append] at same
    omega
  refine silent (fun b mem => ⟨within b mem, ?_⟩) named
  exact Bool.eq_false_iff.2 (List.countP_eq_zero.1 none_ b mem)

/-- A drop names the unknown label, so it has a number of its own in each scope that reads a label. -/
theorem an_unknown_label_meets_each_scope {read : List L} {l : L} (some_ : l ∈ read) (b : Batch L V) (unknown : none ∈ b.names)
    (restored : Nat) (old : List (Batch L V)) : number restored read (b :: old) = number restored read old + 1 := by
  have meet : meets read b = true := List.any_eq_true.2 ⟨none, unknown, nonempty some_⟩
  unfold number
  rw [List.countP_cons_of_pos meet]
  omega

/-! ## What a scope learns -/

/-- A write as the scope may know it. -/
def veilWrite (read : List L) (w : Write (L × V)) : Write (L × V) :=
  match w.image with
  | some (l, _) => if reads read l then w else never
  | none => never

/-- A batch as the scope may know it: its version, whether it meets the scope, and an image that the scope may read. -/
def veil (read : List L) (b : Batch L V) : Batch L V :=
  { at_ := b.at_, names := if meets read b then [none] else [], write := b.write.map (veilWrite read) }

theorem seen_veil (read : List L) (w : Write (L × V)) (n : Nat) :
    seen (reads read) ((veilWrite read w).shown n) = seen (reads read) (w.shown n) := by
  cases image : w.image with
  | none =>
    have left : veilWrite read w = never := by simp [veilWrite, image]
    have none_ : seen (reads read) (w.shown n) = none := unseen fun l v shows => by
      have same := (shown_image shows).1
      rw [image] at same
      cases same
    rw [left]
    exact none_.symm
  | some row =>
    obtain ⟨l, v⟩ := row
    cases may : reads read l with
    | true =>
      have left : veilWrite read w = w := by simp [veilWrite, image, may]
      rw [left]
    | false =>
      have left : veilWrite read w = never := by simp [veilWrite, image, may]
      have none_ : seen (reads read) (w.shown n) = none := unseen fun l' v' shows => by
        have same := (shown_image shows).1
        rw [image] at same
        cases same
        exact may
      rw [left]
      exact none_.symm

theorem meets_veil (read : List L) (b : Batch L V) : meets read (veil read b) = meets read b := by
  cases meet : meets read b with
  | false =>
    have names : (veil read b).names = [] := by simp [veil, meet]
    exact (congrArg (fun names => names.any (met read)) names).trans rfl
  | true =>
    have names : (veil read b).names = [none] := by simp [veil, meet]
    have full : (!read.isEmpty) = true := by
      unfold meets at meet
      obtain ⟨name, _, holds⟩ := List.any_eq_true.1 meet
      cases name with
      | none => exact holds
      | some l => exact nonempty (of_decide_eq_true holds)
    exact (congrArg (fun names => names.any (met read)) names).trans ((Bool.or_false _).trans full)

theorem newest_veil (read : List L) : ∀ log : List (Batch L V), newest (log.map (veil read)) = veilWrite read (newest log)
  | [] => rfl
  | b :: older => by
    have before := newest_veil read older
    cases wrote : b.write with
    | none => simp [newest, veil, wrote, before]
    | some w => simp [newest, veil, wrote]

/-- **The feed of a scope is the feed of the veiled log.** -/
theorem a_scope_learns_no_more_than_the_veiled_log (read : List L) (old : List (Batch L V)) :
    ∀ events : List (Nat × Batch L V),
      told read (old.map (veil read)) (events.map fun x => (x.1, veil read x.2)) = told read old events
  | [] => rfl
  | (h, b) :: rest => by
    have before := a_scope_learns_no_more_than_the_veiled_log read old rest
    have joined : (rest.map fun x => (x.1, veil read x.2)).map Prod.snd ++ old.map (veil read) =
        (rest.map Prod.snd ++ old).map (veil read) := by simp [List.map_append, Function.comp_def]
    show told read (old.map (veil read)) ((h, veil read b) :: rest.map fun x => (x.1, veil read x.2)) = _
    cases wrote : b.write with
    | none =>
      have veiled : (veil read b).write = none := by simp [veil, wrote]
      simp only [told, veiled, wrote]
      exact before
    | some w =>
      have veiled : (veil read b).write = some (veilWrite read w) := by simp [veil, wrote]
      simp only [told, veiled, wrote]
      rw [meets_veil, joined, newest_veil, seen_veil read (newest (rest.map Prod.snd ++ old)) h, seen_veil read w h, before]

theorem the_veiled_log_has_the_same_numbers (restored : Nat) (read : List L) : ∀ log : List (Batch L V),
    number restored read (log.map (veil read)) = number restored read log
  | [] => rfl
  | b :: older => by
    have before := the_veiled_log_has_the_same_numbers restored read older
    have same : (older.map (veil read)).countP (meets read) = older.countP (meets read) := Nat.add_left_cancel before
    unfold number
    rw [List.map_cons, List.countP_cons, List.countP_cons, meets_veil, same]

#print axioms a_scope_holds_its_rows_or_ends
#print axioms one_number_one_table
#print axioms an_unknown_label_meets_each_scope
#print axioms a_scope_learns_no_more_than_the_veiled_log
#print axioms the_veiled_log_has_the_same_numbers

end RTDB.Read.ScopedCopy
