import RTDB.System.Multi.SuccessionTokens

/-!
# The rows that a replay shows

See spec/writer.allium.

`SuccessionTokens.Replay` says which records a replay takes. This module says which rows its head then shows, from the
contracts of the functions that fold one record. A row is a position and a table: all rows that one record writes in one
table count as one. The batch times are one more table.

`Folds` is one record on one node. Its cases are the Verus contracts of RTDB, joined by reading, since the link emitter
translates no head:

- `decision`: staging a record writes its rows, all at its own position (`verification/verus/root_cover/written.rs`
  `rows_stand_at_their_record`), and `install::install` puts them after the rows of each table, once
  (`verification/verus/live_install`).
- `file`: a file record moves the flushed position of a table to a cut below its own position, and a live row leaves only
  for a file (`verification/verus/root_cover/laws.rs` `published_at`). `behind` rests on `written.rs` `froze`: the tail of
  the writer held each such row.
- `rewrite`: any other record keeps the live rows. It takes a row out of the files only if it lets that row go (`let_go`).

What follows:

- `Folds.supplies`: each such step has the five clauses that Bijection's `AcknowledgedSurvives.ReplayStep` asks of RTDB.
- `Run.shows`: after a run, every row of the log through the head is live or in a file, unless a record let it go. No live
  row stands twice, and none is above the head.
- `serving_shows`, `acknowledged_row`: a writer that serves shows this at a head no lower than the acknowledged end.
- `skipped`, `twice`, `early`, `unfrozen`: a program that skips a record, installs one twice, shows its head before the
  end, or counts a row as flushed that no file holds does not have `Shows`. `gap_refused`, `repeat_refused` and
  `early_refused` are the guards that stop the first three in production.

Limits. `lets` is a premise: it says which record lets which row go, and no law here says when one may. A merge leaves a row
out only for one of seven reasons that its job granted (`RTDB.Repr.Account`, `catalog/src/account.rs`), and the catalog
checks the counts of the reasons, not the rows. What a restore or the end of a table takes away is read in the source.
`reached`, that the replay went as far as the image, is a premise of `serving_shows` as well. `Visited::replayed` supplies
it.

That no row of a table is live and in a file at once is `every_version_counts_once` in `verification/verus/root_cover/laws.rs`
and not said here. A batch time can be both, between its file record and the last one of its group. What a row holds is not
said either: that both nodes write equal rows is `written.rs` `equal_records_give_equal_rows`. `Shows` at the image's cut is a
premise of a run. `rooted` gives it for a complete root, which has no live row.
-/

set_option autoImplicit false

namespace RTDB.System.Multi.ReplayedRows

open SuccessionTokens

/-- A position and a table. -/
abbrev Row := Nat × Nat

/-- What a node holds: its live rows in order, the rows of its files, and how far each table counts as flushed. -/
structure Head where
  live : List Row
  filed : Row → Prop
  flushed : Nat → Nat

/-- The record at the row's position writes its table. `said p` lists the tables of the record at `p`. -/
def Wrote (said : Nat → List Nat) (q : Row) : Prop := q.2 ∈ said q.1

/-- A record of the log through `n` let the row go. `lets p q` says that the record at `p` does. -/
def LetGo (lets : Nat → Row → Prop) (n : Nat) (q : Row) : Prop := ∃ p, p ≤ n ∧ lets p q

/-- What a record let go stays let go. -/
theorem LetGo.moved {lets : Nat → Row → Prop} {m n : Nat} {q : Row} (left : LetGo lets m q) (up : m ≤ n) :
    LetGo lets n q := by
  obtain ⟨p, low, taken⟩ := left
  exact ⟨p, Nat.le_trans low up, taken⟩

/-- One record at `p`, folded. Only a `rewrite` takes a row out of the files, and only one that it lets go itself. -/
inductive Folds (said : Nat → List Nat) (lets : Nat → Row → Prop) (p : Nat) (h h' : Head) : Prop
  | decision (live : h'.live = h.live ++ (said p).map (fun t => (p, t)))
      (files : ∀ q, h.filed q → h'.filed q) (marks : ∀ t, h'.flushed t = h.flushed t)
  | file (quiet : said p = []) (stays : h'.live.Sublist h.live)
      (leaves : ∀ q ∈ h.live, q ∈ h'.live ∨ h'.filed q) (files : ∀ q, h.filed q → h'.filed q)
      (marks : ∀ t, h'.flushed t = h.flushed t ∨ h'.flushed t < p)
      (behind : ∀ q ∈ h.live, q.1 ≤ h'.flushed q.2 → h'.filed q)
  | rewrite (quiet : said p = []) (live : h'.live = h.live) (files : ∀ q, h.filed q → h'.filed q ∨ lets p q)
      (marks : ∀ t, h'.flushed t = h.flushed t)

/-- What a head at `n` shows. -/
structure Shows (said : Nat → List Nat) (gone : Nat → Row → Prop) (n : Nat) (h : Head) : Prop where
  rows : ∀ q, Wrote said q → q.1 ≤ n → q ∈ h.live ∨ h.filed q ∨ gone n q
  once : h.live.Pairwise (fun a b => a ≠ b)
  within : ∀ q ∈ h.live, Wrote said q ∧ q.1 ≤ n
  marks : ∀ t, h.flushed t ≤ n
  behind : ∀ q, Wrote said q → q.1 ≤ h.flushed q.2 → h.filed q ∨ gone n q

/-- The clauses of Bijection's `ReplayStep`, for the records of `(n, n']`. -/
structure Supplied (said : Nat → List Nat) (gone : Nat → Row → Prop) (n n' : Nat) (h h' : Head) : Prop where
  kept : ∀ q, h.filed q → h'.filed q ∨ gone n' q
  stays : ∀ q, q.1 ≤ n → Wrote said q → q ∈ h.live → q ∈ h'.live ∨ h'.filed q ∨ gone n' q
  adds : ∀ q, n < q.1 → q.1 ≤ n' → Wrote said q → q ∈ h'.live ∨ h'.filed q ∨ gone n' q
  marks : ∀ t, h'.flushed t ≤ n'
  behind : ∀ q, q.1 ≤ h'.flushed q.2 → Wrote said q → (q ∈ h.live ∨ n < q.1) → h'.filed q ∨ gone n' q

section Steps

variable {said : Nat → List Nat} {lets : Nat → Row → Prop} {n : Nat} {h h' : Head}

/-- A record without rows writes none. -/
theorem quiet_wrote {p : Nat} {q : Row} (quiet : said p = []) (same : q.1 = p) : ¬ Wrote said q := by
  intro wrote
  unfold Wrote at wrote
  rw [same, quiet] at wrote
  exact absurd wrote (by simp)

/-- **The contracts of one record give each clause that Bijection asks of a step.** -/
theorem Folds.supplies (was : Shows said (LetGo lets) n h) (step : Folds said lets (n + 1) h h') :
    Supplied said (LetGo lets) n (n + 1) h h' := by
  have up : n ≤ n + 1 := Nat.le_succ n
  have low : ∀ t, h.flushed t ≤ n := was.marks
  cases step with
  | decision live files marks =>
    refine ⟨fun q held => Or.inl (files q held), fun q _ _ there => Or.inl ?_, fun q high top wrote => Or.inl ?_,
      fun t => ?_, fun q under wrote _ => ?_⟩
    · rw [live]
      exact List.mem_append.mpr (Or.inl there)
    · have same : q.1 = n + 1 := Nat.le_antisymm top high
      have member : q.2 ∈ said (n + 1) := by
        rw [← same]
        exact wrote
      rw [live]
      exact List.mem_append.mpr (Or.inr (List.mem_map.mpr ⟨q.2, member, Prod.ext same.symm rfl⟩))
    · rw [marks t]
      exact Nat.le_trans (low t) up
    · rw [marks q.2] at under
      rcases was.behind q wrote under with held | left
      · exact Or.inl (files q held)
      · exact Or.inr (left.moved up)
  | file quiet stays leaves files marks behind =>
    have flat : ∀ t, h'.flushed t ≤ n := by
      intro t
      rcases marks t with same | less
      · rw [same]
        exact low t
      · exact Nat.le_of_lt_succ less
    refine ⟨fun q held => Or.inl (files q held), fun q _ _ there => ?_, fun q high top wrote => ?_,
      fun t => Nat.le_trans (flat t) up, fun q under _ which => ?_⟩
    · rcases leaves q there with still | held
      · exact Or.inl still
      · exact Or.inr (Or.inl held)
    · exact absurd wrote (quiet_wrote quiet (Nat.le_antisymm top high))
    · rcases which with there | high
      · exact Or.inl (behind q there under)
      · exact absurd (Nat.le_trans under (flat q.2)) (Nat.not_le_of_lt high)
  | rewrite quiet live files marks =>
    have kept : ∀ q, h.filed q → h'.filed q ∨ LetGo lets (n + 1) q := by
      intro q held
      rcases files q held with still | taken
      · exact Or.inl still
      · exact Or.inr ⟨n + 1, Nat.le_refl (n + 1), taken⟩
    refine ⟨kept, fun q _ _ there => Or.inl ?_, fun q high top wrote => ?_, fun t => ?_, fun q under wrote _ => ?_⟩
    · rw [live]
      exact there
    · exact absurd wrote (quiet_wrote quiet (Nat.le_antisymm top high))
    · rw [marks t]
      exact Nat.le_trans (low t) up
    · rw [marks q.2] at under
      rcases was.behind q wrote under with held | left
      · exact kept q held
      · exact Or.inr (left.moved up)

/-- One more record keeps the head right. -/
theorem Shows.next (single : ∀ p, (said p).Pairwise (fun a b => a ≠ b))
    (was : Shows said (LetGo lets) n h) (step : Folds said lets (n + 1) h h') : Shows said (LetGo lets) (n + 1) h' := by
  have up : n ≤ n + 1 := Nat.le_succ n
  have given := step.supplies was
  have thin : h'.live.Pairwise (fun a b => a ≠ b) ∧ ∀ q ∈ h'.live, Wrote said q ∧ q.1 ≤ n + 1 := by
    cases step with
    | decision live files marks =>
      rw [live]
      constructor
      · refine List.pairwise_append.mpr ⟨was.once, List.pairwise_map.mpr ?_, fun a there b new same => ?_⟩
        · exact (single (n + 1)).imp (fun apart same => apart (congrArg Prod.snd same))
        · obtain ⟨t, _, made⟩ := List.mem_map.mp new
          have top : a.1 = n + 1 := congrArg Prod.fst (same.trans made.symm)
          have under := (was.within a there).2
          omega
      · intro q member
        rcases List.mem_append.mp member with there | new
        · exact ⟨(was.within q there).1, Nat.le_trans (was.within q there).2 up⟩
        · obtain ⟨t, listed, made⟩ := List.mem_map.mp new
          rw [← made]
          exact ⟨listed, Nat.le_refl (n + 1)⟩
    | file quiet stays leaves files marks behind =>
      exact ⟨was.once.sublist stays, fun q member =>
        ⟨(was.within q (stays.subset member)).1, Nat.le_trans (was.within q (stays.subset member)).2 up⟩⟩
    | rewrite quiet live files marks =>
      rw [live]
      exact ⟨was.once, fun q member => ⟨(was.within q member).1, Nat.le_trans (was.within q member).2 up⟩⟩
  refine ⟨fun q wrote top => ?_, thin.1, thin.2, given.marks, fun q wrote under => ?_⟩
  · by_cases old : q.1 ≤ n
    · rcases was.rows q wrote old with there | held | left
      · exact given.stays q old wrote there
      · exact Or.inr (given.kept q held)
      · exact Or.inr (Or.inr (left.moved up))
    · exact given.adds q (Nat.lt_of_not_le old) top wrote
  · by_cases old : q.1 ≤ n
    · rcases was.rows q wrote old with there | held | left
      · exact given.behind q under wrote (Or.inl there)
      · exact given.kept q held
      · exact Or.inr (left.moved up)
    · exact given.behind q under wrote (Or.inr (Nat.lt_of_not_le old))

/-- A complete root: no live row, every row through its cut in a file, and no table flushed above it. -/
theorem rooted {cut : Nat} (empty : h.live = [])
    (filed : ∀ q, Wrote said q → q.1 ≤ cut → h.filed q ∨ LetGo lets cut q)
    (marks : ∀ t, h.flushed t ≤ cut) : Shows said (LetGo lets) cut h where
  rows := fun q wrote low => Or.inr (filed q wrote low)
  once := by
    rw [empty]
    exact List.Pairwise.nil
  within := by
    intro q member
    rw [empty] at member
    exact absurd member (by simp)
  marks := marks
  behind := fun q wrote under => filed q wrote (Nat.le_trans under (marks q.2))

end Steps

/-! ## A whole replay -/

/-- A run of a node: it opens an image, passes over the records that the image holds, and folds each later one. Only
`Visited.next` gives a position. -/
inductive Run (said : Nat → List Nat) (lets : Nat → Row → Prop) (start image : Nat) : Visited → Head → Prop
  | opened {v : Visited} {h : Head} (formed : Visited.opened start image = some v)
      (root : Shows said (LetGo lets) image h) :
      Run said lets start image v h
  | held {v w : Visited} {h : Head} {p epoch : Nat} (before : Run said lets start image v h)
      (formed : v.next p epoch = some w) (under : p ≤ image) : Run said lets start image w h
  | folded {v w : Visited} {h h' : Head} {p epoch : Nat} (before : Run said lets start image v h)
      (formed : v.next p epoch = some w) (above : image < p) (step : Folds said lets p h h') :
      Run said lets start image w h'

section Runs

variable {said : Nat → List Nat} {lets : Nat → Row → Prop} {start image : Nat} {v : Visited} {h : Head}

/-- **A replay shows every row of the log through its head**, each live row once, unless a record let it go. -/
theorem Run.shows (single : ∀ p, (said p).Pairwise (fun a b => a ≠ b)) (run : Run said lets start image v h) :
    Shows said (LetGo lets) (max image v.head) h := by
  induction run with
  | @opened v h formed root =>
    have facts := Visited.opened_some formed
    have tip : v.head = start := congrArg Visited.head facts.2
    rw [tip, Nat.max_eq_left facts.1]
    exact root
  | @held v w h p epoch before formed under ih =>
    have facts := Visited.next_some formed
    have tip : w.head = p := congrArg Visited.head facts.2
    have place : p = v.head + 1 := facts.1.1
    have low : v.head ≤ image := by omega
    rw [Nat.max_eq_left low] at ih
    rw [tip, Nat.max_eq_left under]
    exact ih
  | @folded v w h h' p epoch before formed above step ih =>
    have facts := Visited.next_some formed
    have tip : w.head = p := congrArg Visited.head facts.2
    have place : p = v.head + 1 := facts.1.1
    have high : image ≤ v.head := by omega
    rw [Nat.max_eq_right high] at ih
    rw [tip, Nat.max_eq_right (Nat.le_of_lt above), place]
    rw [place] at step
    exact ih.next single step

/-- A serving writer shows this at its head, and that head is not below the acknowledged end. -/
theorem serving_shows (single : ∀ p, (said p).Pairwise (fun a b => a ≠ b)) (run : Run said lets start image v h)
    (reached : image ≤ v.head) {acknowledged last : Nat} {installed : Option Nat} {k : Kept}
    (keeps : kept acknowledged installed last = .ok k) {writerEpoch floor : Nat} {s : Serving}
    (formed : k.serving writerEpoch v.epoch v.head floor = some s) :
    Shows said (LetGo lets) s.head h ∧ acknowledged ≤ s.head := by
  have facts := serving_some.1 formed
  have bounds := kept_ok.1 keeps
  have top : s.head = v.head := facts.2.2.trans facts.1.1.symm
  have tip : s.head = last := facts.2.2.trans bounds.2.2
  have shown := run.shows single
  rw [Nat.max_eq_right reached] at shown
  constructor
  · rw [top]
    exact shown
  · rw [tip]
    exact bounds.1.1

/-- **An acknowledged row is shown after recovery**, live or from a file, unless a record of the log let it go. -/
theorem acknowledged_row (single : ∀ p, (said p).Pairwise (fun a b => a ≠ b)) (run : Run said lets start image v h)
    (reached : image ≤ v.head) {acknowledged last : Nat} {installed : Option Nat} {k : Kept}
    (keeps : kept acknowledged installed last = .ok k) {writerEpoch floor : Nat} {s : Serving}
    (formed : k.serving writerEpoch v.epoch v.head floor = some s) {q : Row} (wrote : Wrote said q)
    (told : q.1 ≤ acknowledged) : q ∈ h.live ∨ h.filed q ∨ LetGo lets s.head q := by
  have shown := serving_shows single run reached keeps formed
  exact shown.1.rows q wrote (Nat.le_trans told shown.2)

end Runs

/-! ## Separating cases -/

/-- Each record writes the table zero. -/
def each : Nat → List Nat := fun _ => [0]

/-- No record lets a row go. -/
def never : Nat → Row → Prop := fun _ _ => False

/-- A head with these live rows and no file. -/
def bare (live : List Row) (flushed : Nat) : Head := ⟨live, fun _ => False, fun _ => flushed⟩

theorem each_wrote (p : Nat) : Wrote each (p, 0) := by
  show (0 : Nat) ∈ [0]
  exact List.mem_singleton.mpr rfl

theorem lacks {live : List Row} {n p flushed : Nat} (low : p ≤ n) (absent : (p, 0) ∉ live) :
    ¬ Shows each never n (bare live flushed) := by
  intro shown
  rcases shown.rows (p, 0) (each_wrote p) low with there | filed | left
  · exact absent there
  · exact filed
  · exact left

/-- A replay that skipped the record at two. -/
theorem skipped : ¬ Shows each never 3 (bare [(1, 0), (3, 0)] 0) := by
  have low : 2 ≤ 3 := by decide
  have absent : ((2, 0) : Row) ∉ ([(1, 0), (3, 0)] : List Row) := by decide
  exact lacks low absent

/-- A head shown at one while the log ends at two. -/
theorem early : ¬ Shows each never 2 (bare [(1, 0)] 0) := by
  have low : 2 ≤ 2 := by decide
  have absent : ((2, 0) : Row) ∉ ([(1, 0)] : List Row) := by decide
  exact lacks low absent

/-- A replay that installed the record at one twice. -/
theorem twice : ¬ Shows each never 1 (bare [(1, 0), (1, 0)] 0) := by
  intro shown
  have once : ([(1, 0), (1, 0)] : List Row).Pairwise (fun a b => a ≠ b) := shown.once
  exact (List.pairwise_cons.mp once).1 (1, 0) (List.mem_singleton.mpr rfl) rfl

/-- A table that counts the row at one as flushed when no file holds it. The row is still live, and the next absorption
drops it. -/
theorem unfrozen : ¬ Shows each never 1 (bare [(1, 0)] 1) := by
  intro shown
  rcases shown.behind (1, 0) (each_wrote 1) (Nat.le_refl 1) with filed | left
  · exact filed
  · exact left

/-- The visit refuses a record that it already took. A skipped one is `gap_refused`. -/
theorem repeat_refused {v : Visited} {epoch : Nat} : v.next v.head epoch = none :=
  gap_refused (Nat.ne_of_lt (Nat.lt_succ_self v.head))

/-- No token forms for a replay that stopped before the end. -/
theorem early_refused {k : Kept} {writerEpoch prefixEpoch prefixHead floor : Nat} (before : prefixHead ≠ k.head) :
    k.serving writerEpoch prefixEpoch prefixHead floor = none := by
  unfold Kept.serving
  exact ite_eq_right (fun ok => before ok.1)

end RTDB.System.Multi.ReplayedRows
