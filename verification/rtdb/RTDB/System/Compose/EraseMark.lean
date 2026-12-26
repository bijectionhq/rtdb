set_option autoImplicit false

/-!
See spec/erasure.allium.

What a masking mark says of an erase ledger, as `rust/crates/erase-ledger/src/masking_mark/decision.rs` decides it. A
descendant learns of an erase from the ledger alone, and of the ledger only the entries through the mark.

* `raised_covers`: a mark that moves only when it had reached the erase before keeps an entry for every erase through it.
* `told_is_read`: so an erase that may be reported is among the entries a reader takes.
* `read_is_erase`: and each entry a reader takes is an erase of the log, whatever is stored above the mark.
* `honest_run`: a mark at no position stands over one entry at most, because an entry is written only once the mark
  reached the one before. So a mark at no position over two entries was lost and opened again.
* `put_back`: a lost mark that goes back at the newest erase, once that has its entry, covers every erase through it, and
  no reader loses an entry that it took.
* `skipped_erase`, `unmarked_report`, `unread_mark`, `reopened_mark`, `half_put_back`: one separating history for each guard.

* `opened_enters`: an entry that was opened and says what the record says enters the erase, whoever sealed it, and
  `entered_units`: so an erase that may be reported has an entry with every unit and every row of its record.
  `short_entry` and `short_rows` separate.

The premises are named where they are used. `opened` says that the entry was read back before the raise
(`publish_entry_keys`), and that it stays: an entry is create-only and goes only when it is retired. `before` says that `after` is the newest erase below the one raised, or that the state
was opened from a root, over which every erase had its entry. `exact` says that a reader's listing is the ledger: it is
strongly consistent and is read after the mark. No step of RTDB deletes a mark: only an event outside it loses one, and
`honest_run` speaks of a ledger without such an event.
-/

namespace RTDB.System.Compose.EraseMark

/-- Lean form of `reaches`. -/
def reachesTo (mark : Option Nat) (at_ : Nat) : Bool :=
  match mark with
  | some m => decide (at_ ≤ m)
  | none => false

/-- Lean form of `passes`. -/
def mayPass (mark after : Option Nat) : Bool :=
  match after with
  | some a => reachesTo mark a
  | none => true

/-- Lean form of `tells`. -/
def mayTell (mark owed : Option Nat) (at_ : Nat) : Bool :=
  reachesTo mark at_ || match owed with
    | some o => decide (o < at_)
    | none => true

/-- `erased` are the positions of the log's erases that owe an entry, `stored` those of the ledger's entries. -/
structure Ledger where
  erased : Nat → Prop
  stored : Nat → Prop
  mark : Option Nat

/-- Every erase that the mark reached has its entry. -/
def Ledger.Covered (l : Ledger) : Prop := ∀ e, l.erased e → reachesTo l.mark e = true → l.stored e

/-- A reader takes the entries through the mark. -/
def Ledger.Reads (l : Ledger) (e : Nat) : Prop := l.stored e ∧ reachesTo l.mark e = true

theorem reaches_iff {mark : Option Nat} {at_ : Nat} :
    reachesTo mark at_ = true ↔ ∃ m, mark = some m ∧ at_ ≤ m := by
  cases mark with
  | none =>
    constructor
    · intro h
      simp [reachesTo] at h
    · rintro ⟨_, same, _⟩
      cases same
  | some m =>
    constructor
    · intro h
      exact ⟨m, rfl, of_decide_eq_true h⟩
    · rintro ⟨n, same, below⟩
      cases same
      exact decide_eq_true below

theorem raised_covers {l : Ledger} {after : Option Nat} {to : Nat} (covered : l.Covered)
    (entered : l.stored to)
    (before : ∀ e, l.erased e → e < to → l.stored e ∨ ∃ a, after = some a ∧ e ≤ a)
    (may : mayPass l.mark after = true) :
    ({ l with mark := some to } : Ledger).Covered := by
  intro e erased reached
  obtain ⟨m, same, below⟩ := reaches_iff.mp reached
  have moved : some to = some m := same
  cases moved
  rcases Nat.lt_or_eq_of_le below with less | same
  · rcases before e erased less with stored | ⟨a, known, under⟩
    · exact stored
    · subst known
      have mark : reachesTo l.mark a = true := may
      obtain ⟨m, is_, high⟩ := reaches_iff.mp mark
      exact covered e erased (reaches_iff.mpr ⟨m, is_, Nat.le_trans under high⟩)
  · rw [same]
    exact entered

/-- **An erase that may be reported is read by every descendant.** `newest` says that no erase owing an entry is above
`owed`, and that without one none owes any. -/
theorem told_is_read {l : Ledger} {owed : Option Nat} {e : Nat} (covered : l.Covered) (erased : l.erased e)
    (newest : ∃ o, owed = some o ∧ e ≤ o) (may : mayTell l.mark owed e = true) : l.Reads e := by
  obtain ⟨o, same, below⟩ := newest
  subst same
  rcases Bool.or_eq_true_iff.mp may with reached | past
  · exact ⟨covered e erased reached, reached⟩
  · exact absurd (of_decide_eq_true past) (Nat.not_lt_of_le below)

/-- **Every erase at or below a published root is read by every descendant.** `folded`: an erase at or below the root was
folded by the state that asks, so it is not above `owed`, or it lies at or below the image from which that state was
opened. For such an erase this theorem spoke when that image was published. The birth root of a regional import is no such
image: it is published without this question, so `folded` fails for it. -/
theorem root_is_told {l : Ledger} {owed : Option Nat} {through : Nat} (covered : l.Covered)
    (folded : ∀ e, l.erased e → e ≤ through → l.Reads e ∨ ∃ o, owed = some o ∧ e ≤ o)
    (may : mayPass l.mark owed = true) : ∀ e, l.erased e → e ≤ through → l.Reads e := by
  intro e erased below
  rcases folded e erased below with read | ⟨o, known, under⟩
  · exact read
  · subst known
    have mark : reachesTo l.mark o = true := may
    obtain ⟨m, is_, high⟩ := reaches_iff.mp mark
    have reached : reachesTo l.mark e = true := reaches_iff.mpr ⟨m, is_, Nat.le_trans under high⟩
    exact ⟨covered e erased reached, reached⟩

/-! ## A mark that was lost -/

/-- The erase is strictly after this database's birth and no later than its told cut. -/
def ownTold (born : Option Nat) (through position : Nat) : Bool :=
  match born with
  | none => false
  | some start => decide (start < position) && decide (position ≤ through)

/-- A listed or retired entry makes the ledger nonempty even at position zero. -/
def silentErase (read known : Option Nat) : Option Nat :=
  match read with
  | none => known
  | some _ => none

/-- `source` and `latest` express the two directions of `newest_told` for the supplied catalog positions.
The comparison identifies which erase to investigate.
Completeness of the catalog is a separate premise. -/
theorem silent_loss_iff {read known born : Option Nat} {through : Nat} {named : Nat → Prop}
    (source : ∀ p, known = some p → named p ∧ ownTold born through p = true)
    (latest : ∀ p, named p → ownTold born through p = true → ∃ q, known = some q ∧ p ≤ q)
    (q : Nat) :
    silentErase read known = some q ↔
      read = none ∧ named q ∧ ownTold born through q = true ∧
        ∀ p, named p → ownTold born through p = true → p ≤ q := by
  constructor
  · intro found
    cases read with
    | some _ => simp [silentErase] at found
    | none =>
      have same : known = some q := found
      obtain ⟨member, own⟩ := source q same
      refine ⟨rfl, member, own, ?_⟩
      intro p namedP ownP
      obtain ⟨r, hr, below⟩ := latest p namedP ownP
      have eq : r = q := Option.some.inj (hr.symm.trans same)
      exact Nat.le_trans below (Nat.le_of_eq eq)
  · rintro ⟨rfl, member, own, high⟩
    obtain ⟨r, hr, below⟩ := latest q member own
    obtain ⟨namedR, ownR⟩ := source r hr
    have eq : r = q := Nat.le_antisymm (high r namedR ownR) below
    exact hr.trans (congrArg some eq)

/-- Lean form of `honest`. -/
def honestMark (mark : Option Nat) (entries : Nat) (told : Bool) : Bool :=
  mark.isSome || (decide (entries ≤ 1) && !told)

/-- Lean form of `enters`. -/
def mayEnter (mark after : Option Nat) (others : Nat) (retired : Bool) : Bool :=
  mayPass mark after && (mark.isSome || (decide (others = 0) && !retired))

/-- A register and the ledger under it: how many entries it holds, and whether it retired one. -/
structure Kept where
  mark : Option Nat
  entries : Nat
  retired : Bool

/-- What the writer and the retirement do. A ledger retires only an entry that the mark reached. -/
inductive Step : Kept → Kept → Prop
  | enter {k : Kept} (after : Option Nat) (may : mayEnter k.mark after k.entries k.retired = true) :
      Step k { k with entries := k.entries + 1 }
  | raise {k : Kept} (to : Nat) : Step k { k with mark := some to }
  | retire {k : Kept} (left : Nat) (reached : k.mark.isSome = true) :
      Step k { k with entries := left, retired := true }

inductive Run : Kept → Prop
  | opened : Run ⟨none, 0, false⟩
  | step {k k' : Kept} (run : Run k) (step : Step k k') : Run k'

theorem honest_of_some {mark : Option Nat} (entries : Nat) (told : Bool) (held : mark.isSome = true) :
    honestMark mark entries told = true := by
  cases mark with
  | some _ => rfl
  | none => cases held

theorem honest_entry {mark after : Option Nat} {others : Nat} {retired : Bool}
    (may : mayEnter mark after others retired = true) : honestMark mark (others + 1) retired = true := by
  cases mark with
  | some _ => rfl
  | none =>
    have both : (decide (others = 0) && !retired) = true := (Bool.and_eq_true_iff.mp may).2
    obtain ⟨none_, kept⟩ := Bool.and_eq_true_iff.mp both
    have empty : others = 0 := of_decide_eq_true none_
    subst empty
    exact kept

theorem honest_step {k k' : Kept} (step : Step k k') : honestMark k'.mark k'.entries k'.retired = true := by
  cases step with
  | enter after may => exact honest_entry may
  | raise to => rfl
  | retire left reached => exact honest_of_some left true reached

/-- **A mark that nobody lost is honest.** A mark at no position over two entries, or over a ledger that retired one, is
therefore refused by every reader. -/
theorem honest_run {k : Kept} (run : Run k) : honestMark k.mark k.entries k.retired = true := by
  cases run with
  | opened => rfl
  | step _ step => exact honest_step step

/-- **A mark that is put back hides no erase.** `old` is where the lost mark stood. `told`: the log shows that it had
reached every erase through `through`, from a root or from the erase that followed. `rest`: the newest erase is the only
other one, and it has its entry. `highest`: the lost mark was never raised above the newest erase. -/
theorem put_back {l : Ledger} {old : Option Nat} {through to : Nat} (was : ({ l with mark := old } : Ledger).Covered)
    (told : ∀ e, l.erased e → e ≤ through → reachesTo old e = true) (entered : l.stored to)
    (rest : ∀ e, l.erased e → e ≤ to → e ≤ through ∨ e = to) (highest : ∀ o, old = some o → o ≤ to) :
    ({ l with mark := some to } : Ledger).Covered ∧
      ∀ e, ({ l with mark := old } : Ledger).Reads e → ({ l with mark := some to } : Ledger).Reads e := by
  refine ⟨fun e erased reached => ?_, fun e read => ?_⟩
  · have low : e ≤ to := of_decide_eq_true reached
    rcases rest e erased low with below | same
    · exact was e erased (told e erased below)
    · rw [same]
      exact entered
  · obtain ⟨stored, reached⟩ := read
    obtain ⟨o, same, below⟩ := reaches_iff.mp reached
    exact ⟨stored, reaches_iff.mpr ⟨to, rfl, Nat.le_trans below (highest o same)⟩⟩

/-- What a listing gives a reader that holds the mark: `counted` takes the positions through it. -/
theorem listed_is_read {l : Ledger} {positions : List Nat} {m e : Nat} (mark : l.mark = some m)
    (exact_ : ∀ p, p ∈ positions ↔ l.stored p) :
    e ∈ positions.filter (fun p => decide (p ≤ m)) ↔ l.Reads e := by
  constructor
  · intro member
    obtain ⟨inside, below⟩ := List.mem_filter.mp member
    exact ⟨(exact_ e).mp inside, reaches_iff.mpr ⟨m, mark, of_decide_eq_true below⟩⟩
  · rintro ⟨stored, reached⟩
    obtain ⟨n, same, below⟩ := reaches_iff.mp reached
    have equal : m = n := Option.some.inj (mark.symm.trans same)
    subst equal
    exact List.mem_filter.mpr ⟨(exact_ e).mpr stored, decide_eq_true below⟩

/-- **An entry that a reader takes is an erase of the log.** `end_` is the end of the log that a quorum stored. `own`:
an entry was written for a record that its writer folded, so it is an erase of the log unless a declared loss dropped its
record, which then lay above that end. `placed`: the mark was raised only to a record at or below the end. -/
theorem read_is_erase {l : Ledger} {e end_ : Nat} (own : ∀ p, l.stored p → l.erased p ∨ end_ < p)
    (placed : ∀ m, l.mark = some m → m ≤ end_) (read : l.Reads e) : l.erased e ∧ e ≤ end_ := by
  obtain ⟨stored, reached⟩ := read
  obtain ⟨m, same, below⟩ := reaches_iff.mp reached
  have low : e ≤ end_ := Nat.le_trans below (placed m same)
  exact ⟨(own e stored).resolve_right (Nat.not_lt_of_le low), low⟩

/-! ## What the entry says -/

/-- What an erase's record says: its time, its erase operations, the digests of the units it closed and, for each
table in order, the digest of the rows it names there. -/
@[ext] structure Act where
  time : Nat
  operations : List Nat
  units : List Nat
  rows : List Nat

/-- The ledger over what its entries say. An erase is stored when its entry says what its record says. -/
def ledgerOf (erased : Nat → Prop) (entry : Nat → Option Act) (record : Nat → Act) (mark : Option Nat) : Ledger :=
  ⟨erased, fun e => entry e = some (record e), mark⟩

/-- **What the raise checked is what `raised_covers` asks.** `time`, `operations` are what `operations.rs` compares.
`units` and `rows` are what `closes_the_record` compares. That equal digests stand for equal rows is a premise of the
caller: SHA-256 has no collision. The rows of the entry are those that a reader takes from its pages, whatever their form. -/
theorem opened_enters {erased : Nat → Prop} {entry : Nat → Option Act} {record : Nat → Act} {mark : Option Nat}
    {to : Nat} {act : Act} (opened : entry to = some act) (time : (record to).time = act.time)
    (operations : (record to).operations = act.operations) (units : (record to).units = act.units)
    (rows : (record to).rows = act.rows) : (ledgerOf erased entry record mark).stored to := by
  have same : act = record to := Act.ext time.symm operations.symm units.symm rows.symm
  show entry to = some (record to)
  rw [opened, same]

/-- **An erase that may be reported has an entry that closes every unit and names every row of its record**, at or below the
mark. -/
theorem entered_units {erased : Nat → Prop} {entry : Nat → Option Act} {record : Nat → Act} {mark owed : Option Nat}
    {e : Nat} (covered : (ledgerOf erased entry record mark).Covered) (was : erased e)
    (newest : ∃ o, owed = some o ∧ e ≤ o) (may : mayTell mark owed e = true) :
    (∃ act, entry e = some act ∧ act.units = (record e).units ∧ act.rows = (record e).rows) ∧
      reachesTo mark e = true := by
  obtain ⟨stored, reached⟩ := told_is_read (l := ledgerOf erased entry record mark) covered was newest may
  exact ⟨⟨record e, stored, rfl, rfl⟩, reached⟩

/-! ## One history for each guard -/

/-- The record at five closed the units one and two. The standing entry has its time and its operations, and closes unit
one alone. Without the comparison of the units it would be raised, and no reader would learn of unit two. -/
theorem short_entry :
    let record : Nat → Act := fun _ => ⟨50, [0], [1, 2], []⟩
    let entry : Nat → Option Act := fun e => if e = 5 then some ⟨50, [0], [1], []⟩ else none
    ¬ (ledgerOf (fun e => e = 5) entry record none).stored 5 := by
  intro record entry stored
  have same : (some ⟨50, [0], [1], []⟩ : Option Act) = some ⟨50, [0], [1, 2], []⟩ := stored
  have units : (some [1] : Option (List Nat)) = some [1, 2] := congrArg (Option.map Act.units) same
  exact absurd units (by decide)

/-- The record at five named rows in two tables. The standing entry agrees in everything else and names those of the first
alone. Without the comparison of the rows it would be raised, and the others would come back in every descendant. -/
theorem short_rows :
    let record : Nat → Act := fun _ => ⟨50, [0], [], [1, 2]⟩
    let entry : Nat → Option Act := fun e => if e = 5 then some ⟨50, [0], [], [1]⟩ else none
    ¬ (ledgerOf (fun e => e = 5) entry record none).stored 5 := by
  intro record entry stored
  have same : (some ⟨50, [0], [], [1]⟩ : Option Act) = some ⟨50, [0], [], [1, 2]⟩ := stored
  have rows : (some [1] : Option (List Nat)) = some [1, 2] := congrArg (Option.map Act.rows) same
  exact absurd rows (by decide)

/-- The erases at five and seven committed. The ledger has the entry of seven, and that of five was never written. -/
def hole (mark : Option Nat) : Ledger := ⟨fun e => e = 5 ∨ e = 7, fun e => e = 7, mark⟩

/-- The mark at three may not move to seven over the erase at five. If it did, a reader would miss an erase through its
mark. -/
theorem skipped_erase :
    mayPass (some 3) (some 5) = false ∧ mayPass (some 3) none = true ∧
      (hole (some 3)).Covered ∧ ¬ (hole (some 7)).Covered := by
  refine ⟨by decide, by decide, ?_, fun covered => ?_⟩
  · intro e erased reached
    have low : e ≤ 3 := of_decide_eq_true reached
    rcases erased with same | same
    · rw [same] at low
      exact absurd low (by decide)
    · exact same
  · have stored : (5 : Nat) = 7 := covered 5 (Or.inl rfl) (by decide)
    exact absurd stored (by decide)

/-- The entry of the erase at five is stored and the mark is not raised. A status that reported the erase now would
report one that no reader takes. -/
theorem unmarked_report :
    mayTell none (some 5) 5 = false ∧ ¬ (⟨fun e => e = 5, fun e => e = 5, none⟩ : Ledger).Reads 5 :=
  ⟨by decide, fun read => absurd read.2 (by decide)⟩

/-- The erase at five committed and its mark is not raised. A root at nine may not be published. The rule of a status would
let it pass. The state opened from that root folded no erase, so it owes none, and it would report the erase at five, which
no reader takes. -/
theorem unmarked_root :
    mayPass none (some 5) = false ∧ mayTell none (some 5) 9 = true ∧ mayTell none none 5 = true ∧
      ¬ (⟨fun e => e = 5, fun e => e = 5, none⟩ : Ledger).Reads 5 :=
  ⟨by decide, by decide, by decide, fun read => absurd read.2 (by decide)⟩

/-- The erase at five committed. The entry at seven was stored for a record that a declared loss dropped. -/
def stray : Ledger := ⟨fun e => e = 5, fun e => e = 5 ∨ e = 7, some 5⟩

/-- A reader that took all entries would hide rows for the erase at seven. Through the mark it takes none above five. -/
theorem unread_mark : stray.stored 7 ∧ ¬ stray.erased 7 ∧ ¬ stray.Reads 7 ∧ stray.Reads 5 := by
  refine ⟨Or.inr rfl, fun same => ?_, fun read => absurd read.2 (by decide), Or.inl rfl, by decide⟩
  have wrong : (7 : Nat) = 5 := same
  exact absurd wrong (by decide)

/-- The erases at five and seven were told and the mark was lost. A writer that opened a new one at no position would leave
it over two entries. A reader would take neither, and that mark is one that no run leaves. -/
theorem reopened_mark :
    honestMark none 2 false = false ∧ honestMark none 1 false = true ∧ honestMark none 0 true = false ∧
      mayEnter none none 1 false = false ∧
      ¬ (⟨fun e => e = 5 ∨ e = 7, fun e => e = 5 ∨ e = 7, none⟩ : Ledger).Reads 5 :=
  ⟨by decide, by decide, by decide, by decide, fun read => absurd read.2 (by decide)⟩

/-- The same two erases. The log shows only that the one at five was told. A mark put back there takes the erase at seven
away from a reader that had it, though its caller has the answer. -/
theorem half_put_back :
    (⟨fun e => e = 5 ∨ e = 7, fun e => e = 5 ∨ e = 7, some 7⟩ : Ledger).Reads 7 ∧
      ¬ (⟨fun e => e = 5 ∨ e = 7, fun e => e = 5 ∨ e = 7, some 5⟩ : Ledger).Reads 7 :=
  ⟨⟨Or.inr rfl, by decide⟩, fun read => absurd read.2 (by decide)⟩

#print axioms raised_covers
#print axioms silent_loss_iff
#print axioms honest_run
#print axioms put_back
#print axioms told_is_read
#print axioms root_is_told
#print axioms read_is_erase
#print axioms opened_enters
#print axioms entered_units

end RTDB.System.Compose.EraseMark
