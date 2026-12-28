import RTDB.Contract.Observations

set_option autoImplicit false

/-!
# RTDB's behavioral contract

Import this module alone.
A client supplies the meaning of its transactions and queries in `Schema`.
`Laws run` states the safety obligations for one database identity, including ordinary crashes and failover.
A declared loss ends that identity.
`Fork` and `DeclaredLoss` relate separate identities.

These are explicit hypotheses on observed runs.
No assumption about an implementation enters Lean's environment.
The corresponding guarantees and their environmental premises are in spec/rtdb.allium.
-/

namespace RTDB.Contract

/-- A row or change and the erasure units protecting it.
Units are scoped to a database family. -/
structure Protected (Value : Type) where
  units : List Nat
  value : Value

def Protected.visible {Value : Type} (retired : List Nat) (item : Protected Value) : Bool :=
  item.units.all fun unit => decide (unit ∉ retired)

/-- A decision publishes all its changes and retirements at one position. -/
structure Effect (Change : Type) where
  changes : List (Protected Change)
  retires : List Nat

/-- A question can include the valid time, range, predicate and the transaction's earlier local edits.
The decision function sees only its request and the answers at one snapshot. -/
structure Schema where
  Key : Type
  Request : Type
  Question : Type
  Value : Type
  Change : Type
  horizon : Key → Option Int
  key : Request → Option Key
  asks : Request → Question → Prop
  decide : Request → (Question → List (Protected Value)) → Option (Effect Change)
  update : (Question → List (Protected Value)) → Effect Change → Question → List (Protected Value)

inductive Entry (s : Schema) where
  | commit (key : Option s.Key) (effect : Effect s.Change)
  | restore (cap : Nat)
  | control

/-- The basis is the cut read by the transaction.
The position identifies its single atomic publication. -/
structure Transaction (s : Schema) where
  request : s.Request
  readAt : Nat
  before : Nat
  basis : Nat
  position : Nat
  effect : Effect s.Change

/-- Observations indexed by time on one line of history.
History and state are reference values for proofs.
Only admitted observations such as `Run.read` and `watch` describe what a caller can retrieve.
The logical history retains the identity of a commit even when its contents can no longer be served.
The mask is current at admission, including for a read of an older cut. -/
structure Run (s : Schema) where
  database : Nat
  family : Nat
  history : Nat → List (Entry s)
  floor : Nat → Nat
  retired : Nat → List Nat
  state : Nat → s.Question → List (Protected s.Value)
  reader : (t : Nat) → Read.Reader (history t)
  committed : Nat → Transaction s → Prop
  acknowledged : Nat → Nat → Prop
  decisions : Nat → Submit.Decisions s.Key s.horizon
  timeline : Time.Line
  archive : Nat → Archive.History Nat
  watch : Nat → (s.Change → Bool) → Nat → Nat → Watch.Answer s.Change
  recovered : Nat → Nat → (s.Question → List (Protected s.Value)) → Prop
  settled : Nat → Nat → Prop
  inventory : Nat → Erasure.Inventory Nat Nat
  liveKey : Nat → Nat → Prop
  ended : Nat → Prop

variable {s : Schema}

def Run.recoverable (run : Run s) (t unit : Nat) : Prop :=
  (run.inventory t).recoverable (run.liveKey t) unit

/-- Positions are one-based, so birth can never be mistaken for the first commit. -/
def Run.entry (run : Run s) (t : Nat) : Nat → Option (Entry s)
  | 0 => none
  | p + 1 => (run.history t)[p]?

def Run.snapshot (run : Run s) (t cut : Nat) (q : s.Question) : List (Protected s.Value) :=
  (run.state cut q).filter (Protected.visible (run.retired t))

def Run.read (run : Run s) (t : Nat) (bound : Read.Bound) (q : s.Question) :
    Option (List (Protected s.Value)) :=
  ((run.reader t).select (run.floor t) bound).map fun cut => run.snapshot t cut q

def Run.Undone (run : Run s) (t cut : Nat) : Prop :=
  ∃ cap marker, run.entry t marker = some (.restore cap) ∧ cap < cut ∧ cut < marker

/-- A serial decision must reproduce all answers at its predecessor, including negative and range answers.
The state changes once, even for a transaction that retires several units. -/
structure Serializable (run : Run s) (t : Nat) (tx : Transaction s) : Prop where
  ordered : tx.readAt ≤ tx.before ∧ tx.before < t
  available : tx.basis ≤ (run.history tx.readAt).length
  published : (run.history t).length = tx.position
  predecessor : tx.position = (run.history tx.before).length + 1
  retained : run.floor tx.before ≤ tx.basis
  earlier : tx.basis < tx.position
  standing : ¬ run.Undone tx.before tx.basis
  answers : ∀ q, s.asks tx.request q →
    run.snapshot tx.readAt tx.basis q = run.snapshot tx.before (tx.position - 1) q
  proposed : s.decide tx.request (run.snapshot tx.readAt tx.basis) = some tx.effect
  decided : s.decide tx.request (run.snapshot tx.before (tx.position - 1)) = some tx.effect
  recorded : run.entry t tx.position = some (.commit (s.key tx.request) tx.effect)
  atomic : run.state tx.position = s.update (run.snapshot tx.before (tx.position - 1)) tx.effect
  retires : ∀ unit ∈ tx.effect.retires, unit ∈ run.retired t
  excludes : ∀ change ∈ tx.effect.changes, Protected.visible (run.retired t) change = true

namespace Watch

/-- Rebuild the ordered batches for the selected interval.
Filtering preserves multiplicity, even when two changes are equal. -/
def batches (run : Run s) (t : Nat) (selected : s.Change → Bool) (after stop : Nat) :
    List (Nat × List s.Change) :=
  (List.range' (after + 1) (stop - after)).filterMap fun p =>
    match run.entry t p with
    | some (.commit _ effect) =>
      let kept := (effect.changes.filter fun c =>
        Protected.visible (run.retired t) c && selected c.value).map (fun c => c.value)
      if kept.isEmpty then none else some (p, kept)
    | some (.restore _) | some .control | none => none

/-- The cursor advances by whole commits.
A page cannot jump over a restore, even if none of its changes matched. -/
structure Page (run : Run s) (t : Nat) (selected : s.Change → Bool) (after through stop : Nat)
    (commits : List (Nat × List s.Change)) : Prop where
  kept : run.floor t ≤ after
  monotone : after ≤ stop
  bounded : stop ≤ through ∧ stop ≤ (run.history t).length
  progress : after < min through (run.history t).length → after < stop
  ordered : (commits.map Prod.fst).Pairwise (· < ·)
  interval : ∀ batch ∈ commits, after < batch.1 ∧ batch.1 ≤ stop
  complete : commits = batches run t selected after stop
  clear : ∀ cap marker, run.entry t marker = some (.restore cap) → after < marker → stop ≤ cap

structure Laws (run : Run s) : Prop where
  expired {t after : Nat} : after < run.floor t →
    ∀ selected through, run.watch t selected after through = .expired
  reset {t cap marker after : Nat} : run.floor t ≤ after → run.entry t marker = some (.restore cap) →
    cap ≤ after → after < marker → ∀ selected through, ∃ c m,
      run.watch t selected after through = .restored c m
  expired_only {t after through : Nat} {selected : s.Change → Bool} :
    run.watch t selected after through = .expired → after < run.floor t
  restored {t after through cap marker : Nat} {selected : s.Change → Bool} :
    run.watch t selected after through = .restored cap marker →
      run.entry t marker = some (.restore cap) ∧ cap ≤ after ∧ after < marker
  page {t after through stop : Nat} {selected : s.Change → Bool} {commits : List (Nat × List s.Change)} :
    run.watch t selected after through = .page stop commits → Page run t selected after through stop commits

theorem consecutive_pages_are_disjoint {run : Run s} (laws : Laws run)
    {t u after through stop next last : Nat} {selected : s.Change → Bool}
    {xs ys : List (Nat × List s.Change)} (first : run.watch t selected after through = .page stop xs)
    (second : run.watch u selected stop next = .page last ys) :
    after ≤ stop ∧ stop ≤ last ∧ ∀ x ∈ xs, ∀ y ∈ ys, x.1 < y.1 := by
  have a := laws.page first
  have b := laws.page second
  exact ⟨a.monotone, b.monotone, fun x hx y hy => Nat.lt_of_le_of_lt (a.interval x hx).2 (b.interval y hy).1⟩

end Watch

/-- A restore appends a marker on the same line.
Only the view rewinds.
The history, retry evidence and family retirements remain subject to the same laws. -/
structure Restore (run : Run s) (t cap marker : Nat) : Prop where
  before : cap < marker
  standing : ¬ run.Undone t cap
  retained : run.floor t ≤ cap
  recorded : run.entry t marker = some (.restore cap)
  rewound : ∀ u, t ≤ u → run.snapshot u marker = run.snapshot u cap

structure Laws (run : Run s) : Prop where
  grows {t u : Nat} : t ≤ u → run.history t <+: run.history u
  retention {t u : Nat} : t ≤ u → run.floor t ≤ run.floor u
  floor_bounded (t : Nat) : run.floor t ≤ (run.history t).length
  serializable {t : Nat} {tx : Transaction s} : run.committed t tx → Serializable run t tx
  origin {t p : Nat} {key : Option s.Key} {effect : Effect s.Change} :
    run.entry t p = some (.commit key effect) →
      ∃ u tx, u ≤ t ∧ run.committed u tx ∧ tx.position = p ∧ s.key tx.request = key ∧ tx.effect = effect
  control {t p : Nat} : run.entry t p = some .control → run.state p = run.state (p - 1)
  restore {t cap marker : Nat} : run.entry t marker = some (.restore cap) →
    ∃ u, u ≤ t ∧ Restore run u cap marker
  acknowledged {t p : Nat} : run.acknowledged t p →
    ∃ key effect, run.entry t p = some (.commit key effect)
  receipt {t p : Nat} {key : s.Key} {effect : Effect s.Change} :
    run.entry t p = some (.commit (some key) effect) → (run.decisions t).decided p = some key
  stamped {t p : Nat} {key : Option s.Key} {effect : Effect s.Change} :
    run.entry t p = some (.commit key effect) → ∃ stamp, run.timeline.time p = some stamp
  read_standing {t cut : Nat} {bound : Read.Bound} :
    (run.reader t).select (run.floor t) bound = some cut → ¬ run.Undone t cut ∧ ¬ run.ended t
  watch : Watch.Laws run
  retirement {t u unit : Nat} : t ≤ u → unit ∈ run.retired t → unit ∈ run.retired u
  erasure {t u unit : Nat} : run.settled t unit → t ≤ u →
    unit ∈ run.retired u ∧ ¬ (run.inventory u).plaintext unit ∧
      ∀ key, (run.inventory u).wraps unit key → ¬ run.liveKey u key
  recovery {t cut : Nat} {image : s.Question → List (Protected s.Value)} :
    run.recovered t cut image → cut ≤ (run.history t).length ∧ ¬ run.Undone t cut ∧
      image = run.snapshot t cut
  final {t u : Nat} : run.ended t → t ≤ u → run.ended u ∧ run.history u = run.history t

/-- A linked fork starts with the parent's visible state at one retained cut.
Subsequent ordinary writes belong to separate histories.
Erasure remains a family decision. -/
structure Fork (parent child : Run s) (t cut : Nat) : Prop where
  fresh : child.database ≠ parent.database
  family : child.family = parent.family
  live : ¬ parent.ended t
  retained : parent.floor t ≤ cut ∧ cut ≤ (parent.history t).length
  standing : ¬ parent.Undone t cut
  empty : child.history t = []
  birth : child.snapshot t 0 = parent.snapshot t cut
  shared : ∀ u, t ≤ u → child.retired u = parent.retired u

/-- An exceptional loss ends the old identity and states exactly which cut survived.
No durability claim is silently transferred across that boundary. -/
structure DeclaredLoss (parent child : Run s) (t cut : Nat) : Prop where
  ended : parent.ended t
  fresh : child.database ≠ parent.database
  bounded : cut ≤ (parent.history t).length
  empty : child.history t = []
  preserved : ∀ unit ∈ parent.retired t, unit ∈ child.retired t
  recovered : child.snapshot t 0 = parent.snapshot t cut

namespace Laws

variable {run : Run s} (laws : Laws run)
include laws

/-- If a question changed between the transaction's read and the order point, that proposal cannot commit.
This includes an empty range becoming nonempty. -/
theorem changed_answer_excludes_commit {t : Nat} {tx : Transaction s} {q : s.Question}
    (asked : s.asks tx.request q)
    (changed : run.snapshot tx.readAt tx.basis q ≠ run.snapshot tx.before (tx.position - 1) q) :
    ¬ run.committed t tx :=
  fun committed => changed ((laws.serializable committed).answers q asked)

theorem entry_stays {t u p : Nat} {record : Entry s}
    (ordered : t ≤ u) (found : run.entry t p = some record) : run.entry u p = some record := by
  cases p with
  | zero => cases found
  | succ i =>
    obtain ⟨suffix, same⟩ := laws.grows ordered
    change (run.history t)[i]? = some record at found
    change (run.history u)[i]? = some record
    rw [← same, List.getElem?_append_left (List.getElem?_eq_some_iff.mp found).1]
    exact found

/-- Failover and recovery on the same identity keep the exact acknowledged decision.
A later restore can undo its effect without reusing its position. -/
theorem durable_commit {t p : Nat} (ack : run.acknowledged t p) :
    ∃ key effect, ∀ u, t ≤ u → run.entry u p = some (.commit key effect) := by
  obtain ⟨key, effect, found⟩ := laws.acknowledged ack
  exact ⟨key, effect, fun _ later => laws.entry_stays later found⟩

/-- At a recovered head, every earlier acknowledgement is inside the recovered prefix. -/
theorem recovered_head {t u p : Nat} {image : s.Question → List (Protected s.Value)}
    (ack : run.acknowledged t p) (later : t ≤ u) (opened : run.recovered u (run.history u).length image) :
    p ≤ (run.history u).length ∧ image = run.snapshot u (run.history u).length := by
  obtain ⟨key, effect, kept⟩ := laws.durable_commit ack
  have found := kept u later
  refine ⟨?_, (laws.recovery opened).2.2⟩
  cases p with
  | zero => exact Nat.zero_le _
  | succ i =>
    change (run.history u)[i]? = some (.commit key effect) at found
    exact (List.getElem?_eq_some_iff.mp found).1

theorem retry_once {t u i j : Nat} {key : s.Key} {a b : Effect s.Change} (later : t ≤ u)
    (first : run.entry t i = some (.commit (some key) a))
    (retry : run.entry u j = some (.commit (some key) b)) : i = j :=
  (run.decisions u).once (laws.receipt (laws.entry_stays later first)) (laws.receipt retry)

/-- The selected cut is shared by every projection and remains within the retained history. -/
theorem snapshot_read {t : Nat} {bound : Read.Bound} {q : s.Question} {rows : List (Protected s.Value)}
    (answered : run.read t bound q = some rows) :
    ∃ cut, bound.Accepts cut ∧ run.floor t ≤ cut ∧ cut ≤ (run.history t).length ∧ ¬ run.Undone t cut ∧
      rows = run.snapshot t cut q ∧ ∀ other, run.read t bound other = some (run.snapshot t cut other) := by
  unfold Run.read at answered
  obtain ⟨cut, selected, same⟩ := Option.map_eq_some_iff.mp answered
  obtain ⟨accepts, kept, within⟩ := (run.reader t).valid selected
  refine ⟨cut, accepts, kept, within, (laws.read_standing selected).1, same.symm, ?_⟩
  intro other
  simp only [Run.read, selected, Option.map_some]

/-- Even an old cut, a restored cut or a fresh recovery image uses the current erasures. -/
theorem erased_stays_hidden {t u unit : Nat} (retired : unit ∈ run.retired t) (later : t ≤ u)
    (cut : Nat) (q : s.Question) {row : Protected s.Value} (shown : row ∈ run.snapshot u cut q) :
    unit ∉ row.units := by
  unfold Run.snapshot at shown
  have visible := (List.mem_filter.mp shown).2
  unfold Protected.visible at visible
  intro member
  exact (of_decide_eq_true (List.all_eq_true.mp visible unit member)) (laws.retirement later retired)

theorem recovery_after_erase {t u unit cut : Nat} {image : s.Question → List (Protected s.Value)}
    (settled : run.settled t unit) (later : t ≤ u) (opened : run.recovered u cut image) :
    ¬ run.recoverable u unit ∧ ∀ q, ∀ row ∈ image q, unit ∉ row.units := by
  have gone := (laws.erasure settled later).1
  have closed : ¬ run.recoverable u unit :=
    Erasure.an_erased_content_is_unrecoverable (inventory := run.inventory u) (live := run.liveKey u)
      (tainted := run.settled t) (fun _ key h => (laws.erasure h later).2.2 key)
      (fun _ h => (laws.erasure h later).2.1) settled
  obtain ⟨_, _, same⟩ := laws.recovery opened
  subst image
  exact ⟨closed, fun q _ shown => laws.erased_stays_hidden gone (Nat.le_refl u) cut q shown⟩

theorem restore_at_cap {t cap marker : Nat} (recorded : run.entry t marker = some (.restore cap)) :
    cap < marker ∧ run.snapshot t marker = run.snapshot t cap := by
  obtain ⟨_, earlier, restored⟩ := laws.restore recorded
  exact ⟨restored.before, restored.rewound t earlier⟩

end Laws

theorem Fork.parent_erasure_hides_child_row {parent child : Run s} {birth cut t unit : Nat}
    (fork : Fork parent child birth cut) (laws : Laws child) (later : birth ≤ t)
    (gone : unit ∈ parent.retired t) (version : Nat) (q : s.Question) {row : Protected s.Value}
    (shown : row ∈ child.snapshot t version q) : unit ∉ row.units := by
  have retired : unit ∈ child.retired t := by
    rw [fork.shared t later]
    exact gone
  exact laws.erased_stays_hidden retired (Nat.le_refl t) version q shown

end RTDB.Contract
