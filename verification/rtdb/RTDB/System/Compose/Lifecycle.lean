set_option autoImplicit false

/-!
See spec/history.allium.

The lifecycle of the databases of one store, as their lineage registers decide it: birth, fork, declared-loss successor,
refused birth, disposal and end. `rust/crates/unit-store/src/lineage/membership.rs` makes each decision and
`rust/crates/unit-store/src/lineage.rs` writes it. A step below is one compare-and-swap of one register, so a run is any
interleaving of any number of attempts, and a crash is a run that takes no further step of one of them.

* `never_born_again`: an ended id stays ended.
* `a_linked_child_holds_its_parent`: no id is spent while a child is linked to it.
* `nothing_joins_a_spent_database`: once an id is spent, no child is linked to it and no edge is open on it, for good. The
  disposal destroys the database's keys and its birth record only after this step (`forget_ended`). It sweeps objects
  before it, while a late attempt may still link a child. What keeps the files of that child is `put_birth_root`, not this
  law: its reference is durable before it checks that something else still keeps the catalog, and only then is it born.
* `every_counted_child_can_leave`: a child counted by a parent with no edit in progress is alive, so its own disposal
  finds the parent and takes it off the count.
* `an_edit_can_always_be_finished`: a link or unlink that any crash left behind can be finished from the registers alone.
* `a_closed_database_gets_no_new_reader`: after `close_to_readers` whoever reads through the database, by an open edge or by
  a link, already did when it closed. So `everyone_below_descends_from_a_named_one`: a disposal that closes the database
  first, and then reads who was forked from it and from each ended relative below it, misses nobody who is born later.

Each guard is needed. `a_forgotten_id_is_born_again` deletes the register of an ended id.
`a_child_spent_elsewhere_holds_its_parent_for_ever` spends a child's id without an unlink on its parent's register.
`a_register_without_edges_can_have_a_child` looks at the open edges and the edit in progress and not at the children.
`without_the_door_an_edge_opens_after_the_close` lets a fork that was prepared earlier open its edge on a closed database.
`without_the_ticket_a_pruned_attempt_is_born` lets an attempt link whose edge has expired. Each one loses an owed erase.

`kids` stands for two stored things, the count in the register and the index entries. `count_without` says that they move
together. That an entry of an unspent child is exact is by reading `finish_child_edit`: it writes the entry before the link
is finished and deletes it before the unlink is. A `promise` reads its child earlier than it writes, so it is allowed for
a child that has ended since. An unlink starts for a child read unspent. The model
leaves that out, which only allows more runs. So does `Step` with the closing of a database, which only refuses links and
edges: `Move` below adds it, and `RTDB.Erase.ClosedLineage` says when the erase ledger may go. The premises are a compare-and-swap that loses to any other write of the register and a fresh
id for each edit (`refused ≠ some id`). `Manifest::swap` is the one write of a register, and each write carries a fresh
id, so no two revisions have the same bytes.

**Each write is a step.** `Stored` is what one register holds, and `Wrote` says that a step stores exactly the given value
and changes no other register. `bear_is_a_step`, `begin_link_is_a_step`, `begin_unlink_is_a_step`, `finish_is_a_step`,
`spend_is_a_step`, `refuse_is_a_step` and `end_is_a_step` take what the Verus contracts of `membership.rs` give for the
returned value, and what the caller read of the other register. `lineage.rs` stores that value and nothing else
(`Lineage::decide`). Such a reading is older than the write that relies on it. `a_child_waits_for_its_parent` says that it
still holds if the parent's register did not change in between, which the compare-and-swap checks.

By reading: an index entry stands for a child in `kids` while no edit is in progress, and `edges` is changed by the
functions that open and close edges. `Membership::close` writes only the mark that `Move.close` has, and no field of
`Stored`.
-/

namespace RTDB.System.Compose.Lifecycle

/-- Only the spent id is left. -/
def ended (born spent : Bool) : Bool := spent && !born

def bears (born spent : Bool) : Bool := born && !spent

/-- Nothing links to the database any more. -/
def unheld (children : Nat) (editing edges : Bool) : Bool := children == 0 && !editing && !edges

inductive Edit where
  | link (child : Nat)
  /-- `linked` is false for a child whose link was never made. The unlink counted it first. -/
  | unlink (child id : Nat) (linked : Bool)

structure Register where
  born : Option Nat
  spent : Bool
  kids : List Nat
  edit : Option Edit
  edges : Bool
  /-- The last unlink of this database that found it held. -/
  refused : Option Nat

def fresh : Register := ⟨none, false, [], none, false, none⟩

def Register.free (r : Register) : Bool := unheld r.kids.length r.edit.isSome r.edges

abbrev State := Nat → Register

def start : State := fun _ => fresh

def put (s : State) (d : Nat) (r : Register) : State := fun x => if x = d then r else s x

theorem put_at (s : State) (d : Nat) (r : Register) : put s d r d = r := ite_eq_left rfl

theorem put_off {s : State} {d x : Nat} (r : Register) (h : x ≠ d) : put s d r x = s x := ite_eq_right h

/-! ## The children of one register -/

def without (c : Nat) (ks : List Nat) : List Nat := ks.filter (fun k => k != c)

theorem mem_without {c k : Nat} {ks : List Nat} : k ∈ without c ks ↔ k ∈ ks ∧ k ≠ c := by
  unfold without
  rw [List.mem_filter]
  exact ⟨fun h => ⟨h.1, bne_iff_ne.mp h.2⟩, fun h => ⟨h.1, bne_iff_ne.mpr h.2⟩⟩

inductive Distinct : List Nat → Prop
  | nil : Distinct []
  | cons {k : Nat} {ks : List Nat} (out : k ∉ ks) (rest : Distinct ks) : Distinct (k :: ks)

theorem distinct_without {c : Nat} : ∀ {ks : List Nat}, Distinct ks → Distinct (without c ks)
  | [], _ => .nil
  | k :: ks, .cons out rest => by
    by_cases h : k = c
    · have e : without c (k :: ks) = without c ks := by simp [without, h]
      rw [e]
      exact distinct_without rest
    · have e : without c (k :: ks) = k :: without c ks := by simp [without, h]
      rw [e]
      exact .cons (fun m => out (mem_without.mp m).1) (distinct_without rest)

theorem without_absent {c : Nat} : ∀ {ks : List Nat}, c ∉ ks → without c ks = ks
  | [], _ => rfl
  | k :: ks, out => by
    have off : k ≠ c := fun eq => out (List.mem_cons.mpr (Or.inl eq.symm))
    have e : without c (k :: ks) = k :: without c ks := by simp [without, off]
    rw [e, without_absent (fun m => out (List.mem_cons_of_mem k m))]

/-- One child that leaves takes one off the count, as `Membership::leave` does. -/
theorem count_without {c : Nat} : ∀ {ks : List Nat}, Distinct ks → c ∈ ks → (without c ks).length + 1 = ks.length
  | [], _, m => nomatch m
  | k :: ks, .cons out rest, m => by
    by_cases h : k = c
    · have e : without c (k :: ks) = without c ks := by simp [without, h]
      have absent : c ∉ ks := h ▸ out
      rw [e, without_absent absent, List.length_cons]
    · have e : without c (k :: ks) = k :: without c ks := by simp [without, h]
      have inner : c ∈ ks := (List.mem_cons.mp m).resolve_left (fun eq => h eq.symm)
      rw [e, List.length_cons, List.length_cons, count_without rest inner]

/-! ## Steps -/

/-- `c` was born of `p`, or has been spent since. What a reader that saw `c` born of `p` still knows later. -/
def Of (s : State) (p c : Nat) : Prop := (s c).born = some p ∨ (s c).spent = true

inductive Step : State → State → Prop
  /-- `record_parent`. -/
  | bear {s : State} (c p : Nat) (apart : c ≠ p) (unborn : (s c).born = none) (alive : (s c).spent = false) :
      Step s (put s c { s c with born := some p })
  | openEdge {s : State} (p : Nat) (alive : (s p).spent = false) : Step s (put s p { s p with edges := true })
  | closeEdge {s : State} (p : Nat) : Step s (put s p { s p with edges := false })
  /-- `change_child` starts a link. -/
  | promise {s : State} (p c : Nat) (alive : (s p).spent = false) (idle : (s p).edit = none) (new : c ∉ (s p).kids)
      (seen : Of s p c) : Step s (put s p { s p with kids := c :: (s p).kids, edit := some (.link c) })
  /-- `finish_child_edit` applies the link or withdraws it. -/
  | link {s : State} (p c : Nat) (pending : (s p).edit = some (.link c)) (born : (s c).born = some p)
      (alive : (s c).spent = false) : Step s (put s p { s p with edit := none })
  | withdraw {s : State} (p c : Nat) (pending : (s p).edit = some (.link c)) (gone : (s c).spent = true) :
      Step s (put s p { s p with kids := without c (s p).kids, edit := none })
  /-- `change_child` starts an unlink of a linked child, or of one that was never linked. -/
  | unlink {s : State} (p c id : Nat) (alive : (s p).spent = false) (idle : (s p).edit = none) (here : c ∈ (s p).kids)
      (born : (s c).born = some p) (new : (s c).refused ≠ some id) :
      Step s (put s p { s p with edit := some (.unlink c id true) })
  | unlinkAbsent {s : State} (p c id : Nat) (alive : (s p).spent = false) (idle : (s p).edit = none)
      (absent : c ∉ (s p).kids) (born : (s c).born = some p) (new : (s c).refused ≠ some id) :
      Step s (put s p { s p with kids := c :: (s p).kids, edit := some (.unlink c id false) })
  /-- `spend_unheld` under an unlink. -/
  | spend {s : State} (p c id : Nat) (linked : Bool) (pending : (s p).edit = some (.unlink c id linked))
      (alive : (s c).spent = false) (asked : (s c).refused ≠ some id) (free : (s c).free = true) :
      Step s (put s c { s c with spent := true })
  | refuse {s : State} (p c id : Nat) (linked : Bool) (pending : (s p).edit = some (.unlink c id linked))
      (alive : (s c).spent = false) (held : (s c).free = false) : Step s (put s c { s c with refused := some id })
  /-- `finish_child_edit` applies the unlink, or withdraws it from a linked child or from one that never was. -/
  | leave {s : State} (p c id : Nat) (linked : Bool) (pending : (s p).edit = some (.unlink c id linked))
      (gone : (s c).spent = true) : Step s (put s p { s p with kids := without c (s p).kids, edit := none })
  | keep {s : State} (p c id : Nat) (pending : (s p).edit = some (.unlink c id true)) (kept : (s c).refused = some id) :
      Step s (put s p { s p with edit := none })
  | uncount {s : State} (p c id : Nat) (pending : (s p).edit = some (.unlink c id false)) (kept : (s c).refused = some id) :
      Step s (put s p { s p with kids := without c (s p).kids, edit := none })
  /-- `spend_unheld` for a child whose parent is spent, which counts no child any more. -/
  | spendOrphan {s : State} (p c : Nat) (over : (s p).spent = true) (born : (s c).born = some p)
      (alive : (s c).spent = false) (free : (s c).free = true) : Step s (put s c { s c with spent := true })
  /-- `spend` for a database without a parent, and `refuse_birth` for an id that was never born. -/
  | spendFounder {s : State} (c : Nat) (unborn : (s c).born = none) (alive : (s c).spent = false)
      (free : (s c).free = true) : Step s (put s c { s c with spent := true })
  /-- `Manifest::remove`. -/
  | finish {s : State} (c : Nat) (gone : (s c).spent = true) : Step s (put s c { s c with born := none, refused := none })

inductive Runs (s : State) : State → Prop
  | refl : Runs s s
  | step {t u : State} : Runs s t → Step t u → Runs s u

/-! ## The invariant -/

/-- Why `c` is among the children of `p`: it lives and was born of `p`, or the edit in progress is about it. -/
def Accounted (s : State) (p c : Nat) (edit : Option Edit) : Prop :=
  ((s c).born = some p ∧ (s c).spent = false) ∨ edit = some (.link c) ∨ ∃ id linked, edit = some (.unlink c id linked)

structure Inv (s : State) : Prop where
  clear : ∀ d, (s d).spent = true → (s d).kids = [] ∧ (s d).edit = none ∧ (s d).edges = false
  linking : ∀ p c, (s p).edit = some (.link c) → c ∈ (s p).kids ∧ Of s p c
  unlinking : ∀ p c id linked, (s p).edit = some (.unlink c id linked) →
    c ∈ (s p).kids ∧ Of s p c ∧ ((s c).refused = some id → (s c).spent = false)
  counted : ∀ p c, c ∈ (s p).kids → Accounted s p c (s p).edit
  distinct : ∀ p, Distinct (s p).kids

theorem inv_start : Inv start where
  clear _ h := by
    have h' : false = true := h
    cases h'
  linking _ _ h := by
    have h' : (none : Option Edit) = some _ := h
    cases h'
  unlinking _ _ _ _ h := by
    have h' : (none : Option Edit) = some _ := h
    cases h'
  counted _ c h := by
    have h' : c ∈ ([] : List Nat) := h
    cases h'
  distinct _ := Distinct.nil

theorem free_clear {r : Register} (h : r.free = true) : r.kids = [] ∧ r.edit = none ∧ r.edges = false := by
  obtain ⟨_, _, kids, edit, edges, _⟩ := r
  cases kids <;> cases edit <;> cases edges <;>
    first | exact ⟨rfl, rfl, rfl⟩ | exact absurd h (by simp [Register.free, unheld])

/-- One field of the register a step wrote. -/
theorem at_put {α : Type} (f : Register → α) {s : State} {d : Nat} {r : Register} {v : α} (h : f r = v) :
    f (put s d r d) = v := by
  rw [put_at]
  exact h

theorem no_edit {e : Edit} {P : Prop} (h : (none : Option Edit) = some e) : P := nomatch h

theorem not_link {c id x : Nat} {linked : Bool} {P : Prop} (h : some (Edit.unlink c id linked) = some (.link x)) : P :=
  nomatch h

theorem not_unlink {c id x : Nat} {linked : Bool} {P : Prop} (h : some (Edit.link x) = some (.unlink c id linked)) : P :=
  nomatch h

theorem same_link {c x : Nat} (h : some (Edit.link c) = some (.link x)) : x = c :=
  (Edit.link.inj (Option.some.inj h)).symm

theorem same_unlink {c id x id' : Nat} {linked linked' : Bool}
    (h : some (Edit.unlink c id linked) = some (.unlink x id' linked')) : x = c ∧ id' = id :=
  have parts := Edit.unlink.inj (Option.some.inj h)
  ⟨parts.1.symm, parts.2.1.symm⟩

/-- A step on the children or the edit of an unspent `p` keeps the invariant if the new register does. -/
theorem Inv.edited {s : State} {p : Nat} {r : Register} (inv : Inv s) (alive : (s p).spent = false)
    (born : r.born = (s p).born) (spent : r.spent = (s p).spent) (refused : r.refused = (s p).refused)
    (linking : ∀ c, r.edit = some (.link c) → c ∈ r.kids ∧ Of s p c)
    (unlinking : ∀ c id linked, r.edit = some (.unlink c id linked) →
      c ∈ r.kids ∧ Of s p c ∧ ((s c).refused = some id → (s c).spent = false))
    (counted : ∀ c, c ∈ r.kids → Accounted s p c r.edit) (distinct : Distinct r.kids) : Inv (put s p r) := by
  have sameBorn : ∀ x, (put s p r x).born = (s x).born := by
    intro x
    by_cases h : x = p
    · rw [h, put_at, born]
    · rw [put_off r h]
  have sameSpent : ∀ x, (put s p r x).spent = (s x).spent := by
    intro x
    by_cases h : x = p
    · rw [h, put_at, spent]
    · rw [put_off r h]
  have sameRefused : ∀ x, (put s p r x).refused = (s x).refused := by
    intro x
    by_cases h : x = p
    · rw [h, put_at, refused]
    · rw [put_off r h]
  have of : ∀ q c, Of s q c → Of (put s p r) q c := by
    intro q c h
    unfold Of at h ⊢
    rw [sameBorn, sameSpent]
    exact h
  have accounted : ∀ q c edit, Accounted s q c edit → Accounted (put s p r) q c edit := by
    intro q c edit h
    unfold Accounted at h ⊢
    rw [sameBorn, sameSpent]
    exact h
  have kept : ∀ c id, ((s c).refused = some id → (s c).spent = false) →
      (put s p r c).refused = some id → (put s p r c).spent = false := by
    intro c id h
    rw [sameRefused, sameSpent]
    exact h
  constructor
  · intro d h
    rw [sameSpent] at h
    by_cases e : d = p
    · rw [e, alive] at h
      cases h
    · rw [put_off r e]
      exact inv.clear d h
  · intro q c h
    by_cases e : q = p
    · subst e
      rw [put_at] at h ⊢
      exact ⟨(linking c h).1, of q c (linking c h).2⟩
    · rw [put_off r e] at h ⊢
      exact ⟨(inv.linking q c h).1, of q c (inv.linking q c h).2⟩
  · intro q c id linked h
    by_cases e : q = p
    · subst e
      have h' : r.edit = some (.unlink c id linked) := by rw [put_at] at h; exact h
      have now := unlinking c id linked h'
      exact ⟨by rw [put_at]; exact now.1, of q c now.2.1, kept c id now.2.2⟩
    · have h' : (s q).edit = some (.unlink c id linked) := by rw [put_off r e] at h; exact h
      have now := inv.unlinking q c id linked h'
      exact ⟨by rw [put_off r e]; exact now.1, of q c now.2.1, kept c id now.2.2⟩
  · intro q c h
    by_cases e : q = p
    · subst e
      rw [put_at] at h ⊢
      exact accounted q c _ (counted c h)
    · rw [put_off r e] at h ⊢
      exact accounted q c _ (inv.counted q c h)
  · intro q
    by_cases e : q = p
    · rw [e, put_at]
      exact distinct
    · rw [put_off r e]
      exact inv.distinct q

/-- A step on the birth, the spent mark, the refusal or the edges of `d` keeps the invariant if every parent can bear it. -/
theorem Inv.changed {s : State} {d : Nat} {r : Register} (inv : Inv s) (kids : r.kids = (s d).kids)
    (edit : r.edit = (s d).edit)
    (clear : r.spent = true → (s d).kids = [] ∧ (s d).edit = none ∧ r.edges = false)
    (of : ∀ p, Of s p d → r.born = some p ∨ r.spent = true)
    (refused : ∀ p id linked, (s p).edit = some (.unlink d id linked) → r.refused = some id → r.spent = false)
    (lives : ∀ p, d ∈ (s p).kids → (s d).born = some p → (s d).spent = false →
      (r.born = some p ∧ r.spent = false) ∨ ∃ id linked, (s p).edit = some (.unlink d id linked)) : Inv (put s d r) := by
  have sameKids : ∀ x, (put s d r x).kids = (s x).kids := by
    intro x
    by_cases h : x = d
    · rw [h, put_at, kids]
    · rw [put_off r h]
  have sameEdit : ∀ x, (put s d r x).edit = (s x).edit := by
    intro x
    by_cases h : x = d
    · rw [h, put_at, edit]
    · rw [put_off r h]
  have ofAll : ∀ q c, Of s q c → Of (put s d r) q c := by
    intro q c h
    unfold Of
    by_cases e : c = d
    · subst e
      rw [put_at]
      exact of q h
    · rw [put_off r e]
      exact h
  constructor
  · intro x h
    by_cases e : x = d
    · subst e
      rw [put_at] at h ⊢
      rw [kids, edit]
      exact clear h
    · rw [put_off r e] at h ⊢
      exact inv.clear x h
  · intro q c h
    rw [sameEdit] at h
    rw [sameKids]
    exact ⟨(inv.linking q c h).1, ofAll q c (inv.linking q c h).2⟩
  · intro q c id linked h
    rw [sameEdit] at h
    rw [sameKids]
    have now := inv.unlinking q c id linked h
    refine ⟨now.1, ofAll q c now.2.1, ?_⟩
    by_cases e : c = d
    · subst e
      rw [put_at]
      exact refused q id linked h
    · rw [put_off r e]
      exact now.2.2
  · intro q c h
    rw [sameKids] at h
    have now := inv.counted q c h
    unfold Accounted at now ⊢
    rw [sameEdit]
    by_cases e : c = d
    · subst e
      rw [put_at]
      rcases now with ⟨born, alive⟩ | rest
      · rcases lives q h born alive with still | edit
        · exact .inl still
        · exact .inr (.inr edit)
      · exact .inr rest
    · rw [put_off r e]
      exact now
  · intro q
    rw [sameKids]
    exact inv.distinct q

/-- A register with an edit in progress is not spent. -/
theorem Inv.editing {s : State} (inv : Inv s) {p : Nat} {e : Edit} (h : (s p).edit = some e) : (s p).spent = false := by
  cases v : (s p).spent with
  | false => rfl
  | true =>
    have idle := (inv.clear p v).2.1
    rw [h] at idle
    exact no_edit idle.symm

theorem same_parent {s : State} {p q c : Nat} (born : (s c).born = some p) (alive : (s c).spent = false)
    (of : Of s q c) : q = p := by
  rcases of with other | gone
  · rw [born] at other
    exact (Option.some.inj other).symm
  · rw [alive] at gone
    cases gone

/-- The edit is over and `c` left. -/
theorem Inv.left {s : State} (inv : Inv s) {p c : Nat} {e : Edit} (pending : (s p).edit = some e)
    (about : ∀ x, x ≠ c → e ≠ .link x ∧ ∀ id linked, e ≠ .unlink x id linked) :
    Inv (put s p { s p with kids := without c (s p).kids, edit := none }) := by
  refine inv.edited (inv.editing pending) rfl rfl rfl (fun _ h => no_edit h) (fun _ _ _ h => no_edit h) ?_
    (distinct_without (inv.distinct p))
  intro x m
  obtain ⟨here, other⟩ := mem_without.mp m
  rcases inv.counted p x here with lives | link | ⟨id, linked, unlink⟩
  · exact Or.inl lives
  · rw [pending] at link
    exact absurd (Option.some.inj link) (about x other).1
  · rw [pending] at unlink
    exact absurd (Option.some.inj unlink) ((about x other).2 id linked)

/-- The edit is over and `c` stays. -/
theorem Inv.stayed {s : State} (inv : Inv s) {p c : Nat} {e : Edit} (pending : (s p).edit = some e)
    (about : ∀ x, x ≠ c → e ≠ .link x ∧ ∀ id linked, e ≠ .unlink x id linked)
    (born : (s c).born = some p) (alive : (s c).spent = false) : Inv (put s p { s p with edit := none }) := by
  refine inv.edited (inv.editing pending) rfl rfl rfl (fun _ h => no_edit h) (fun _ _ _ h => no_edit h) ?_ (inv.distinct p)
  intro x here
  by_cases same : x = c
  · rw [same]
    exact Or.inl ⟨born, alive⟩
  rcases inv.counted p x here with lives | link | ⟨id, linked, unlink⟩
  · exact Or.inl lives
  · rw [pending] at link
    exact absurd (Option.some.inj link) (about x same).1
  · rw [pending] at unlink
    exact absurd (Option.some.inj unlink) ((about x same).2 id linked)

theorem about_link {c x : Nat} (h : x ≠ c) : Edit.link c ≠ .link x ∧ ∀ id linked, Edit.link c ≠ .unlink x id linked :=
  ⟨fun e => h (Edit.link.inj e).symm, fun _ _ e => nomatch e⟩

theorem about_unlink {c id : Nat} {linked : Bool} {x : Nat} (h : x ≠ c) :
    Edit.unlink c id linked ≠ .link x ∧ ∀ id' linked', Edit.unlink c id linked ≠ .unlink x id' linked' :=
  ⟨(fun e => nomatch e), fun _ _ e => h (Edit.unlink.inj e).1.symm⟩

/-- An idle register counts only living children. -/
theorem Inv.idle {s : State} (inv : Inv s) {p c : Nat} (idle : (s p).edit = none) (here : c ∈ (s p).kids) :
    (s c).born = some p ∧ (s c).spent = false := by
  rcases inv.counted p c here with lives | link | ⟨_, _, unlink⟩
  · exact lives
  · rw [idle] at link
    cases link
  · rw [idle] at unlink
    cases unlink

theorem inv_step {s t : State} (inv : Inv s) (step : Step s t) : Inv t := by
  cases step with
  | bear c p apart unborn alive =>
    have never : ∀ q, ¬ Of s q c := by
      intro q of
      rcases of with born | gone
      · rw [unborn] at born
        cases born
      · rw [alive] at gone
        cases gone
    refine inv.changed rfl rfl (fun h => ?_) (fun q of => absurd of (never q)) (fun q id linked h => ?_) (fun q _ born _ => ?_)
    · rw [show (s c).spent = true from h] at alive
      cases alive
    · exact absurd (inv.unlinking q c id linked h).2.1 (never q)
    · exact (never q (Or.inl born)).elim
  | openEdge p alive =>
    refine inv.changed rfl rfl (fun h => ?_) (fun _ of => of) (fun q id linked h => (inv.unlinking q p id linked h).2.2)
      (fun _ _ born alive => .inl ⟨born, alive⟩)
    rw [show (s p).spent = true from h] at alive
    cases alive
  | closeEdge p =>
    exact inv.changed rfl rfl (fun h => ⟨(inv.clear p h).1, (inv.clear p h).2.1, rfl⟩) (fun _ of => of)
      (fun q id linked h => (inv.unlinking q p id linked h).2.2) (fun _ _ born alive => .inl ⟨born, alive⟩)
  | promise p c alive idle new seen =>
    refine inv.edited alive rfl rfl rfl (fun x h => ?_) (fun _ _ _ h => not_unlink h) (fun x m => ?_)
      (.cons new (inv.distinct p))
    · rw [same_link h]
      exact ⟨List.mem_cons_self, seen⟩
    · rcases List.mem_cons.mp m with same | here
      · rw [same]
        exact Or.inr (Or.inl rfl)
      · exact Or.inl (inv.idle idle here)
  | link p c pending born alive => exact inv.stayed pending (fun _ => about_link) born alive
  | withdraw p c pending _ => exact inv.left pending (fun _ => about_link)
  | unlink p c id alive idle here born new =>
    refine inv.edited alive rfl rfl rfl (fun _ h => not_link h) (fun x id' linked h => ?_)
      (fun x m => Or.inl (inv.idle idle m)) (inv.distinct p)
    rw [(same_unlink h).1, (same_unlink h).2]
    exact ⟨here, Or.inl born, fun kept => absurd kept new⟩
  | unlinkAbsent p c id alive idle absent born new =>
    refine inv.edited alive rfl rfl rfl (fun _ h => not_link h) (fun x id' linked h => ?_) (fun x m => ?_)
      (.cons absent (inv.distinct p))
    · rw [(same_unlink h).1, (same_unlink h).2]
      exact ⟨List.mem_cons_self, Or.inl born, fun kept => absurd kept new⟩
    · rcases List.mem_cons.mp m with same | here
      · rw [same]
        exact Or.inr (Or.inr ⟨id, false, rfl⟩)
      · exact Or.inl (inv.idle idle here)
  | spend p c id linked pending alive asked free =>
    have clear := free_clear free
    have born : (s c).born = some p := by
      rcases (inv.unlinking p c id linked pending).2.1 with born | gone
      · exact born
      · rw [alive] at gone
        cases gone
    refine inv.changed rfl rfl (fun _ => clear) (fun _ _ => .inr rfl) (fun q id' linked' h kept => ?_)
      (fun q _ other _ => ?_)
    · have same := same_parent born alive (inv.unlinking q c id' linked' h).2.1
      rw [same, pending] at h
      have asked' := (same_unlink h).2
      rw [asked'] at kept
      exact absurd kept asked
    · have same := same_parent born alive (Or.inl other)
      exact .inr ⟨id, linked, by rw [same]; exact pending⟩
  | refuse p c id linked pending alive held =>
    refine inv.changed rfl rfl (fun h => ?_) (fun _ of => of) (fun _ _ _ _ _ => alive) (fun _ _ born alive => .inl ⟨born, alive⟩)
    rw [show (s c).spent = true from h] at alive
    cases alive
  | leave p c id linked pending _ => exact inv.left pending (fun _ => about_unlink)
  | keep p c id pending kept =>
    have now := inv.unlinking p c id true pending
    have alive := now.2.2 kept
    refine inv.stayed pending (fun _ => about_unlink) ?_ alive
    rcases now.2.1 with born | gone
    · exact born
    · rw [alive] at gone
      cases gone
  | uncount p c id pending _ => exact inv.left pending (fun _ => about_unlink)
  | spendOrphan p c over born alive free =>
    have clear := free_clear free
    have parent := inv.clear p over
    refine inv.changed rfl rfl (fun _ => clear) (fun _ _ => .inr rfl) (fun q id linked h _ => ?_) (fun q here other _ => ?_)
    · have same := same_parent born alive (inv.unlinking q c id linked h).2.1
      rw [same, parent.2.1] at h
      cases h
    · have same := same_parent born alive (Or.inl other)
      rw [same, parent.1] at here
      cases here
  | spendFounder c unborn alive free =>
    have clear := free_clear free
    refine inv.changed rfl rfl (fun _ => clear) (fun _ _ => .inr rfl) (fun q id linked h _ => ?_) (fun q _ other _ => ?_)
    · rcases (inv.unlinking q c id linked h).2.1 with born | gone
      · rw [unborn] at born
        cases born
      · rw [alive] at gone
        cases gone
    · rw [unborn] at other
      cases other
  | finish c gone =>
    refine inv.changed rfl rfl (fun _ => inv.clear c gone) (fun _ _ => .inr gone)
      (fun _ id _ _ h => ?_) (fun _ _ _ alive => ?_)
    · have h' : (none : Option Nat) = some id := h
      cases h'
    · rw [gone] at alive
      cases alive

theorem inv_runs {s t : State} (inv : Inv s) (runs : Runs s t) : Inv t := by
  induction runs with
  | refl => exact inv
  | step _ step ih => exact inv_step ih step

/-! ## Each write is a step -/

/-- What one register holds. The index entries are the names behind `children`. -/
structure Stored where
  born : Option Nat
  spent : Bool
  children : Nat
  edit : Option Edit
  edges : Bool
  refused : Option Nat

def Register.stored (r : Register) : Stored := ⟨r.born, r.spent, r.kids.length, r.edit, r.edges, r.refused⟩

/-- One step stores `next` in the register of `d` and changes no other. -/
def Wrote (s : State) (d : Nat) (next : Stored) : Prop :=
  ∃ t, Step s t ∧ (t d).stored = next ∧ ∀ x, x ≠ d → t x = s x

theorem wrote {s : State} {d : Nat} {r : Register} {next : Stored} (step : Step s (put s d r)) (same : r.stored = next) :
    Wrote s d next :=
  ⟨_, step, at_put Register.stored same, fun _ off => put_off r off⟩

/-- A link or an unlink may start on the parent. -/
def starts (spent editing : Bool) : Bool := !spent && !editing

theorem of_starts {s : State} {p : Nat} (h : starts (s p).spent (s p).edit.isSome = true) :
    (s p).spent = false ∧ (s p).edit = none := by
  revert h
  cases (s p).spent <;> cases (s p).edit <;> intro h <;> first | exact ⟨rfl, rfl⟩ | simp [starts] at h

/-- How a link or an unlink ends. -/
inductive Finish where
  | link | withdraw | leave | keep | uncount

/-- The parent stops counting the child. -/
def leaves : Finish → Bool
  | .withdraw | .leave | .uncount => true
  | .link | .keep => false

/-- `Membership::bear`. -/
theorem bear_is_a_step {s : State} {c p : Nat} (apart : c ≠ p) (unborn : (s c).stored.born = none)
    (alive : (s c).stored.spent = false) : Wrote s c { (s c).stored with born := some p } :=
  wrote (.bear c p apart unborn alive) rfl

/-- `Membership::begin` for a link of a child that the parent does not count. -/
theorem begin_link_is_a_step {s : State} {p c : Nat} (open_ : starts (s p).spent (s p).edit.isSome = true)
    (absent : c ∉ (s p).kids) (seen : Of s p c) :
    Wrote s p { (s p).stored with children := (s p).stored.children + 1, edit := some (.link c) } :=
  wrote (.promise p c (of_starts open_).1 (of_starts open_).2 absent seen) rfl

/-- `Membership::begin` for an unlink. `counted` is whether the parent counts the child already. -/
theorem begin_unlink_is_a_step {s : State} {p c id : Nat} {counted : Bool}
    (open_ : starts (s p).spent (s p).edit.isSome = true) (entry : counted = true ↔ c ∈ (s p).kids)
    (born : (s c).born = some p) (new : (s c).refused ≠ some id) :
    Wrote s p { (s p).stored with
      children := (s p).stored.children + (if counted then 0 else 1), edit := some (.unlink c id counted) } := by
  obtain ⟨alive, idle⟩ := of_starts open_
  cases counted with
  | true => exact wrote (.unlink p c id alive idle (entry.mp rfl) born new) rfl
  | false =>
    have absent : c ∉ (s p).kids := fun here => Bool.false_ne_true (entry.mpr here)
    exact wrote (.unlinkAbsent p c id alive idle absent born new) rfl

/-- What a helper read of the child before it ends the edit `e` of `p`. -/
inductive Found (s : State) (p : Nat) : Edit → Finish → Prop
  | link {c : Nat} (born : (s c).born = some p) (alive : (s c).spent = false) : Found s p (.link c) .link
  | withdraw {c : Nat} (gone : (s c).spent = true) : Found s p (.link c) .withdraw
  | leave {c id : Nat} {linked : Bool} (gone : (s c).spent = true) : Found s p (.unlink c id linked) .leave
  | keep {c id : Nat} (kept : (s c).refused = some id) : Found s p (.unlink c id true) .keep
  | uncount {c id : Nat} (kept : (s c).refused = some id) : Found s p (.unlink c id false) .uncount

/-- `Membership::finish`. -/
theorem finish_is_a_step {s : State} (inv : Inv s) {p : Nat} {e : Edit} {how : Finish} {children : Nat}
    (pending : (s p).edit = some e) (found : Found s p e how)
    (count : children + (if leaves how then 1 else 0) = (s p).stored.children) :
    Wrote s p { (s p).stored with children := children, edit := none } := by
  have left : ∀ {c : Nat}, c ∈ (s p).kids → children + 1 = (s p).kids.length →
      ({ s p with kids := without c (s p).kids, edit := none } : Register).stored =
        { (s p).stored with children := children, edit := none } := by
    intro c here one
    have less := count_without (inv.distinct p) here
    have same : (without c (s p).kids).length = children := by omega
    exact congrArg (fun n => Stored.mk (s p).born (s p).spent n none (s p).edges (s p).refused) same
  have stays : children = (s p).kids.length →
      ({ s p with edit := none } : Register).stored = { (s p).stored with children := children, edit := none } := by
    intro same
    exact congrArg (fun n => Stored.mk (s p).born (s p).spent n none (s p).edges (s p).refused) same.symm
  cases found with
  | link born alive => exact wrote (.link p _ pending born alive) (stays count)
  | withdraw gone => exact wrote (.withdraw p _ pending gone) (left (inv.linking p _ pending).1 count)
  | leave gone => exact wrote (.leave p _ _ _ pending gone) (left (inv.unlinking p _ _ _ pending).1 count)
  | keep kept => exact wrote (.keep p _ _ pending kept) (stays count)
  | uncount kept => exact wrote (.uncount p _ _ pending kept) (left (inv.unlinking p _ _ _ pending).1 count)

/-- Who asks to spend `c`: an unlink on its parent's register, its own disposal once the parent is spent, or, for a
database that nobody bore, its disposal or the refusal of its birth. -/
inductive Asks (s : State) (c : Nat) : Option Nat → Prop
  | unlink {p id : Nat} {linked : Bool} (pending : (s p).edit = some (.unlink c id linked)) : Asks s c (some id)
  | orphan {p : Nat} (over : (s p).spent = true) (born : (s c).born = some p) : Asks s c none
  | founder (unborn : (s c).born = none) : Asks s c none

/-- `Membership::spend` and `Membership::spend_unborn`. -/
theorem spend_is_a_step {s : State} {c : Nat} {unlink : Option Nat} (asks : Asks s c unlink)
    (alive : (s c).stored.spent = false) (asked : unlink.isSome = true → (s c).stored.refused ≠ unlink)
    (free : unheld (s c).stored.children (s c).stored.edit.isSome (s c).stored.edges = true) :
    Wrote s c { (s c).stored with spent := true } := by
  cases asks with
  | unlink pending => exact wrote (.spend _ c _ _ pending alive (asked rfl) free) rfl
  | orphan over born => exact wrote (.spendOrphan _ c over born alive free) rfl
  | founder unborn => exact wrote (.spendFounder c unborn alive free) rfl

/-- `Membership::spend` for a child that something is linked to. -/
theorem refuse_is_a_step {s : State} {p c id : Nat} {linked : Bool} (pending : (s p).edit = some (.unlink c id linked))
    (alive : (s c).stored.spent = false)
    (held : unheld (s c).stored.children (s c).stored.edit.isSome (s c).stored.edges = false) :
    Wrote s c { (s c).stored with refused := some id } :=
  wrote (.refuse p c id linked pending alive held) rfl

/-- `Membership::end`. -/
theorem end_is_a_step {s : State} (inv : Inv s) {c : Nat} (gone : (s c).stored.spent = true) :
    Wrote s c ⟨none, true, 0, none, false, none⟩ := by
  have spent : (s c).spent = true := gone
  obtain ⟨kids, edit, edges⟩ := inv.clear c spent
  refine wrote (.finish c spent) ?_
  show Stored.mk none (s c).spent (s c).kids.length (s c).edit (s c).edges none = _
  simp [spent, kids, edit, edges]

/-- What `p` has asked of its child `c` so far, if anything: an unlink that `c` refused. -/
def Answered (s : State) (p c : Nat) : Prop :=
  ∀ id linked, (s p).edit = some (.unlink c id linked) → (s c).refused = some id

/-- A child is only spent when its parent asks for it, or after its parent. -/
theorem a_child_waits_a_step {s t : State} (inv : Inv s) (step : Step s t) {p c : Nat} (born : (s c).born = some p)
    (alive : (s c).spent = false) (over : (s p).spent = false) (answered : Answered s p c) :
    (t c).born = some p ∧ (t c).spent = false ∧ (∀ id linked, (s p).edit = some (.unlink c id linked) → (t c).refused = some id) := by
  have kept : ∀ {d : Nat} {r : Register}, (d = c → r.born = some p ∧ r.spent = false ∧
      ∀ id linked, (s p).edit = some (.unlink c id linked) → r.refused = some id) →
      (put s d r c).born = some p ∧ (put s d r c).spent = false ∧
        ∀ id linked, (s p).edit = some (.unlink c id linked) → (put s d r c).refused = some id := by
    intro d r own
    by_cases e : c = d
    · subst e
      rw [put_at]
      exact own rfl
    · rw [put_off r e]
      exact ⟨born, alive, answered⟩
  have same : ∀ {d : Nat}, d = c → (s d).born = some p ∧ (s d).spent = false ∧
      ∀ id linked, (s p).edit = some (.unlink c id linked) → (s d).refused = some id := by
    intro d e
    rw [e]
    exact ⟨born, alive, answered⟩
  cases step with
  | bear x q _ unborn _ =>
    refine kept (fun e => ?_)
    rw [e, born] at unborn
    cases unborn
  | spend q x id linked pending _ asked _ =>
    refine kept (fun e => ?_)
    rw [e] at pending asked
    have parent := same_parent born alive (inv.unlinking q c id linked pending).2.1
    rw [parent] at pending
    exact absurd (answered id linked pending) asked
  | refuse q x id linked pending _ _ =>
    refine kept (fun e => ?_)
    rw [e] at pending ⊢
    have parent := same_parent born alive (inv.unlinking q c id linked pending).2.1
    rw [parent] at pending
    refine ⟨born, alive, fun id' linked' h => ?_⟩
    rw [pending] at h
    show some id = some id'
    rw [(same_unlink h).2]
  | spendOrphan q x gone bore _ _ =>
    refine kept (fun e => ?_)
    rw [e, born] at bore
    rw [← Option.some.inj bore, over] at gone
    cases gone
  | spendFounder x unborn _ _ =>
    refine kept (fun e => ?_)
    rw [e, born] at unborn
    cases unborn
  | finish x gone =>
    refine kept (fun e => ?_)
    rw [e, alive] at gone
    cases gone
  | _ => exact kept same

/-- A run in which the register of `p` never changes. -/
inductive Meanwhile (p : Nat) (s : State) : State → Prop
  | refl : Meanwhile p s s
  | step {t u : State} : Meanwhile p s t → Step t u → u p = t p → Meanwhile p s u

/-- **What a helper read of a child still holds when it writes the parent's register**, if that register did not change
since: the child is alive, was born of the parent, and keeps the refusal it gave. -/
theorem a_child_waits_for_its_parent {s t : State} (inv : Inv s) {p c : Nat} (quiet : Meanwhile p s t)
    (born : (s c).born = some p) (alive : (s c).spent = false) (over : (s p).spent = false)
    (answered : Answered s p c) :
    t p = s p ∧ (t c).born = some p ∧ (t c).spent = false ∧ Answered t p c := by
  have all : Inv t ∧ t p = s p ∧ (t c).born = some p ∧ (t c).spent = false ∧ Answered t p c := by
    induction quiet with
    | refl => exact ⟨inv, rfl, born, alive, answered⟩
    | step _ step still ih =>
      obtain ⟨inv', at_, born', alive', answered'⟩ := ih
      obtain ⟨born'', alive'', answered''⟩ :=
        a_child_waits_a_step inv' step born' alive' (by rw [at_]; exact over) answered'
      refine ⟨inv_step inv' step, still.trans at_, born'', alive'', fun id linked h => ?_⟩
      rw [still] at h
      exact answered'' id linked h
  exact all.2

/-! ## The law -/

theorem a_linked_child_holds_its_parent {s : State} (runs : Runs start s) {p c : Nat} (here : c ∈ (s p).kids) :
    (s p).spent = false := by
  cases v : (s p).spent with
  | false => rfl
  | true =>
    rw [((inv_runs inv_start runs).clear p v).1] at here
    cases here

theorem every_counted_child_can_leave {s : State} (runs : Runs start s) {p c : Nat} (idle : (s p).edit = none)
    (here : c ∈ (s p).kids) : (s c).born = some p ∧ (s c).spent = false :=
  (inv_runs inv_start runs).idle idle here

theorem put_spent {s : State} {d x : Nat} {r : Register} (keeps : (s d).spent = true → r.spent = true)
    (h : (s x).spent = true) : (put s d r x).spent = true := by
  by_cases e : x = d
  · subst e
    rw [put_at]
    exact keeps h
  · rw [put_off r e]
    exact h

theorem spent_step {s t : State} (step : Step s t) {d : Nat} (h : (s d).spent = true) : (t d).spent = true := by
  cases step <;> first | exact put_spent (fun k => k) h | exact put_spent (fun _ => rfl) h

theorem spent_stays {s t : State} (runs : Runs s t) {d : Nat} (h : (s d).spent = true) : (t d).spent = true := by
  induction runs with
  | refl => exact h
  | step _ step ih => exact spent_step step ih

theorem nothing_joins_a_spent_database {s t : State} (before : Runs start s) {d : Nat} (spent : (s d).spent = true)
    (after : Runs s t) : (t d).spent = true ∧ (t d).kids = [] ∧ (t d).edit = none ∧ (t d).edges = false :=
  have now := spent_stays after spent
  ⟨now, (inv_runs (inv_runs inv_start before) after).clear d now⟩

theorem put_born {s : State} {d x : Nat} {r : Register} (keeps : (s d).spent = true → (s d).born = none → r.born = none)
    (spent : (s x).spent = true) (unborn : (s x).born = none) : (put s d r x).born = none := by
  by_cases e : x = d
  · subst e
    rw [put_at]
    exact keeps spent unborn
  · rw [put_off r e]
    exact unborn

theorem unborn_step {s t : State} (step : Step s t) {d : Nat} (spent : (s d).spent = true) (unborn : (s d).born = none) :
    (t d).born = none := by
  cases step with
  | bear c p _ _ alive =>
    refine put_born (fun gone _ => ?_) spent unborn
    rw [alive] at gone
    cases gone
  | finish c _ => exact put_born (fun _ _ => rfl) spent unborn
  | _ => exact put_born (fun _ same => same) spent unborn

theorem never_born_again {s t : State} (runs : Runs s t) {d : Nat} (over : ended (s d).born.isSome (s d).spent = true) :
    ended (t d).born.isSome (t d).spent = true := by
  have parts : (s d).spent = true ∧ (s d).born = none := by
    revert over
    cases (s d).spent <;> cases (s d).born <;> intro over <;>
      first | exact ⟨rfl, rfl⟩ | simp [ended] at over
  have now : (t d).spent = true ∧ (t d).born = none := by
    induction runs with
    | refl => exact parts
    | step _ step ih => exact ⟨spent_step step ih.1, unborn_step step ih.1 ih.2⟩
  simp [ended, now.1, now.2]

theorem put_edit {s : State} {d x : Nat} {r : Register} (same : r.edit = (s d).edit) : (put s d r x).edit = (s x).edit := by
  by_cases e : x = d
  · rw [e, put_at, same]
  · rw [put_off r e]

/-- What a helper does that finds an unlink the child already refused. -/
theorem refused_finishes {s : State} {p c id : Nat} {linked : Bool} (pending : (s p).edit = some (.unlink c id linked))
    (kept : (s c).refused = some id) : ∃ t, Step s t ∧ (t p).edit = none := by
  cases linked with
  | true => exact ⟨_, .keep p c id pending kept, at_put Register.edit rfl⟩
  | false => exact ⟨_, .uncount p c id pending kept, at_put Register.edit rfl⟩

theorem an_edit_can_always_be_finished {s : State} (runs : Runs start s) {p : Nat} {e : Edit}
    (pending : (s p).edit = some e) : ∃ t, Runs s t ∧ (t p).edit = none := by
  have inv := inv_runs inv_start runs
  cases e with
  | link c =>
    cases v : (s c).spent with
    | true => exact ⟨_, .step .refl (.withdraw p c pending v), at_put Register.edit rfl⟩
    | false =>
      rcases (inv.linking p c pending).2 with born | gone
      · exact ⟨_, .step .refl (.link p c pending born v), at_put Register.edit rfl⟩
      · rw [v] at gone
        cases gone
  | unlink c id linked =>
    cases v : (s c).spent with
    | true => exact ⟨_, .step .refl (.leave p c id linked pending v), at_put Register.edit rfl⟩
    | false =>
      by_cases kept : (s c).refused = some id
      · obtain ⟨t, step, over⟩ := refused_finishes pending kept
        exact ⟨t, .step .refl step, over⟩
      cases f : (s c).free with
      | true =>
        have first := Step.spend p c id linked pending v kept f
        have still : (put s c { s c with spent := true } p).edit = some (.unlink c id linked) :=
          (put_edit (r := { s c with spent := true }) rfl).trans pending
        have gone : (put s c { s c with spent := true } c).spent = true := at_put Register.spent rfl
        exact ⟨_, .step (.step .refl first) (.leave p c id linked still gone), at_put Register.edit rfl⟩
      | false =>
        have first := Step.refuse p c id linked pending v f
        have still : (put s c { s c with refused := some id } p).edit = some (.unlink c id linked) :=
          (put_edit (r := { s c with refused := some id }) rfl).trans pending
        have answer : (put s c { s c with refused := some id } c).refused = some id :=
          at_put Register.refused rfl
        obtain ⟨t, step, over⟩ := refused_finishes still answer
        exact ⟨t, .step (.step .refl first) step, over⟩

/-! ## What each guard is for -/

/-- An end that deletes the register leaves an id that any late attempt bears again. -/
theorem a_forgotten_id_is_born_again (s : State) {c p : Nat} (apart : c ≠ p) :
    ∃ t, Step (put s c fresh) t ∧ (t c).born = some p ∧ (t c).spent = false :=
  ⟨_, .bear c p apart (at_put Register.born rfl) (at_put Register.spent rfl), at_put Register.born rfl,
    at_put Register.spent (at_put Register.spent rfl)⟩

/-- `p` counts `c`, which has ended, and no edit in progress is about it. -/
structure Stuck (s : State) (p c : Nat) : Prop where
  here : c ∈ (s p).kids
  gone : (s c).spent = true
  unborn : (s c).born = none
  link : (s p).edit ≠ some (.link c)
  unlink : ∀ id linked, (s p).edit ≠ some (.unlink c id linked)

theorem stuck_put {s : State} {p c d : Nat} {r : Register} (stuck : Stuck s p c)
    (spent : (s d).spent = true → r.spent = true) (born : (s d).spent = true → (s d).born = none → r.born = none)
    (own : d = p → c ∈ r.kids ∧ r.edit ≠ some (.link c) ∧ ∀ id linked, r.edit ≠ some (.unlink c id linked)) :
    Stuck (put s d r) p c := by
  have now : c ∈ (put s d r p).kids ∧ (put s d r p).edit ≠ some (.link c) ∧
      ∀ id linked, (put s d r p).edit ≠ some (.unlink c id linked) := by
    by_cases e : p = d
    · have here : put s d r p = r := by rw [e, put_at]
      rw [here]
      exact own e.symm
    · rw [put_off r e]
      exact ⟨stuck.here, stuck.link, stuck.unlink⟩
  exact ⟨now.1, put_spent spent stuck.gone, put_born born stuck.gone stuck.unborn, now.2.1, now.2.2⟩

theorem stuck_step {s t : State} {p c : Nat} (stuck : Stuck s p c) (step : Step s t) : Stuck t p c := by
  have same : ∀ d, d = p → c ∈ (s d).kids ∧ (s d).edit ≠ some (.link c) ∧
      ∀ id linked, (s d).edit ≠ some (.unlink c id linked) := by
    intro d e
    rw [e]
    exact ⟨stuck.here, stuck.link, stuck.unlink⟩
  have idle : (none : Option Edit) ≠ some (.link c) ∧ ∀ id linked, (none : Option Edit) ≠ some (.unlink c id linked) :=
    ⟨fun h => no_edit h, fun _ _ h => no_edit h⟩
  have other : ∀ {x q : Nat}, (s x).born = some q → c ≠ x := by
    intro x q born eq
    have unborn := stuck.unborn
    rw [eq, born] at unborn
    cases unborn
  cases step with
  | bear x q _ _ alive =>
    refine stuck_put stuck (fun k => k) (fun gone _ => ?_) (same x)
    rw [alive] at gone
    cases gone
  | openEdge q _ => exact stuck_put stuck (fun k => k) (fun _ b => b) (same q)
  | closeEdge q => exact stuck_put stuck (fun k => k) (fun _ b => b) (same q)
  | promise q x _ _ new _ =>
    refine stuck_put stuck (fun k => k) (fun _ b => b)
      (fun e => ⟨List.mem_cons_of_mem x (same q e).1, fun h => ?_, fun _ _ h => not_unlink h⟩)
    have here := (same q e).1
    rw [same_link h] at here
    exact new here
  | link q x _ _ _ => exact stuck_put stuck (fun k => k) (fun _ b => b) (fun e => ⟨(same q e).1, idle⟩)
  | withdraw q x pending _ =>
    exact stuck_put stuck (fun k => k) (fun _ b => b) (fun e => ⟨mem_without.mpr ⟨(same q e).1,
      fun eq => (same q e).2.1 (by rw [eq]; exact pending)⟩, idle⟩)
  | unlink q x id _ _ _ born _ =>
    exact stuck_put stuck (fun k => k) (fun _ b => b)
      (fun e => ⟨(same q e).1, fun h => not_link h, fun _ _ h => other born (same_unlink h).1⟩)
  | unlinkAbsent q x id _ _ _ born _ =>
    exact stuck_put stuck (fun k => k) (fun _ b => b)
      (fun e => ⟨List.mem_cons_of_mem x (same q e).1, fun h => not_link h, fun _ _ h => other born (same_unlink h).1⟩)
  | spend q x id linked _ _ _ _ => exact stuck_put stuck (fun _ => rfl) (fun _ b => b) (same x)
  | refuse q x id linked _ _ _ => exact stuck_put stuck (fun k => k) (fun _ b => b) (same x)
  | leave q x id linked pending _ =>
    exact stuck_put stuck (fun k => k) (fun _ b => b) (fun e => ⟨mem_without.mpr ⟨(same q e).1,
      fun eq => (same q e).2.2 id linked (by rw [eq]; exact pending)⟩, idle⟩)
  | keep q x id _ _ => exact stuck_put stuck (fun k => k) (fun _ b => b) (fun e => ⟨(same q e).1, idle⟩)
  | uncount q x id pending _ =>
    exact stuck_put stuck (fun k => k) (fun _ b => b) (fun e => ⟨mem_without.mpr ⟨(same q e).1,
      fun eq => (same q e).2.2 id false (by rw [eq]; exact pending)⟩, idle⟩)
  | spendOrphan q x _ _ _ _ => exact stuck_put stuck (fun _ => rfl) (fun _ b => b) (same x)
  | spendFounder x _ _ _ => exact stuck_put stuck (fun _ => rfl) (fun _ b => b) (same x)
  | finish x _ => exact stuck_put stuck (fun k => k) (fun _ _ => rfl) (same x)

/-- A child whose id was spent and ended without an unlink on its parent's register. Nothing takes it off the count, so
the parent is never free and never ends. -/
theorem a_child_spent_elsewhere_holds_its_parent_for_ever {s t : State} {p c : Nat} (stuck : Stuck s p c)
    (runs : Runs s t) : (t p).free = false := by
  have now : Stuck t p c := by
    induction runs with
    | refl => exact stuck
    | step _ step ih => exact stuck_step ih step
  cases f : (t p).free with
  | false => rfl
  | true =>
    have here := now.here
    rw [(free_clear f).1] at here
    cases here

/-! ## A database closed to new readers -/

/-- A new edge may open. -/
def opens (spent closed : Bool) : Bool := !spent && !closed

/-- A child may link. `edge` says that its own edge is open in the same read of the register. -/
def admits (spent closed edge : Bool) : Bool := !spent && (!closed || edge)

theorem opens_shut {spent : Bool} : opens spent true = true → False := by
  cases spent <;> simp [opens]

theorem admits_shut {spent edge : Bool} : admits spent true edge = true → edge = true := by
  cases spent <;> cases edge <;> simp [admits]

/-- The registers with the children that each open edge names, and which databases are closed. -/
structure World where
  reg : State
  doors : Nat → List Nat
  closed : Nat → Bool

/-- `c` is linked to `p`, or its link was promised. An unlink of a child that was never linked counts it without a link. -/
abbrev Linked (s : State) (p c : Nat) : Prop := c ∈ (s p).kids ∧ ∀ id, (s p).edit ≠ some (.unlink c id false)

/-- `c` reads through `p`, or its birth is under way. -/
abbrev Reader (w : World) (p c : Nat) : Prop := c ∈ w.doors p ∨ Linked w.reg p c

/-- Which guards the two admissions ask. Production asks both. -/
structure Rule where
  door : Bool
  ticket : Bool

def asked : Rule := ⟨true, true⟩

inductive Move (rule : Rule) : World → World → Prop
  /-- `close_to_readers`. -/
  | close {w : World} (p : Nat) : Move rule w { w with closed := fun d => if d = p then true else w.closed d }
  /-- `open_birth_edge` and `begin_fork_root_pin`. -/
  | openEdge {w : World} (p c : Nat) (alive : (w.reg p).spent = false)
      (allowed : rule.door = true → opens (w.reg p).spent (w.closed p) = true) :
      Move rule w { w with
        reg := put w.reg p { w.reg p with edges := true }, doors := fun d => if d = p then c :: w.doors p else w.doors d }
  /-- Its own attempt closes the edge, or the disposal prunes an expired one. -/
  | closeEdge {w : World} (p c : Nat) :
      Move rule w { w with
        reg := if (without c (w.doors p)).isEmpty = true then put w.reg p { w.reg p with edges := false } else w.reg,
        doors := fun d => if d = p then without c (w.doors p) else w.doors d }
  /-- `change_child` starts a link. -/
  | promise {w : World} (p c : Nat) (alive : (w.reg p).spent = false) (idle : (w.reg p).edit = none)
      (new : c ∉ (w.reg p).kids) (seen : Of w.reg p c)
      (allowed : rule.ticket = true → admits (w.reg p).spent (w.closed p) (decide (c ∈ w.doors p)) = true) :
      Move rule w { w with
        reg := put w.reg p { w.reg p with kids := c :: (w.reg p).kids, edit := some (.link c) } }
  /-- Every other step. `only_a_promise_links` shows that `quiet` leaves out nothing but a promise. -/
  | other {w : World} {t : State} (step : Step w.reg t) (quiet : ∀ p c, Linked t p c → Linked w.reg p c) :
      Move rule w { w with reg := t }

inductive Moves (rule : Rule) (w : World) : World → Prop
  | refl : Moves rule w w
  | step {v u : World} : Moves rule w v → Move rule v u → Moves rule w u

theorem linked_put {s : State} {d : Nat} {r : Register}
    (own : ∀ c, c ∈ r.kids → (∀ id, r.edit ≠ some (.unlink c id false)) → Linked s d c) :
    ∀ p c, Linked (put s d r) p c → Linked s p c := by
  intro p c h
  unfold Linked at h ⊢
  by_cases e : p = d
  · subst e
    rw [put_at] at h
    exact own c h.1 h.2
  · rw [put_off r e] at h
    exact h

theorem only_a_promise_links {s t : State} (step : Step s t) :
    (∀ p c, Linked t p c → Linked s p c) ∨
      ∃ p c, t = put s p { s p with kids := c :: (s p).kids, edit := some (.link c) } := by
  cases step with
  | promise p c _ _ _ _ => exact .inr ⟨p, c, rfl⟩
  | bear _ _ _ _ _ => exact .inl (linked_put fun _ m e => ⟨m, e⟩)
  | openEdge _ _ => exact .inl (linked_put fun _ m e => ⟨m, e⟩)
  | closeEdge _ => exact .inl (linked_put fun _ m e => ⟨m, e⟩)
  | link p c pending _ _ =>
    exact .inl (linked_put fun _ m _ => ⟨m, fun _ h => by rw [pending] at h; exact not_unlink h⟩)
  | withdraw p c pending _ =>
    exact .inl (linked_put fun _ m _ => ⟨(mem_without.mp m).1, fun _ h => by rw [pending] at h; exact not_unlink h⟩)
  | unlink p c id _ idle _ _ _ =>
    exact .inl (linked_put fun _ m _ => ⟨m, fun _ h => by rw [idle] at h; exact no_edit h⟩)
  | unlinkAbsent p c id _ idle _ _ _ =>
    refine .inl (linked_put fun x m e => ⟨?_, fun _ h => by rw [idle] at h; exact no_edit h⟩)
    rcases List.mem_cons.mp m with same | here
    · subst same
      exact absurd rfl (e id)
    · exact here
  | spend _ _ _ _ _ _ _ _ => exact .inl (linked_put fun _ m e => ⟨m, e⟩)
  | refuse _ _ _ _ _ _ _ => exact .inl (linked_put fun _ m e => ⟨m, e⟩)
  | leave p c id linked pending _ =>
    exact .inl (linked_put fun _ m _ => ⟨(mem_without.mp m).1,
      fun _ h => (mem_without.mp m).2 (by rw [pending] at h; exact (same_unlink h).1)⟩)
  | keep p c id pending _ =>
    exact .inl (linked_put fun _ m _ => ⟨m, fun _ h => by rw [pending] at h; cases h⟩)
  | uncount p c id pending _ =>
    exact .inl (linked_put fun _ m _ => ⟨(mem_without.mp m).1,
      fun _ h => (mem_without.mp m).2 (by rw [pending] at h; exact (same_unlink h).1)⟩)
  | spendOrphan _ _ _ _ _ _ => exact .inl (linked_put fun _ m e => ⟨m, e⟩)
  | spendFounder _ _ _ _ => exact .inl (linked_put fun _ m e => ⟨m, e⟩)
  | finish _ _ => exact .inl (linked_put fun _ m e => ⟨m, e⟩)

/-- The laws above hold for these runs too. -/
theorem every_move_is_a_lifecycle_run {rule : Rule} {w v : World} (move : Move rule w v) : Runs w.reg v.reg := by
  cases move with
  | close _ => exact .refl
  | openEdge p _ alive _ => exact .step .refl (.openEdge p alive)
  | closeEdge p c =>
    by_cases last : (without c (w.doors p)).isEmpty = true
    · have same : (if (without c (w.doors p)).isEmpty = true then put w.reg p { w.reg p with edges := false } else w.reg) =
          put w.reg p { w.reg p with edges := false } := ite_eq_left last
      show Runs w.reg (if (without c (w.doors p)).isEmpty = true then _ else _)
      rw [same]
      exact .step .refl (.closeEdge p)
    · have same : (if (without c (w.doors p)).isEmpty = true then put w.reg p { w.reg p with edges := false } else w.reg) =
          w.reg := ite_eq_right last
      show Runs w.reg (if (without c (w.doors p)).isEmpty = true then _ else _)
      rw [same]
      exact .refl
  | promise p c alive idle new seen _ => exact .step .refl (.promise p c alive idle new seen)
  | other step _ => exact .step .refl step

theorem linked_edges {s : State} {d : Nat} {open_ : Bool} {p c : Nat} (h : Linked (put s d { s d with edges := open_ }) p c) :
    Linked s p c := linked_put (r := { s d with edges := open_ }) (fun _ m e => ⟨m, e⟩) p c h

theorem closed_move {w v : World} (move : Move asked w v) {p : Nat} (shut : w.closed p = true) :
    v.closed p = true ∧ ∀ c, Reader v p c → Reader w p c := by
  cases move with
  | close q =>
    refine ⟨?_, fun _ h => h⟩
    by_cases e : p = q
    · exact ite_eq_left e
    · exact (ite_eq_right e).trans shut
  | openEdge q x _ allowed =>
    refine ⟨shut, fun c h => ?_⟩
    have off : p ≠ q := by
      intro e
      have ok := allowed rfl
      rw [← e, shut] at ok
      exact opens_shut ok
    rcases h with door | linked
    · have door' : c ∈ (if p = q then x :: w.doors q else w.doors p) := door
      rw [ite_eq_right off] at door'
      exact .inl door'
    · exact .inr (linked_edges linked)
  | closeEdge q x =>
    refine ⟨shut, fun c h => ?_⟩
    rcases h with door | linked
    · have door' : c ∈ (if p = q then without x (w.doors q) else w.doors p) := door
      by_cases e : p = q
      · rw [ite_eq_left e] at door'
        rw [e]
        exact .inl (mem_without.mp door').1
      · rw [ite_eq_right e] at door'
        exact .inl door'
    · have linked' : Linked (if (without x (w.doors q)).isEmpty = true then
          put w.reg q { w.reg q with edges := false } else w.reg) p c := linked
      by_cases last : (without x (w.doors q)).isEmpty = true
      · rw [ite_eq_left last] at linked'
        exact .inr (linked_edges linked')
      · rw [ite_eq_right last] at linked'
        exact .inr linked'
  | promise q x _ idle _ _ allowed =>
    refine ⟨shut, fun c h => ?_⟩
    rcases h with door | linked
    · exact .inl door
    · have linked' : Linked (put w.reg q { w.reg q with kids := x :: (w.reg q).kids, edit := some (.link x) }) p c := linked
      by_cases e : p = q
      · subst e
        unfold Linked at linked'
        rw [put_at] at linked'
        rcases List.mem_cons.mp linked'.1 with same | here
        · have ok := allowed rfl
          rw [shut] at ok
          rw [same]
          exact .inl (of_decide_eq_true (admits_shut ok))
        · exact .inr ⟨here, fun _ held => by rw [idle] at held; exact no_edit held⟩
      · unfold Linked at linked'
        rw [put_off _ e] at linked'
        exact .inr linked'
  | other _ quiet =>
    refine ⟨shut, fun c h => ?_⟩
    rcases h with door | linked
    · exact .inl door
    · exact .inr (quiet p c linked)

/-- Whoever reads through a closed database already did when it closed, over any run. -/
theorem a_closed_database_gets_no_new_reader {w v : World} (moves : Moves asked w v) {p : Nat} (shut : w.closed p = true) :
    v.closed p = true ∧ ∀ c, Reader v p c → Reader w p c := by
  induction moves with
  | refl => exact ⟨shut, fun _ h => h⟩
  | step _ move ih =>
    have next := closed_move move ih.1
    exact ⟨next.1, fun c h => ih.2 c (next.2 c h)⟩

/-- `c` reads through `p`, itself or by way of others. -/
inductive Below (w : World) (p : Nat) : Nat → Prop
  | self : Below w p p
  | next {q c : Nat} : Below w p q → Reader w q c → Below w p c

/-- `relatives` in `disposal_evidence.rs`. `ended` holds the database and the ended relatives below it, each closed, and
`named` everyone else that was read as a reader of one of them. The reads may come one after the other: by the law above,
what was read of a closed database still bounds its readers when the last read is done. -/
theorem everyone_below_descends_from_a_named_one {w v : World} (moves : Moves asked w v) {ended named : Nat → Prop}
    (shut : ∀ d, ended d → w.closed d = true) (read : ∀ d c, ended d → Reader w d c → ended c ∨ named c)
    {p c : Nat} (from_ : ended p) (below : Below v p c) : ended c ∨ ∃ l, named l ∧ Below v l c := by
  induction below with
  | self => exact .inl from_
  | next _ reads ih =>
    rcases ih with over | ⟨l, known, path⟩
    · rcases read _ _ over ((a_closed_database_gets_no_new_reader moves (shut _ over)).2 _ reads) with over' | known
      · exact .inl over'
      · exact .inr ⟨_, known, .self⟩
    · exact .inr ⟨l, known, .next path reads⟩

/-! ### What the close, the door and the ticket are for -/

/-- Child 1 has recorded its parent 0. -/
def recorded : World := ⟨put start 1 { fresh with born := some 0 }, fun _ => [], fun _ => false⟩

/-- A fork that was under way when the database closed is born. Afterwards no edge is open and no edit is in progress, and
only the list of children names it. A disposal that read the family register before the link and then only these two finds
nobody. -/
theorem a_register_without_edges_can_have_a_child :
    ∃ v, Moves asked recorded v ∧ v.closed 0 = true ∧ v.doors 0 = [] ∧ (v.reg 0).edit = none ∧ Linked v.reg 0 1 := by
  have opened := Move.openEdge (rule := asked) (w := recorded) 0 1 rfl (fun _ => rfl)
  have shut := Moves.step (Moves.step .refl opened) (.close 0)
  have promised := Moves.step shut (.promise 0 1 rfl rfl
    (fun m => by have none_ : 1 ∈ ([] : List Nat) := m; cases none_) (Or.inl rfl) (fun _ => rfl))
  have linked := Moves.step promised (.other (.link 0 1 rfl rfl rfl)
    (linked_put fun _ m _ => ⟨m, fun _ h => not_unlink h⟩))
  exact ⟨_, Moves.step linked (.closeEdge 0 1), rfl, rfl, rfl, List.mem_cons_self, fun _ h => no_edit h⟩

/-- A fork that found the parent before its disposal opens its edge after it. -/
theorem without_the_door_an_edge_opens_after_the_close {w : World} {p c : Nat} (alive : (w.reg p).spent = false) :
    ∃ v, Move ⟨false, true⟩ w v ∧ v.closed p = w.closed p ∧ Reader v p c := by
  refine ⟨_, .openEdge p c alive (fun h => absurd (show false = true from h) Bool.false_ne_true), rfl, Or.inl ?_⟩
  show c ∈ (if p = p then c :: w.doors p else w.doors p)
  have here : (if p = p then c :: w.doors p else w.doors p) = c :: w.doors p := ite_eq_left rfl
  rw [here]
  exact List.mem_cons_self

/-- The edge of the attempt was pruned, so no edge is open, and the attempt is born all the same. -/
theorem without_the_ticket_a_pruned_attempt_is_born {w : World} {p c : Nat} (alive : (w.reg p).spent = false)
    (idle : (w.reg p).edit = none) (new : c ∉ (w.reg p).kids) (seen : Of w.reg p c) :
    ∃ v, Move ⟨true, false⟩ w v ∧ v.closed p = w.closed p ∧ v.doors = w.doors ∧ Linked v.reg p c := by
  refine ⟨_, .promise p c alive idle new seen (fun h => absurd (show false = true from h) Bool.false_ne_true), rfl, rfl, ?_⟩
  show c ∈ (put w.reg p { w.reg p with kids := c :: (w.reg p).kids, edit := some (.link c) } p).kids ∧
    ∀ id, (put w.reg p { w.reg p with kids := c :: (w.reg p).kids, edit := some (.link c) } p).edit ≠ some (.unlink c id false)
  rw [put_at]
  exact ⟨List.mem_cons_self, fun _ h => not_unlink h⟩

end RTDB.System.Compose.Lifecycle
