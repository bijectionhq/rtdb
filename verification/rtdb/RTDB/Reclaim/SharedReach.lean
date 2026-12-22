import RTDB.Reclaim.Kernel

/-!
Shared object reachability across a fork lineage.

Production correspondence.
`rust/crates/reclaim/src/reach.rs` `reach` (in-memory `ReachEvidence`) and
`rust/crates/erasure/src/passes/collection.rs` `Collection::stream_reach` (paginated closure up to
`MAX_CLOSURE_MEMBERS`) both answer one question for a candidate object `key` of database `origin`:
which member of the sharing lineage still reads it.
- `Readers` is `ReachReaders`, `counted` is the per-member root choice of both walks
  (`OtherThan(excluded)` counts only the excluded member's `fork_pins`, `Live` skips disposed members,
  every other case counts `member_roots`).
- `Birth` is one `BirthReference`, seen as the child's `incoming_birth` and as one entry of the parent's
  `outgoing_births` (`live_birth_catalogs_page` in the streaming walk).
- `Visits` is the sharing component of `origin` for `key`: the walk crosses a birth in either direction only
  when that birth catalog shares the key (`birth_may_share`, `birth_shares_cached`).
  A birth outlives its own pages and the originals it names. Only a page names what is behind it, and only the keyring
  of an original names its replacement. Production therefore crosses a birth whose walk met a gap as if it shared the key.
- `Reached` is a `Some(reader)` answer: a visited member's counted root names the key. A birth reference keeps nothing by
  itself. While a child has no root of its own its birth root is one of its `memberRoots`, and that keeps the pages and
  the files of the birth catalog alike.

The walks refine `Reached` only under complete evidence; missing evidence is `Err(MissingEvidence)` or
`reach_limit()` and never `None`.
That refinement (the frontier order is the Verus `reach_step` contract) is an obligation, not a theorem here.

Laws.
- `unreached_iff`: no reader exists exactly when every member of the key's sharing component has released it from
  every counted root; this is the joint release condition.
- `deletion_requires_joint_release`: the kernel's `Delete` (`decideRemoval`) entails that condition together with a
  settled retirement and no live claim.
- `retained_root_keeps_shared_object`: one retained root (newest, failover predecessor, restore anchor or fork pin)
  of any member of the component keeps the object for every member.
- `reached_component`: overlapping leaves decide on one closure.
- `Reached.widen`, `Unreached.of_widen`: a truncated closure may keep but never licenses deletion;
  `Example.partial_closure_cannot_authorize_deletion` separates the two.
- `Reached.past_gap`, `Unreached.of_gap`: crossing more births than share the key loses no reader, so a deletion
  that the wider walk licenses is licensed on the exact sharing relation.
- `Example.a_birth_page_stays_while_the_child_reads_through_it`, `Example.a_birth_page_goes_with_the_childs_own_root`:
  the pages of a birth catalog live as long as the child has no root of its own, and no longer.
  `Example.a_lost_page_hides_no_reader`: once they went, the wider walk still finds the child that reads a shared file.
- `Example.overlapping_leaves_collect_last`: the first disposed leaf keeps a shared object for its live sibling,
  and the last leaf collects it once every other member has released it.

Neighbouring laws.
- Joint deletion (`Bijection.Laws.Construction.JointDeletion`, not imported here): its `reachable` instance takes
  `live` to be the counted roots of the component's members and `reach` to be `Visits` followed by `rootObjects`,
  so `unreached_iff` is the native removal test it licenses.
  Its `replaced` instance shows reachability is sufficient but not necessary; native removal stays on the
  reachability side and frees a superseded piece only once its root is retired.
- Root retention (`RTDB.Reclaim.RootRetention`, `rank_root_objects`): a root it keeps (newest, failover
  predecessor, restore anchor, registered, fork edge, birth or pin) enters this model only once the collector
  projects it into the member's current roots (`memberRoots`) or fork pins (`forkPins`); from there
  `retained_root_keeps_shared_object` carries its veto to every member of the object's sharing component.
  That projection is the collector's obligation, not a theorem here.
-/

namespace RTDB.Reclaim.SharedReach

open RTDB.Reclaim.Kernel (Db Coverage Removal KeepReason decideRemoval
  a_deletion_is_settled_unreached_and_unclaimed)

abbrev Root := Nat
abbrev Key := Nat

/-- `ReachReaders`. -/
inductive Readers where
  | any
  | otherThan (excluded : Db)
  | live
  deriving DecidableEq

/-- One `BirthReference`: `child`'s incoming birth and an outgoing birth of `parent`, through catalog `root`. -/
structure Birth where
  parent : Db
  child : Db
  root : Root
  deriving DecidableEq

/-- One complete projection of `ReachEvidence` over a sharing lineage. -/
structure Lineage where
  disposed : Db → Bool
  memberRoots : Db → List Root
  forkPins : Db → List Root
  rootObjects : Root → Key → Bool
  birthShares : Root → Key → Bool
  births : List Birth

/-- The roots of `member` that count for `readers`. -/
def counted (l : Lineage) : Readers → Db → List Root
  | .otherThan excluded, member => if member = excluded then l.forkPins member else l.memberRoots member
  | .live, member => if l.disposed member = true then [] else l.memberRoots member
  | .any, member => l.memberRoots member

/-- The members the walk from `origin` visits for `key`. -/
inductive Visits (l : Lineage) (key : Key) (origin : Db) : Db → Prop where
  | here : Visits l key origin origin
  | up {b : Birth} : b ∈ l.births → l.birthShares b.root key = true →
      Visits l key origin b.child → Visits l key origin b.parent
  | down {b : Birth} : b ∈ l.births → l.birthShares b.root key = true →
      Visits l key origin b.parent → Visits l key origin b.child

/-- `reach` may answer `Some(reader)`. -/
def Reached (l : Lineage) (readers : Readers) (key : Key) (origin reader : Db) : Prop :=
  Visits l key origin reader ∧ ∃ root ∈ counted l readers reader, l.rootObjects root key = true

/-- `reach` answers `None`. -/
def Unreached (l : Lineage) (readers : Readers) (key : Key) (origin : Db) : Prop :=
  ∀ reader, ¬ Reached l readers key origin reader

/-! ## The sharing component -/

theorem Visits.trans {l : Lineage} {key : Key} {origin middle : Db} (first : Visits l key origin middle) :
    ∀ {last}, Visits l key middle last → Visits l key origin last := by
  intro last second
  induction second with
  | here => exact first
  | up mem shared _ ih => exact .up mem shared ih
  | down mem shared _ ih => exact .down mem shared ih

theorem Visits.symm {l : Lineage} {key : Key} {origin member : Db} (path : Visits l key origin member) :
    Visits l key member origin := by
  induction path with
  | here => exact .here
  | up mem shared _ ih => exact Visits.trans (Visits.down mem shared .here) ih
  | down mem shared _ ih => exact Visits.trans (Visits.up mem shared .here) ih

theorem same_component {l : Lineage} {key : Key} {a b : Db} (path : Visits l key a b) (member : Db) :
    Visits l key a member ↔ Visits l key b member :=
  ⟨fun reach => Visits.trans (Visits.symm path) reach, fun reach => Visits.trans path reach⟩

/-- Two leaves in one sharing component get the same answer for the same readers. -/
theorem reached_component {l : Lineage} {readers : Readers} {key : Key} {a b : Db} (path : Visits l key a b)
    (reader : Db) : Reached l readers key a reader ↔ Reached l readers key b reader := by
  simp only [Reached, same_component path]

theorem unreached_component {l : Lineage} {readers : Readers} {key : Key} {a b : Db}
    (path : Visits l key a b) : Unreached l readers key a ↔ Unreached l readers key b :=
  ⟨fun clear reader reached => clear reader ((reached_component path reader).mpr reached),
    fun clear reader reached => clear reader ((reached_component path reader).mp reached)⟩

/-- A member list closed under sharing births contains the whole component. -/
theorem visits_within {l : Lineage} {key : Key} {origin : Db} {members : List Db} (contains : origin ∈ members)
    (closed : ∀ b ∈ l.births, l.birthShares b.root key = true → (b.child ∈ members ↔ b.parent ∈ members)) :
    ∀ {member}, Visits l key origin member → member ∈ members := by
  intro member path
  induction path with
  | here => exact contains
  | up mem shared _ ih => exact (closed _ mem shared).mp ih
  | down mem shared _ ih => exact (closed _ mem shared).mpr ih

/-! ## The joint release condition -/

theorem unreached_iff {l : Lineage} {readers : Readers} {key : Key} {origin : Db} :
    Unreached l readers key origin ↔
      ∀ member, Visits l key origin member →
        ∀ root ∈ counted l readers member, l.rootObjects root key = false := by
  unfold Unreached Reached
  constructor
  · intro clear member path root held
    cases hit : l.rootObjects root key
    · rfl
    · exact (clear member ⟨path, root, held, hit⟩).elim
  · rintro released reader ⟨path, root, held, hit⟩
    rw [released reader path root held] at hit
    cases hit

theorem deletion_requires_joint_release {Missing : Type} {l : Lineage} {readers : Readers} {key : Key}
    {origin : Db} {coverage : Coverage} {unsettled unrootedTail liveClaim : Bool}
    {answer : Except Missing (Option Db)}
    (sound : answer = .ok none → Unreached l readers key origin)
    (deleted : decideRemoval coverage unsettled answer unrootedTail liveClaim = .ok .delete) :
    coverage = .known ∧ unsettled = false ∧ unrootedTail = false ∧ liveClaim = false ∧
      ∀ member, Visits l key origin member →
        ∀ root ∈ counted l readers member, l.rootObjects root key = false := by
  obtain ⟨known, settled, clear, tail, claim⟩ := a_deletion_is_settled_unreached_and_unclaimed deleted
  exact ⟨known, settled, tail, claim, unreached_iff.mp (sound clear)⟩

theorem retained_root_keeps_shared_object {Missing : Type} {l : Lineage} {readers : Readers} {key : Key}
    {origin member : Db} {root : Root} {coverage : Coverage} {unsettled unrootedTail liveClaim : Bool}
    {answer : Except Missing (Option Db)}
    (sound : answer = .ok none → Unreached l readers key origin)
    (shared : Visits l key origin member) (retained : root ∈ counted l readers member)
    (holds : l.rootObjects root key = true) :
    decideRemoval coverage unsettled answer unrootedTail liveClaim ≠ .ok .delete := by
  intro deleted
  have released := (deletion_requires_joint_release sound deleted).2.2.2.2 member shared root retained
  rw [released] at holds
  cases holds

/-! ## Partial closure -/

/-- `small` is `big` with some births or member roots left unread. -/
structure Truncates (small big : Lineage) : Prop where
  births : ∀ b ∈ small.births, b ∈ big.births
  roots : ∀ member root, root ∈ small.memberRoots member → root ∈ big.memberRoots member
  disposed : small.disposed = big.disposed
  pins : small.forkPins = big.forkPins
  objects : small.rootObjects = big.rootObjects
  shares : small.birthShares = big.birthShares

theorem Visits.widen {small big : Lineage} {key : Key} {origin member : Db} (cut : Truncates small big)
    (path : Visits small key origin member) : Visits big key origin member := by
  induction path with
  | here => exact .here
  | up mem shared _ ih => exact .up (cut.births _ mem) (by rw [← cut.shares]; exact shared) ih
  | down mem shared _ ih => exact .down (cut.births _ mem) (by rw [← cut.shares]; exact shared) ih

theorem counted_widen {small big : Lineage} (cut : Truncates small big) (readers : Readers) (member : Db)
    {root : Root} (held : root ∈ counted small readers member) : root ∈ counted big readers member := by
  cases readers with
  | any => exact cut.roots member root held
  | otherThan excluded =>
    simp only [counted] at held ⊢
    by_cases same : member = excluded
    · rw [ite_eq_left same] at held
      rw [ite_eq_left same, ← cut.pins]
      exact held
    · rw [ite_eq_right same] at held
      rw [ite_eq_right same]
      exact cut.roots member root held
  | live =>
    simp only [counted] at held ⊢
    by_cases gone : small.disposed member = true
    · rw [ite_eq_left gone] at held
      simp at held
    · rw [ite_eq_right gone] at held
      have fresh : ¬ big.disposed member = true := by
        rw [← cut.disposed]
        exact gone
      rw [ite_eq_right fresh]
      exact cut.roots member root held

/-- A reader found on a truncated closure still reads on the complete one: partial evidence may keep. -/
theorem Reached.widen {small big : Lineage} {readers : Readers} {key : Key} {origin reader : Db}
    (cut : Truncates small big) (reached : Reached small readers key origin reader) :
    Reached big readers key origin reader := by
  unfold Reached at reached ⊢
  obtain ⟨path, root, held, hit⟩ := reached
  exact ⟨Visits.widen cut path, root, counted_widen cut readers reader held, by rw [← cut.objects]; exact hit⟩

/-- Only the complete closure's `None` transfers: deletion licensed on it is licensed on any truncation. -/
theorem Unreached.of_widen {small big : Lineage} {readers : Readers} {key : Key} {origin : Db}
    (cut : Truncates small big) (clear : Unreached big readers key origin) : Unreached small readers key origin :=
  fun reader reached => clear reader (Reached.widen cut reached)

/-! ## Births that may share -/

/-- `l`, walked with a relation that crosses every birth that shares the key, and possibly more. -/
def Lineage.crossing (l : Lineage) (mayShare : Root → Key → Bool) : Lineage := { l with birthShares := mayShare }

theorem Visits.past_gap {l : Lineage} {mayShare : Root → Key → Bool} {key : Key} {origin member : Db}
    (shares : ∀ root, l.birthShares root key = true → mayShare root key = true)
    (path : Visits l key origin member) : Visits (l.crossing mayShare) key origin member := by
  induction path with
  | here => exact .here
  | up mem shared _ ih => exact .up (l := l.crossing mayShare) mem (shares _ shared) ih
  | down mem shared _ ih => exact .down (l := l.crossing mayShare) mem (shares _ shared) ih

theorem Reached.past_gap {l : Lineage} {mayShare : Root → Key → Bool} {readers : Readers} {key : Key}
    {origin reader : Db} (shares : ∀ root, l.birthShares root key = true → mayShare root key = true)
    (reached : Reached l readers key origin reader) : Reached (l.crossing mayShare) readers key origin reader := by
  have same : counted (l.crossing mayShare) readers reader = counted l readers reader := by cases readers <;> rfl
  unfold Reached at reached ⊢
  obtain ⟨path, root, held, hit⟩ := reached
  exact ⟨path.past_gap shares, root, by rw [same]; exact held, hit⟩

theorem Unreached.of_gap {l : Lineage} {mayShare : Root → Key → Bool} {readers : Readers} {key : Key} {origin : Db}
    (shares : ∀ root, l.birthShares root key = true → mayShare root key = true)
    (clear : Unreached (l.crossing mayShare) readers key origin) : Unreached l readers key origin :=
  fun reader reached => clear reader (reached.past_gap shares)

/-! ## Two leaves of one parent sharing one object -/

namespace Example

/-- Parent `0` forked leaf `1` through birth catalog `10`. -/
def leafBirth : Birth := ⟨0, 1, 10⟩

/-- Parent `0` forked sibling `2` through birth catalog `11`. -/
def siblingBirth : Birth := ⟨0, 2, 11⟩

/-- Both birth catalogs share object `7`; the parent's current root `20` no longer names it, the disposed leaf `1`
has no current root, and the sibling's current root `22` still reads it. -/
def shared : Lineage where
  disposed := fun member => member == 1
  memberRoots := fun member => if member = 0 then [20] else if member = 2 then [22] else []
  forkPins := fun _ => []
  rootObjects := fun root key => root == 22 && key == 7
  birthShares := fun root key => (root == 10 || root == 11) && key == 7
  births := [leafBirth, siblingBirth]

/-- The same lineage with the parent's outgoing birth to the sibling unread. -/
def truncated : Lineage := { shared with births := [leafBirth] }

theorem truncates : Truncates truncated shared where
  births := by decide
  roots := fun _ _ held => held
  disposed := rfl
  pins := rfl
  objects := rfl
  shares := rfl

theorem leaf_reaches_sibling : Visits shared 7 1 2 :=
  .down (b := siblingBirth) (by decide) rfl (.up (b := leafBirth) (by decide) rfl .here)

theorem sibling_keeps_for_leaf : Reached shared (.otherThan 1) 7 1 2 := by
  unfold Reached
  exact ⟨leaf_reaches_sibling, 22, by decide, rfl⟩

theorem truncated_unreached : Unreached truncated (.otherThan 1) 7 1 := by
  refine unreached_iff.mpr fun member path root held => ?_
  have within : member ∈ [0, 1] := visits_within (by decide) (by decide) path
  have table : ∀ member ∈ [0, 1], ∀ root ∈ counted truncated (.otherThan 1) member,
      truncated.rootObjects root 7 = false := by decide
  exact table member within root held

theorem last_leaf_collects : Unreached shared (.otherThan 2) 7 2 := by
  refine unreached_iff.mpr fun member path root held => ?_
  have within : member ∈ [0, 1, 2] := visits_within (by decide) (by decide) path
  have table : ∀ member ∈ [0, 1, 2], ∀ root ∈ counted shared (.otherThan 2) member,
      shared.rootObjects root 7 = false := by decide
  exact table member within root held

/-- The leaf's collection keeps object `7` for its sibling; the sibling's own disposal later collects it. -/
theorem overlapping_leaves_collect_last :
    Visits shared 7 1 2 ∧ Reached shared (.otherThan 1) 7 1 2 ∧ Unreached shared (.otherThan 2) 7 2 :=
  ⟨leaf_reaches_sibling, sibling_keeps_for_leaf, last_leaf_collects⟩

/-- A closure that stops at the parent answers `None` and the kernel deletes an object the sibling still reads;
the complete closure answers the sibling and the kernel keeps. -/
theorem partial_closure_cannot_authorize_deletion :
    Truncates truncated shared ∧ Unreached truncated (.otherThan 1) 7 1 ∧
      Reached shared (.otherThan 1) 7 1 2 ∧
      decideRemoval (Missing := Unit) .known false (.ok none) false false = .ok .delete ∧
      decideRemoval (Missing := Unit) .known false (.ok (some 2)) false false = .ok (.keep (.reachableBy 2)) :=
  ⟨truncates, truncated_unreached, sibling_keeps_for_leaf, rfl, rfl⟩

/-! ### The pages of a birth catalog -/

/-- Child `1` of parent `0` was born through catalog `10`, whose page is key `9` and which names the shared file `7`. The
parent's current root `20` names neither. `roots` are the current roots of the child, and its own root `12` still reads
the file. -/
def born (roots : List Root) : Lineage where
  disposed := fun _ => false
  memberRoots := fun member => if member = 0 then [20] else if member = 1 then roots else []
  forkPins := fun _ => []
  rootObjects := fun root key => (root == 10 && (key == 9 || key == 7)) || (root == 12 && key == 7)
  birthShares := fun root key => root == 10 && (key == 9 || key == 7)
  births := [leafBirth]

theorem a_birth_page_stays_while_the_child_reads_through_it : Reached (born [10]) .any 9 0 1 := by
  unfold Reached
  exact ⟨.down (b := leafBirth) (by decide) rfl .here, 10, by decide, rfl⟩

/-- Nobody reads the page again, though the birth reference stands. -/
theorem a_birth_page_goes_with_the_childs_own_root : Unreached (born [12]) .any 9 0 := by
  refine unreached_iff.mpr fun member path root held => ?_
  have within : member ∈ [0, 1] := visits_within (by decide) (by decide) path
  have table : ∀ member ∈ [0, 1], ∀ root ∈ counted (born [12]) .any member,
      (born [12]).rootObjects root 9 = false := by decide
  exact table member within root held

/-- The page is gone, so the walk of the birth names nothing and is gapped. The collector crosses the birth, and the
child's own root keeps the file. A walk that took the gap for an answer would delete it. -/
theorem a_lost_page_hides_no_reader :
    Reached ((born [12]).crossing fun _ _ => true) .any 7 0 1 ∧
      Unreached ((born [12]).crossing fun _ _ => false) .any 7 0 := by
  constructor
  · unfold Reached
    exact ⟨.down (b := leafBirth) (by decide) rfl .here, 12, by decide, rfl⟩
  · refine unreached_iff.mpr fun member path root held => ?_
    have within : member ∈ [0] := visits_within (by decide) (by decide) path
    have table : ∀ member ∈ [0], ∀ root ∈ counted ((born [12]).crossing fun _ _ => false) .any member,
        ((born [12]).crossing fun _ _ => false).rootObjects root 7 = false := by decide
    exact table member within root held

end Example

end RTDB.Reclaim.SharedReach
