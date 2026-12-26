import Std

namespace RTDB.Erase.PageSuccessors

structure Leaf where
  object : Nat
  page : Nat
  deriving DecidableEq

structure Link where
  scope : Nat
  patch : Leaf
  deriving DecidableEq

def coverPunctured (failure : Option Bool) : Prop := failure = some true

/-- The replacement walk ends before its first invalid patch.
An empty prefix leaves no entry under the selected leaf. -/
def validPrefix (total : Nat) (bad : Option Nat) : Nat := min total (bad.getD total)

def storedPrefix (count : Nat) : Option Nat := if count = 0 then none else some count

def replacement (total : Nat) (bad : Option Nat) : Option Nat × Bool :=
  (storedPrefix (validPrefix total bad), decide (validPrefix total bad = total))

theorem a_failed_replacement_preserves_only_the_accepted_prefix (total index : Nat) (bad : index < total) :
    replacement total (some index) = (storedPrefix index, false) := by
  simp [replacement, validPrefix, Nat.min_eq_right (Nat.le_of_lt bad), Nat.ne_of_lt bad]

theorem complete_replacement (total : Nat) :
    replacement total none = (storedPrefix total, true) := by
  simp [replacement, validPrefix]

theorem no_entry_before_the_first_patch (total : Nat) : (replacement total (some 0)).1 = none := by
  simp [replacement, validPrefix, storedPrefix]

theorem other_failures_are_not_punctures : ¬ coverPunctured (some false) ∧ ¬ coverPunctured none := by
  simp [coverPunctured]

#print axioms a_failed_replacement_preserves_only_the_accepted_prefix
#print axioms complete_replacement
#print axioms no_entry_before_the_first_patch
#print axioms other_failures_are_not_punctures

def nearest (links : Nat → Option Leaf) : List Nat → Option Leaf
  | [] => none
  | scope :: ancestors => (links scope).orElse (fun () => nearest links ancestors)

theorem a_local_scope_precedes_ancestors (links : Nat → Option Leaf) (scope : Nat)
    (ancestors : List Nat) (patch : Leaf) (localLink : links scope = some patch) :
    nearest links (scope :: ancestors) = some patch := by
  simp [nearest, localLink]

theorem an_absent_scope_defers_to_ancestors (links : Nat → Option Leaf) (scope : Nat)
    (ancestors : List Nat) (absent : links scope = none) :
    nearest links (scope :: ancestors) = nearest links ancestors := by
  simp [nearest, absent]

def follow (read : Leaf → Option Leaf) : Nat → Leaf → Option Leaf
  | 0, _ => none
  | budget + 1, leaf =>
      match read leaf with
      | none => some leaf
      | some next => follow read budget next

inductive Path (read : Leaf → Option Leaf) : Leaf → Leaf → Prop where
  | here (leaf : Leaf) : Path read leaf leaf
  | next {leaf next target : Leaf} (linked : read leaf = some next) (rest : Path read next target) :
      Path read leaf target

theorem the_untouched_page_stays_at_its_original_leaf (read : Leaf → Option Leaf) (budget : Nat)
    (leaf : Leaf) (unpatched : read leaf = none) : follow read (budget + 1) leaf = some leaf := by
  simp [follow, unpatched]

theorem a_followed_page_is_reachable_and_has_no_applicable_successor
    {read : Leaf → Option Leaf} {budget : Nat} {origin target : Leaf}
    (resolved : follow read budget origin = some target) : Path read origin target ∧ read target = none := by
  induction budget generalizing origin with
  | zero => simp [follow] at resolved
  | succ budget ih =>
      cases edge : read origin with
      | none =>
          have same : origin = target := by simpa [follow, edge] using resolved
          subst origin
          exact ⟨.here target, edge⟩
      | some next =>
          obtain ⟨path, terminal⟩ := ih (by simpa [follow, edge] using resolved)
          exact ⟨.next edge path, terminal⟩

def readOver (links : List Link) (lineage : List Nat) : Option (List Link) :=
  if links.any (fun link => decide (link.scope ∈ lineage)) then none else some links

theorem a_fresh_over_has_no_link_the_view_would_follow {links over : List Link} {lineage : List Nat}
    (checked : readOver links lineage = some over) :
    over = links ∧ ∀ link ∈ over, link.scope ∉ lineage := by
  by_cases found : links.any (fun link => decide (link.scope ∈ lineage)) = true
  · simp [readOver, found] at checked
  · have same : links = over := by simpa [readOver, found] using checked
    subst over
    refine ⟨rfl, ?_⟩
    intro link member visible
    exact found (List.any_eq_true.mpr ⟨link, member, by simp [visible]⟩)

structure LeafState where
  links : List Link
  punctured : Bool
  deriving DecidableEq

def swap (current : LeafState) (over : List Link) (addition : Link) (outside : Bool) : Option LeafState :=
  let rest := current.links.filter (fun link => decide (link ≠ addition))
  if rest = over then some ⟨addition :: rest, current.punctured || !outside⟩ else none

theorem a_changed_predecessor_refuses_the_whole_leaf_edit (current : LeafState) (over : List Link)
    (addition : Link) (outside : Bool) (changed : current.links.filter (fun link => decide (link ≠ addition)) ≠ over) :
    swap current over addition outside = none := by
  unfold swap
  rw [ite_eq_right changed]

theorem a_landed_edit_inserts_the_successor_and_punctures_only_with_no_outside_reach
    {current next : LeafState} {over : List Link} {addition : Link} {outside : Bool}
    (landed : swap current over addition outside = some next) :
    addition ∈ next.links ∧ next.punctured = (current.punctured || !outside) := by
  by_cases still : current.links.filter (fun link => decide (link ≠ addition)) = over
  · have same : (⟨addition :: over, current.punctured || !outside⟩ : LeafState) = next := by
      unfold swap at landed
      rw [ite_eq_left still, still] at landed
      exact Option.some.inj landed
    subst next
    exact ⟨by simp, rfl⟩
  · unfold swap at landed
    rw [ite_eq_right still] at landed
    cases landed

theorem a_competing_visible_link_invalidates_an_older_edit
    {over : List Link} {lineage : List Nat} {racing addition : Link}
    (recorded : readOver over lineage = some over) (visible : racing.scope ∈ lineage)
    (different : racing ≠ addition) (punctured outside : Bool) :
    swap ⟨racing :: over, punctured⟩ over addition outside = none := by
  apply a_changed_predecessor_refuses_the_whole_leaf_edit
  intro same
  have listed : racing ∈ over := by
    rw [← same]
    simp [different]
  exact (a_fresh_over_has_no_link_the_view_would_follow recorded).2 racing listed visible

/-- Project the final edits to metadata links in send order, including links
without punctures. A record denotes the exact encoded descriptor under the
immutable-name and digest premises. A readback is indexed by its patch. -/
structure Publisher where
  ring : Nat
  current : LeafState
  over : List Link
  addition : Link
  outside : Bool
  record : Nat

/-- Only InStep or a serving commit followed in recovery contributes a reply.
An unknown write, a failed follow or an interruption ends the available prefix.
Repeated ring identities do not identify two different sends. -/
def retirementReady (readback : Leaf → Option Nat) :
    List Publisher → List (Nat × LeafState) → Bool
  | [], [] => true
  | p :: ps, (ring, next) :: rest =>
      decide (readback p.addition.patch = some p.record) &&
      decide (ring = p.ring) &&
      decide (swap p.current p.over p.addition p.outside = some next) &&
      retirementReady readback ps rest
  | _, _ => false

theorem retirement_requires_every_publication {readback : Leaf → Option Nat}
    {publishers : List Publisher} {replies : List (Nat × LeafState)}
    (ready : retirementReady readback publishers replies = true) :
    replies.length = publishers.length ∧
    ∀ p ∈ publishers, readback p.addition.patch = some p.record ∧
      ∃ next, (p.ring, next) ∈ replies ∧ p.addition ∈ next.links ∧
        next.punctured = (p.current.punctured || !p.outside) := by
  induction publishers generalizing replies with
  | nil =>
    cases replies <;> simp_all [retirementReady]
  | cons head tail ih =>
    cases replies with
    | nil => simp [retirementReady] at ready
    | cons reply rest =>
      obtain ⟨ring, next⟩ := reply
      simp only [retirementReady, Bool.and_eq_true, decide_eq_true_eq, and_assoc] at ready
      obtain ⟨observed, same, landed, more⟩ := ready
      subst ring
      obtain ⟨size, later⟩ := ih more
      refine ⟨by simp [size], ?_⟩
      intro p member
      rcases List.mem_cons.mp member with rfl | inTail
      · exact ⟨observed, next, List.mem_cons_self ..,
          a_landed_edit_inserts_the_successor_and_punctures_only_with_no_outside_reach landed⟩
      · obtain ⟨read, after, seen, link⟩ := later p inTail
        exact ⟨read, after, List.mem_cons_of_mem _ seen, link⟩

theorem interrupted_cross_ring_prefix {readback : Leaf → Option Nat}
    {publishers : List Publisher} {replies : List (Nat × LeafState)}
    (short : replies.length < publishers.length) :
    retirementReady readback publishers replies ≠ true := by
  intro ready
  exact (Nat.ne_of_lt short) (retirement_requires_every_publication ready).1

/-- The order here is the caller's order, not provider delivery order.
A Behind response has an exact primary read but needs the subsequent follow.
Neither stop nor unknown contributes a send to the confirmed prefix. -/
inductive SwapReply where
  | inStep (ring : Nat) (next : LeafState)
  | behind (ring : Nat) (next : LeafState) (followedInRecovery : Bool)
  | unknown
  | refused

def confirmedPrefix : List SwapReply → List (Nat × LeafState)
  | [] => []
  | .inStep ring next :: rest | .behind ring next true :: rest =>
    (ring, next) :: confirmedPrefix rest
  | .behind _ _ false :: _ | .unknown :: _ | .refused :: _ => []

theorem timeout_cannot_gain_credit_from_later_replies
    (readback : Leaf → Option Nat) (p : Publisher) (ps : List Publisher)
    (earlier later : List SwapReply) (owed : earlier.length < (p :: ps).length) :
    retirementReady readback (p :: ps) (confirmedPrefix (earlier ++ (.unknown :: later))) ≠ true := by
  apply interrupted_cross_ring_prefix
  refine Nat.lt_of_le_of_lt ?_ owed
  clear owed
  induction earlier with
  | nil => simp [confirmedPrefix]
  | cons reply tail ih =>
    cases reply with
    | behind ring next followedInRecovery =>
      cases followedInRecovery <;> simp [confirmedPrefix, ih]
    | inStep => simp [confirmedPrefix, ih]
    | unknown | refused => simp [confirmedPrefix]

/-- A repair projects one changing metadata edge, before later links
    carrying the same overlay. The origin names the domain, issuer and erase
    position recovered independently from the metadata and page locators. -/
structure Origin where
  domain : Nat
  issuer : Nat
  position : Nat
  deriving DecidableEq

def repair (issuer : Nat) (metadata page : Origin) (prior actual : Option Leaf)
    (target : Leaf) (next : Option Leaf) : Option Link :=
  if metadata = page ∧ metadata.issuer = issuer ∧ prior = actual ∧ next = none then
    some ⟨metadata.issuer, target⟩
  else none

theorem repair_requires_original_edge {issuer : Nat} {metadata page : Origin}
    {prior actual next : Option Leaf} {target : Leaf} {link : Link}
    (sent : repair issuer metadata page prior actual target next = some link) :
    metadata = page ∧ page.issuer = issuer ∧ prior = actual ∧ next = none ∧
      link = ⟨page.issuer, target⟩ := by
  unfold repair at sent
  split at sent
  · rename_i h
    obtain ⟨rfl, same, edge, terminal⟩ := h
    exact ⟨rfl, same, edge, terminal, (Option.some.inj sent).symm⟩
  · contradiction

theorem repair_and_retirement {issuer : Nat} {metadata page : Origin}
    {prior actual next : Option Leaf} {target : Leaf} {p : Publisher}
    {publishers : List Publisher} {replies : List SwapReply} {readback : Leaf → Option Nat}
    (edge : repair issuer metadata page prior actual target next = some p.addition)
    (scheduled : p ∈ publishers)
    (ready : retirementReady readback publishers (confirmedPrefix replies) = true) :
    metadata = page ∧ prior = actual ∧ readback target = some p.record ∧
      ∃ state, (p.ring, state) ∈ confirmedPrefix replies ∧ (⟨issuer, target⟩ : Link) ∈ state.links := by
  obtain ⟨same, owner, previous, _, link⟩ := repair_requires_original_edge edge
  obtain ⟨read, state, reply, installed, _⟩ := (retirement_requires_every_publication ready).2 p scheduled
  rw [link] at read installed
  rw [owner] at installed
  exact ⟨same, previous, read, state, reply, installed⟩

theorem wrong_predecessor_cannot_repair :
    let origin : Origin := ⟨1, 2, 7⟩
    repair 2 origin origin none none ⟨5, 0⟩ none = some ⟨2, ⟨5, 0⟩⟩ ∧
    repair 3 origin origin none none ⟨5, 0⟩ none = none ∧
    repair 2 origin ⟨1, 2, 8⟩ none none ⟨5, 0⟩ none = none ∧
    repair 2 origin origin none (some ⟨4, 0⟩) ⟨5, 0⟩ none = none := by decide

private def peer (ring : Nat) : Publisher :=
  ⟨ring, ⟨[], false⟩, [], ⟨1, ⟨ring, 0⟩⟩, true, ring⟩

private def followed (ring : Nat) : Nat × LeafState :=
  (ring, ⟨[(peer ring).addition], false⟩)

example : retirementReady (fun leaf => some leaf.object) [peer 1, peer 2]
    [followed 1, followed 2] = true := by decide

example : retirementReady (fun leaf => some leaf.object) [peer 1, peer 2]
    [followed 2, followed 1] = false := by decide

example : retirementReady (fun leaf => some leaf.object) [peer 1, peer 2]
    [followed 1, followed 1] = false := by decide

example : retirementReady (fun _ => some 1) [peer 1, peer 2]
    [followed 1, followed 2] = false := by decide

def lost (reached overlay punctured hasSuccessor : Bool) : Bool :=
  reached && !overlay && punctured && !hasSuccessor

theorem a_reached_punctured_page_with_no_replacement_is_lost : lost true false true false = true := rfl

theorem a_patch_of_the_same_length_keeps_the_original_page_coordinates
    (baseStart patchStart baseLength patchLength offset : Nat)
    (equal : patchLength = baseLength) (inside : baseStart ≤ offset ∧ offset < baseStart + baseLength) :
    patchStart ≤ patchStart + (offset - baseStart) ∧
      patchStart + (offset - baseStart) < patchStart + patchLength := by omega

inductive Reached (linked : Nat → Nat → Prop) (original : Nat) : Nat → Prop where
  | root : Reached linked original original
  | replacement {parent patch : Nat} (fromRoot : Reached linked original parent)
      (link : linked parent patch) : Reached linked original patch

def retained (roots : Nat → Prop) (linked : Nat → Nat → Prop) (object : Nat) : Prop :=
  ∃ root, roots root ∧ Reached linked root object

theorem a_live_original_keeps_every_replacement_in_its_chain
    {roots : Nat → Prop} {linked : Nat → Nat → Prop} {original object : Nat}
    (live : roots original) (path : Reached linked original object) :
    retained roots linked object := ⟨original, live, path⟩

theorem collection_keeps_the_replacements_of_any_retained_object
    {roots : Nat → Prop} {linked : Nat → Nat → Prop} {object patch : Nat}
    (live : retained roots linked object) (link : linked object patch) : retained roots linked patch := by
  obtain ⟨root, current, reached⟩ := live
  exact ⟨root, current, .replacement reached link⟩

inductive BaseDecision where
  | send
  | retiring
  | closed
  | exhausted
  | unsettled
  deriving DecidableEq

/-- What the compare-and-swap loop does on a freshly read base. Once an earlier send had no answer,
no later base is answered as a definite refusal. -/
def baseDecision (retiring closed spent inDoubt : Bool) : BaseDecision :=
  if !retiring && !closed && !spent then .send
  else if inDoubt then .unsettled
  else if retiring then .retiring
  else if closed then .closed
  else .exhausted

/-- A swap generation at or below the keyring's closed floor is closed. -/
def swapClosed (generation : Option Nat) (floor : Nat) : Prop :=
  match generation with
  | none => False
  | some value => value ≤ floor

/-- Only a write that made new bytes, or a swap whose generation fixes its base, may settle by readback. -/
def mayReadBack (writes swap : Bool) : Prop :=
  swap = true ∨ writes = true

/-- The final lost comparison still yields a base to inspect, with no further send to delay. -/
def waitBeforeRetry (attempt limit : Nat) : Prop :=
  attempt + 1 < limit

theorem doubt_rules_out_definite_refusal (retiring closed spent : Bool) :
    baseDecision retiring closed spent true ≠ .retiring ∧
      baseDecision retiring closed spent true ≠ .closed ∧
      baseDecision retiring closed spent true ≠ .exhausted := by
  cases retiring <;> cases closed <;> cases spent <;> decide

theorem closed_swap_never_sends {generation floor : Nat} (closed : swapClosed (some generation) floor)
    (retiring spent inDoubt : Bool) :
    baseDecision retiring true spent inDoubt ≠ .send ∧ generation ≤ floor := by
  refine ⟨?_, closed⟩
  cases retiring <;> cases spent <;> cases inDoubt <;> decide

theorem unwritten_maintenance_cannot_read_back : ¬ mayReadBack false false := by
  simp [mayReadBack]

theorem final_attempt_does_not_wait (limit : Nat) :
    ¬ waitBeforeRetry limit limit ∧ ∀ attempt, waitBeforeRetry attempt limit → attempt < limit := by
  unfold waitBeforeRetry
  exact ⟨by omega, fun _ h => by omega⟩

#print axioms doubt_rules_out_definite_refusal
#print axioms closed_swap_never_sends
#print axioms unwritten_maintenance_cannot_read_back
#print axioms final_attempt_does_not_wait

end RTDB.Erase.PageSuccessors
