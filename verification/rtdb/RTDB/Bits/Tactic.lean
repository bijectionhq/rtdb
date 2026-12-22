import RTDB.Bits.Gates
import Lean.Elab.Tactic.BVDecide
import Std.Tactic.BVDecide

/-!
`bv_kernel` proves what `bv_decide` proves, without its axiom.

It keeps the front end of `bv_decide`: the same normalisation, the same reflection into `BVLogicalExpr` and the same
SAT solver. It replaces the last step. Where `bv_decide` asserts the compiled result of `verifyBVExpr`, `bv_kernel`
turns the solver's LRAT certificate into the arguments of `RTDB.Bits.refute`, and the kernel evaluates `refutes`.
Nothing here is trusted: a wrong certificate or a wrong template is a proof that the kernel refuses.

Written without running Lean: neither this file nor `RTDB.Bits.Codec` has been elaborated yet. Neither is imported by
`RTDB`; `lake build RTDB.Bits` builds them.

It covers constants, variables, `~~~ &&& ||| ^^^ +` (and so `-`), `++`, `extractLsb'`, `replicate`, shifts by a constant,
`=`, `<`, bit reads and the truth connectives. It refuses multiplication, division, rotation, bit counts and shifts by
a variable by name. The normaliser rewrites a product or a quotient by a power of two into a shift.
-/
set_option autoImplicit false

namespace RTDB.Bits

theorem eq_false_of_refuted {b : Bool} (h : b = true → False) : b = false := by
  cases b
  · rfl
  · exact (h rfl).elim

namespace Kernel
open Lean Meta
open Std.Tactic.BVDecide
open Lean.Meta.Tactic.BVDecide

/-! ## Terms -/

private def lit (n : Nat) : Expr := mkRawNatLit n

private def litExpr (l : Lit) : Expr :=
  mkApp4 (mkConst ``Lit.mk) (toExpr l.sign) (lit l.stream) (lit l.offset) (lit l.step)

private def listExpr (type : Expr) (xs : List Expr) : Expr :=
  xs.foldr (fun x rest => mkApp3 (mkConst ``List.cons [levelZero]) type x rest)
    (mkApp (mkConst ``List.nil [levelZero]) type)

private def templateExpr (t : Template) : Expr :=
  mkApp2 (mkConst ``Template.mk) (lit t.count) (listExpr (mkConst ``Lit) (t.lits.map litExpr))

private def clauseExpr (c : Clause) : Expr := mkApp2 (mkConst ``Clause.mk) (lit c.pos) (lit c.neg)

/-- A proof by evaluation that `a = b`. -/
private def evaluates (type a b : Expr) : Expr :=
  mkApp2 (mkConst ``id [levelZero]) (mkApp3 (mkConst ``Eq [levelOne]) type a b)
    (mkApp2 (mkConst ``Eq.refl [levelOne]) type b)

private def isTrue (b : Expr) : Expr := evaluates (mkConst ``Bool) b (mkConst ``Bool.true)

private def atMost (a b : Expr) : Expr := isTrue (mkApp2 (mkConst ``Nat.ble) a b)

/-- Apply a lemma to its explicit arguments, and to the implicit ones that they do not determine by name. -/
private def applied (lemmaName : Name) (args : List Expr) (named : List (Name × Expr) := []) : MetaM Expr := do
  let mut type := (← getConstInfo lemmaName).type
  let mut rest := args
  let mut given : Array (Option Expr) := #[]
  while type.isForall do
    if type.bindingInfo!.isExplicit then
      match rest with
      | [] => break
      | a :: as =>
        given := given.push (some a)
        rest := as
    else
      given := given.push (named.lookup type.bindingName!)
    type := type.bindingBody!
  mkAppOptM lemmaName given

/-! ## Streams and templates -/

/-- Some templates and a proof that `Each` of them holds. -/
private structure Group where
  templates : List Template
  proof : Expr

/-- A subterm, the stream that carries it and the proof that it does. -/
private structure Carried where
  stream : Nat
  term : Expr
  holds : Expr
  deriving Inhabited

private structure Packed where
  {w : Nat}
  expr : BVExpr w

private instance : BEq Packed where
  beq p q := if h : p.w = q.w then (h ▸ p.expr : BVExpr q.w) == q.expr else false

private instance : Hashable Packed where
  hash p := hash p.expr

private structure State where
  streams : Array Expr := #[]
  /-- What each stream is said to carry. It is proved once every stream is known. -/
  claims : Array MVarId := #[]
  groups : Array Group := #[]
  words : Std.HashMap Packed Carried := {}

private structure Context where
  assignment : Expr
  /-- The array of all streams, unknown until the last one is made. -/
  streams : Expr

private abbrev BuildM := ReaderT Context (StateRefT State MetaM)

private def stream (body : Expr) (claim : Expr → Expr → MetaM Expr) : BuildM (Nat × Expr) := do
  let s := (← get).streams.size
  let holds ← mkFreshExprSyntheticOpaqueMVar (← claim (← read).streams (lit s))
  modify fun st => { st with streams := st.streams.push body, claims := st.claims.push holds.mvarId! }
  return (s, holds)

private def bits (body : Expr → MetaM Expr) : MetaM Expr :=
  withLocalDeclD `i (mkConst ``Nat) fun i => do mkLambdaFVars #[i] (← body i)

/-- Claim that a stream is `value` at every position. -/
private def everywhere (value : Expr → MetaM Expr) (V s : Expr) : MetaM Expr :=
  withLocalDeclD `i (mkConst ``Nat) fun i => do
    let read := mkApp (mkApp3 (mkConst ``RArray.get [levelZero]) (mkConst ``Stream) V s) i
    mkForallFVars #[i] (mkApp3 (mkConst ``Eq [levelOne]) (mkConst ``Bool) read (← value i))

private def newWord (term : Expr) : BuildM Carried := do
  let body ← bits fun i => mkAppM ``BitVec.getLsbD #[term, i]
  let (s, holds) ← stream body fun V s => mkAppM ``Reads #[V, s, term]
  return { stream := s, term, holds }

private def newTruth (term : Expr) : BuildM Carried := do
  let body ← bits fun _ => return term
  let (s, holds) ← stream body fun V s => mkAppM ``Says #[V, s, term]
  return { stream := s, term, holds }

private def newChain (value : Expr → MetaM Expr) : BuildM (Nat × Expr) := do
  stream (← bits value) (everywhere value)

private def emit (templates : List Template) (lemmaName : Name) (args : List Expr)
    (named : List (Name × Expr) := []) : BuildM Unit := do
  let proof ← applied lemmaName args named
  modify fun st => { st with groups := st.groups.push { templates, proof } }

private def amountOf {w n : Nat} (what : String) (e : BVExpr w) (amount : BVExpr n) : BuildM Nat :=
  match amount with
  | .const v => return v.toNat
  | _ => throwError "bv_kernel does not support {what} by a variable amount: {e.toString}"

private partial def word {w : Nat} (e : BVExpr w) : BuildM Carried := do
  if let some known := (← get).words[Packed.mk e]? then return known
  let made ← make e
  modify fun st => { st with words := st.words.insert ⟨e⟩ made }
  return made
where
  binary {w : Nat} (l r : BVExpr w) (op lemmaName : Name) (gate : Nat → Ref → Ref → Ref → List Template) :
      BuildM Carried := do
    let a ← word l
    let b ← word r
    let o ← newWord (← mkAppM op #[a.term, b.term])
    emit (gate w ⟨o.stream, 0, 1⟩ ⟨a.stream, 0, 1⟩ ⟨b.stream, 0, 1⟩) lemmaName [o.holds, a.holds, b.holds]
    return o

  /-- One template for each run of equal bits. -/
  runs (w value : Nat) (o : Carried) : BuildM Unit := do
    let mut off := 0
    while off < w do
      let sign := value.testBit off
      let mut n := 1
      while off + n < w && value.testBit (off + n) == sign do n := n + 1
      let run := mkApp4 (mkConst ``isRun) (← mkAppM ``BitVec.toNat #[o.term]) (lit off) (lit n) (toExpr sign)
      emit (always n ⟨o.stream, off, 1⟩ sign) ``run_each [o.holds, isTrue run]
      off := off + n

  signedShift {w : Nat} (x : BVExpr w) (k : Nat) : BuildM Carried := do
    let a ← word x
    let o ← newWord (← mkAppM ``BitVec.sshiftRight #[a.term, lit k])
    let moved := w - k
    let filled := w - moved
    if moved > 0 then
      emit (copies moved ⟨o.stream, 0, 1⟩ ⟨a.stream, k, 1⟩ true) ``sshiftRight_each
        [o.holds, a.holds, atMost (mkNatAdd (lit k) (lit moved)) (lit w)] [(`k, lit k), (`m, lit moved)]
    if filled > 0 then
      emit (copies filled ⟨o.stream, moved, 1⟩ ⟨a.stream, w - 1, 0⟩ true) ``sshiftRight_signs
        [o.holds, a.holds, atMost (lit w) (mkNatAdd (lit k) (lit moved)),
          atMost (mkNatAdd (lit moved) (lit filled)) (lit w)]
        [(`k, lit k), (`s, lit moved), (`m, lit filled)]
    return o

  amountIs (y : Expr) (k : Nat) : MetaM Expr :=
    return evaluates (mkConst ``Nat) (← mkAppM ``BitVec.toNat #[y]) (lit k)

  make {w : Nat} (e : BVExpr w) : BuildM Carried := do
    match e with
    | .var idx =>
      newWord <| mkApp3 (mkConst ``BVExpr.eval) (lit w) (← read).assignment
        (mkApp2 (mkConst ``BVExpr.var) (lit w) (lit idx))
    | .const value =>
      let o ← newWord (mkApp2 (mkConst ``BitVec.ofNat) (lit w) (lit value.toNat))
      runs w value.toNat o
      return o
    | .bin l .and r => binary l r ``HAnd.hAnd ``and_each (both · · · · true)
    | .bin l .or r => binary l r ``HOr.hOr ``or_each (both · · · · false)
    | .bin l .xor r => binary l r ``HXor.hXor ``xor_each (differs · · · · true)
    | .bin l .add r =>
      let a ← word l
      let b ← word r
      let o ← newWord (← mkAppM ``HAdd.hAdd #[a.term, b.term])
      let (c, carries) ← newChain fun i => mkAppM ``BitVec.carry #[i, a.term, b.term, mkConst ``Bool.false]
      emit (always 1 ⟨c, 0, 1⟩ false) ``carry_start [carries]
      emit (majority w ⟨c, 1, 1⟩ ⟨a.stream, 0, 1⟩ ⟨b.stream, 0, 1⟩ ⟨c, 0, 1⟩ true) ``carry_each
        [carries, a.holds, b.holds]
      emit (sum w ⟨o.stream, 0, 1⟩ ⟨a.stream, 0, 1⟩ ⟨b.stream, 0, 1⟩ ⟨c, 0, 1⟩) ``add_each
        [o.holds, a.holds, b.holds, carries]
      return o
    | .bin _ op _ => throwError "bv_kernel does not support the operation {op.toString}: {e.toString}"
    | .un .not x =>
      let a ← word x
      let o ← newWord (← mkAppM ``Complement.complement #[a.term])
      emit (copies w ⟨o.stream, 0, 1⟩ ⟨a.stream, 0, 1⟩ false) ``not_each [o.holds, a.holds]
      return o
    | .un (.arithShiftRightConst k) x => signedShift x k
    | .un op _ => throwError "bv_kernel does not support the operation {op.toString}: {e.toString}"
    | .append (l := l) (r := r) high low _ =>
      let a ← word high
      let b ← word low
      let o ← newWord (← mkAppM ``HAppend.hAppend #[a.term, b.term])
      emit (copies r ⟨o.stream, 0, 1⟩ ⟨b.stream, 0, 1⟩ true) ``append_low [o.holds, b.holds]
      emit (copies l ⟨o.stream, r, 1⟩ ⟨a.stream, 0, 1⟩ true) ``append_high [o.holds, a.holds]
      return o
    | .replicate (w := part) n x _ =>
      let a ← word x
      let o ← newWord (← mkAppM ``BitVec.replicate #[lit n, a.term])
      for k in [0:n] do
        let start := part * k
        emit (copies part ⟨o.stream, start, 1⟩ ⟨a.stream, 0, 1⟩ true) ``replicate_each
          [o.holds, a.holds, evaluates (mkConst ``Nat) (mkNatMul (lit part) (lit k)) (lit start),
            atMost (mkApp (mkConst ``Nat.succ) (lit k)) (lit n)]
          [(`n, lit n), (`k, lit k), (`s, lit start)]
      return o
    | .extract (w := whole) start len x =>
      let a ← word x
      let o ← newWord (← mkAppM ``BitVec.extractLsb' #[lit start, lit len, a.term])
      let moved := min len (whole - start)
      if moved > 0 then
        emit (copies moved ⟨o.stream, 0, 1⟩ ⟨a.stream, start, 1⟩ true) ``extract_each
          [o.holds, a.holds, atMost (lit moved) (lit len)] [(`l, lit len), (`s, lit start), (`m, lit moved)]
      if moved < len then
        emit (always (len - moved) ⟨o.stream, moved, 1⟩ false) ``extract_zeros
          [o.holds, atMost (lit whole) (mkNatAdd (lit start) (lit moved))]
          [(`l, lit len), (`s, lit start), (`k, lit moved), (`m, lit (len - moved))]
      return o
    | .shiftLeft (n := n) x amount =>
      let k ← amountOf "a left shift" e amount
      let a ← word x
      let y := mkApp2 (mkConst ``BitVec.ofNat) (lit n) (lit k)
      let o ← newWord (← mkAppM ``HShiftLeft.hShiftLeft #[a.term, y])
      let hk ← amountIs y k
      let zeros := min k w
      if zeros > 0 then
        emit (always zeros ⟨o.stream, 0, 1⟩ false) ``shiftLeft_zeros [o.holds, hk, atMost (lit zeros) (lit k)]
          [(`k, lit k), (`z, lit zeros)]
      if k < w then
        emit (copies (w - k) ⟨o.stream, k, 1⟩ ⟨a.stream, 0, 1⟩ true) ``shiftLeft_each
          [o.holds, a.holds, hk, atMost (mkNatAdd (lit k) (lit (w - k))) (lit w)]
          [(`k, lit k), (`m, lit (w - k))]
      return o
    | .shiftRight (n := n) x amount =>
      let k ← amountOf "a right shift" e amount
      let a ← word x
      let y := mkApp2 (mkConst ``BitVec.ofNat) (lit n) (lit k)
      let o ← newWord (← mkAppM ``HShiftRight.hShiftRight #[a.term, y])
      let hk ← amountIs y k
      let moved := w - k
      if moved > 0 then
        emit (copies moved ⟨o.stream, 0, 1⟩ ⟨a.stream, k, 1⟩ true) ``shiftRight_each [o.holds, a.holds, hk]
          [(`k, lit k), (`m, lit moved)]
      if moved < w then
        emit (always (w - moved) ⟨o.stream, moved, 1⟩ false) ``shiftRight_zeros
          [o.holds, hk, atMost (lit w) (mkNatAdd (lit k) (lit moved))]
          [(`k, lit k), (`s, lit moved), (`m, lit (w - moved))]
      return o
    | .arithShiftRight x amount => signedShift x (← amountOf "an arithmetic right shift" e amount)

private partial def truth (e : BVLogicalExpr) : BuildM Carried := do
  let one (s : Nat) : Ref := ⟨s, 0, 1⟩
  match e with
  | .const b =>
    let o ← newTruth (toExpr b)
    emit (always 1 (one o.stream) b) ``truth_each [o.holds, evaluates (mkConst ``Bool) (toExpr b) (toExpr b)]
    return o
  | .not x =>
    let a ← truth x
    let o ← newTruth (mkApp (mkConst ``Bool.not) a.term)
    emit (copies 1 (one o.stream) (one a.stream) false) ``bnot_each [o.holds, a.holds]
    return o
  | .gate g x y =>
    let a ← truth x
    let b ← truth y
    let (op, lemmaName, templates) := match g with
      | .and => (``Bool.and, ``band_each, fun (o a b : Ref) => both 1 o a b true)
      | .or => (``Bool.or, ``bor_each, fun (o a b : Ref) => both 1 o a b false)
      | .xor => (``Bool.xor, ``bxor_each, fun (o a b : Ref) => differs 1 o a b true)
      | .beq => (``BEq.beq, ``bbeq_each, fun (o a b : Ref) => differs 1 o a b false)
    let o ← newTruth (← mkAppM op #[a.term, b.term])
    emit (templates (one o.stream) (one a.stream) (one b.stream)) lemmaName [o.holds, a.holds, b.holds]
    return o
  | .ite d x y =>
    let c ← truth d
    let a ← truth x
    let b ← truth y
    let o ← newTruth (← mkAppM ``cond #[c.term, a.term, b.term])
    emit (chosen 1 (one o.stream) (one c.stream) (one a.stream) (one b.stream)) ``cond_each
      [o.holds, c.holds, a.holds, b.holds]
    return o
  | .literal (.getLsbD x i) =>
    let a ← word x
    let o ← newTruth (← mkAppM ``BitVec.getLsbD #[a.term, lit i])
    emit (copies 1 (one o.stream) ⟨a.stream, i, 1⟩ true) ``bit_each [o.holds, a.holds]
    return o
  | .literal (.bin (w := w) x .eq y) =>
    let a ← word x
    let b ← word y
    let o ← newTruth (← mkAppM ``BEq.beq #[a.term, b.term])
    let (c, chain) ← newChain fun i => mkAppM ``agreeing #[a.term, b.term, i]
    emit (always 1 (one c) true) ``agreeing_start [chain]
    emit (agrees w ⟨c, 1, 1⟩ (one c) (one a.stream) (one b.stream)) ``agreeing_each [chain, a.holds, b.holds]
    emit (copies 1 (one o.stream) ⟨c, w, 1⟩ true) ``beq_each [o.holds, chain]
    return o
  | .literal (.bin (w := w) x .ult y) =>
    let a ← word x
    let b ← word y
    let o ← newTruth (← mkAppM ``BitVec.ult #[a.term, b.term])
    let (c, chain) ← newChain fun i => do
      mkAppM ``BitVec.carry #[i, a.term, ← mkAppM ``Complement.complement #[b.term], mkConst ``Bool.true]
    emit (always 1 (one c) true) ``carry_start [chain]
    emit (majority w ⟨c, 1, 1⟩ (one a.stream) (one b.stream) (one c) false) ``borrow_each [chain, a.holds, b.holds]
    emit (copies 1 (one o.stream) ⟨c, w, 1⟩ false) ``ult_each [o.holds, chain]
    return o

/-! ## Certificates -/

/-- One instance of a template, as the solver's numbering finds it again. -/
private structure Origin where
  template : Nat
  bit : Nat

private def formula (width : Nat) (templates : Array Template) : Std.Sat.CNF Nat × Array Origin := Id.run do
  let mut clauses : Array (Std.Sat.CNF.Clause Nat) := #[]
  let mut origins : Array Origin := #[]
  for h : t in [0:templates.size] do
    let template := templates[t]
    for j in [0:template.count] do
      clauses := clauses.push (.ofLiterals (template.lits.map fun l => (place width l j, l.sign)))
      origins := origins.push ⟨t, j⟩
  return (⟨clauses⟩, origins)

/-- The certificate's steps, with each clause id read back as a template instance or as an earlier step. -/
private def readSteps (origins : Array Origin) (cert : String) : MetaM (Array (Clause × Expr)) := do
  let actions ← match LRAT.parseLRATProof cert.toUTF8 with
    | .ok actions => pure actions
    | .error err => throwError "bv_kernel could not read the solver's certificate: {err}"
  let mut index : Std.HashMap Nat Nat := {}
  let mut out : Array (Clause × Expr) := #[]
  for action in actions do
    let (id, clause, hints) ← match action with
      | .del .. => continue
      | .addRat .. => throwError "bv_kernel does not check RAT steps, and the solver's certificate has one"
      | .addEmpty id hints => pure (id, (#[] : Array Int), hints)
      | .addRup id clause hints => pure (id, clause, hints)
    let mut masks : Clause := ⟨0, 0⟩
    for v in clause do
      let bit := 2 ^ (v.natAbs - 1)
      masks := if v > 0 then { masks with pos := masks.pos ||| bit } else { masks with neg := masks.neg ||| bit }
    let mut chain := mkConst ``Hints.done
    for hint in hints.reverse do
      if let some k := index[hint]? then
        chain := mkApp2 (mkConst ``Hints.step) (lit k) chain
      else if let some origin := origins[hint - 1]? then
        chain := mkApp3 (mkConst ``Hints.gate) (lit origin.template) (lit origin.bit) chain
      else
        throwError "bv_kernel found clause {hint} in no step and no template"
    index := index.insert id out.size
    out := out.push (masks, chain)
    if action matches .addEmpty .. then return out
  throwError "bv_kernel found no empty clause in the solver's certificate"

/-- The templates as an array, and the proof that all of them hold. -/
private partial def allHold (V : Expr) (leaves : Array (Expr × Expr)) (lo hi : Nat) : Expr × Expr :=
  let type := mkConst ``Template
  if lo + 1 ≥ hi then
    let (template, proof) := leaves[lo]!
    (mkApp2 (mkConst ``RArray.leaf [levelZero]) type template, proof)
  else
    let mid := (lo + hi) / 2
    let (l, hl) := allHold V leaves lo mid
    let (r, hr) := allHold V leaves mid hi
    (mkApp4 (mkConst ``RArray.branch [levelZero]) type (lit mid) l r,
      mkApp4 (mkConst ``And.intro) (mkApp2 (mkConst ``AllHold) V l) (mkApp2 (mkConst ``AllHold) V r) hl hr)

private def arrayExpr (type : Expr) (xs : Array Expr) : MetaM Expr := do
  if h : 0 < xs.size then (RArray.ofArray xs h).toExpr type id
  else throwError "bv_kernel has nothing to check"

/-- Prove a reflected formula unsatisfiable through `refute`. -/
private def prover (ctx : TacticContext) : UnsatProver Unit := fun goal reflected atoms => do
  let streamType := mkConst ``Stream
  let found ← withLocalDeclD `f (mkConst ``BVExpr.Assignment) fun f => do
    let V ← mkFreshExprSyntheticOpaqueMVar (mkApp (mkConst ``RArray [levelZero]) streamType)
    let (top, st) ← ((truth reflected.bvExpr).run { assignment := f, streams := V }).run {}
    withLocalDeclD `h (mkApp3 (mkConst ``Eq [levelOne]) (mkConst ``Bool) top.term (mkConst ``Bool.true)) fun h => do
      let assumed : Group :=
        { templates := always 1 ⟨top.stream, 0, 1⟩ true, proof := ← applied ``truth_each [top.holds, h] }
      let groups := st.groups.push assumed
      let width := st.streams.size
      let (cnf, origins) := formula width (groups.flatMap (·.templates.toArray))
      match ← runExternal cnf ctx.solver ctx.lratPath ctx.config.trimProofs ctx.config.timeout
          ctx.config.binaryProofs ctx.config.solverMode with
      | .error _ => return none
      | .ok cert =>
        let steps ← readSteps origins cert
        V.mvarId!.assign (← arrayExpr streamType st.streams)
        for claim in st.claims, body in st.streams do
          claim.assign <| .lam body.bindingName! body.bindingDomain!
            (mkApp2 (mkConst ``Eq.refl [levelOne]) (mkConst ``Bool) body.bindingBody!) .default
        let mut leaves : Array (Expr × Expr) := #[]
        for group in groups do
          let mut rest := group.proof
          for template in group.templates do
            leaves := leaves.push (templateExpr template, mkProj ``And 0 rest)
            rest := mkProj ``And 1 rest
        let (T, holds) := allHold V leaves 0 leaves.size
        let C ← arrayExpr (mkConst ``Clause) (steps.map (clauseExpr ·.1))
        let hs := listExpr (mkConst ``Hints) (steps.map (·.2)).toList
        let refuted := mkAppN (mkConst ``refute) #[lit width, lit (steps.size - 1), V, T, C, hs, holds,
          mkApp2 (mkConst ``Eq.refl [levelOne]) (mkConst ``Bool) (mkConst ``Bool.true)]
        let proof := mkApp2 (mkConst ``eq_false_of_refuted) top.term (← mkLambdaFVars #[h] (← instantiateMVars refuted))
        return some (← mkLambdaFVars #[f] (← instantiateMVars proof))
  match found with
  | some proof => return .ok ⟨proof, ()⟩
  | none =>
    -- The solver has a counterexample. `bv_decide` explains its own, so let it find one.
    match ← lratBitblaster ctx goal reflected atoms with
    | .error counterExample => return .error counterExample
    | .ok _ => throwError "bv_kernel misses a fact that bv_decide has: its templates are incomplete for this goal"

private def solve (target : Normalize.Target) (ctx : TacticContext) : Grind.GrindM Unit :=
  Normalize.PreProcessM.run' ctx.preProcessContext target do
    if ← Normalize.bvNormalize then return
    let goal ← Normalize.PreProcessM.getTargetMVarId
    let hypotheses ← Normalize.PreProcessM.getHyps
    match ← (M.run (hypotheses := hypotheses) (closeWithBVReflection goal (prover ctx)) :
        Sym.SymM (Except CounterExample Unit)) with
    | .ok () => return
    | .error counterExample =>
      counterExample.goal.withContext do
        throwError (← addMessageContextFull (← explainCounterExampleQuality counterExample))

end Kernel

/-- Prove a fixed-width `BitVec` or `Bool` goal by SAT, with a certificate that the kernel checks. It takes the options of
`bv_decide` and adds no axiom. -/
syntax (name := bvKernel) "bv_kernel" Lean.Parser.Tactic.optConfig (Lean.Parser.Tactic.bvTypes)? : tactic

open Lean Meta Elab Tactic Lean.Parser.Tactic in
@[tactic bvKernel]
def evalBvKernel : Tactic := fun
  | `(tactic| bv_kernel $cfg:optConfig $[$types:bvTypes]?) => do
    let cfg ← Lean.Meta.Tactic.BVDecide.elabBVDecideConfig cfg
    let types ← Lean.Meta.Tactic.BVDecide.elabBVDecideTypes types cfg
    IO.FS.withTempFile fun _ lratFile => do
      let ctx ← Lean.Meta.Tactic.BVDecide.TacticContext.new lratFile cfg types
      liftMetaFinishingTactic fun g => do
        let params ← Grind.mkDefaultParams {}
        discard <| Grind.GrindM.run (params := params) <| Kernel.solve (.mvarIdTarget g) ctx
  | _ => throwUnsupportedSyntax

end RTDB.Bits
