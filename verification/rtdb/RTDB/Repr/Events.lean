import Std

namespace RTDB.Repr

structure Span where
  lower : Int
  upper : Int
  deriving DecidableEq, Repr

def Span.contains (span : Span) (point : Int) : Prop :=
  span.lower ≤ point ∧ point < span.upper

def Span.encloses (outer inner : Span) : Prop :=
  outer.lower ≤ inner.lower ∧ inner.upper ≤ outer.upper

def Span.all : Span := ⟨-(2 ^ 63 : Int), (2 ^ 63 : Int) - 1⟩

structure Prec where
  system : Int
  ordinal : Nat
  deriving DecidableEq, Repr

def Prec.before (left right : Prec) : Prop :=
  left.system < right.system ∨ (left.system = right.system ∧ left.ordinal < right.ordinal)

instance (left right : Prec) : Decidable (left.before right) :=
  by unfold Prec.before; infer_instance

theorem Prec.before_trans {left middle right : Prec}
    (beforeMiddle : left.before middle) (beforeRight : middle.before right) : left.before right := by
  unfold before at *
  omega

theorem Prec.eq_of_neither_before {left right : Prec}
    (leftNotEarlier : ¬ left.before right) (rightNotEarlier : ¬ right.before left) : left = right := by
  cases left
  cases right
  simp only [Prec.before, Prec.mk.injEq] at *
  omega

inductive Op (Image : Type)
  | put (image : Image)
  | delete
  | erase
  | eraseBefore (bound : Int)
  deriving DecidableEq, Repr

def Op.isErase : Op Image → Bool
  | .erase | .eraseBefore _ => true
  | .put _ | .delete => false

def Op.erasesAt (op : Op Image) (system : Int) : Bool :=
  match op with
  | .erase => true
  | .eraseBefore bound => system < bound
  | .put _ | .delete => false

theorem Op.erasesAt_downward (op : Op Image) {old recent : Int} (older : old ≤ recent)
    (erased : op.erasesAt recent = true) : op.erasesAt old = true := by
  cases op <;> simp [Op.erasesAt] at * <;> omega

structure Event (Image : Type) where
  iid : Nat
  pos : Nat
  prec : Prec
  valid : Span
  op : Op Image
  deriving DecidableEq, Repr

structure Piece (Image : Type) where
  event : Event Image
  span : Span
  withinEvent : event.op.isErase = false → event.valid.encloses span
  eraseAll : event.op.isErase = true → span = Span.all

def key (piece : Piece Image) : Nat × Prec × Int :=
  (piece.event.iid, piece.event.prec, piece.span.lower)

def keyFieldsBefore (leftIid : Nat) (left : Prec) (leftValid : Int)
    (rightIid : Nat) (right : Prec) (rightValid : Int) : Prop :=
  leftIid < rightIid ∨
    (leftIid = rightIid ∧ (right.before left ∨ (left = right ∧ leftValid < rightValid)))

theorem equal_precedence_orders_by_valid_start (iid : Nat) (prec : Prec) (left right : Int) :
    keyFieldsBefore iid prec left iid prec right ↔ left < right := by
  simp [keyFieldsBefore, Prec.before]

abbrev keyFieldsAtOrBefore (leftIid : Nat) (left : Prec) (leftValid : Int)
    (rightIid : Nat) (right : Prec) (rightValid : Int) : Prop :=
  ¬ keyFieldsBefore rightIid right rightValid leftIid left leftValid

def keyBefore (left right : Piece Image) : Prop :=
  keyFieldsBefore left.event.iid left.event.prec left.span.lower
    right.event.iid right.event.prec right.span.lower

def Disjoint (pieces : List (Piece Image)) : Prop :=
  pieces.Pairwise fun left right =>
    key left ≠ key right ∧
      (left.event = right.event →
        left.span.upper ≤ right.span.lower ∨ right.span.upper ≤ left.span.lower)

theorem disjoint_same_event_spans_follow_key_order {left right : Piece Image}
    (same : left.event = right.event) (ordered : keyBefore left right)
    (disjoint : Disjoint [left, right]) (validRight : right.span.lower ≤ right.span.upper) :
    left.span.upper ≤ right.span.lower := by
  have starts : left.span.lower < right.span.lower := by
    simpa [keyBefore, same, equal_precedence_orders_by_valid_start] using ordered
  have separated := ((List.pairwise_cons.mp disjoint).1 right (by simp)).2 same
  rcases separated with before | after
  · exact before
  · omega

def CompleteBelow (pieces : List (Piece Image)) (bound : Nat) : Prop :=
  ∀ piece ∈ pieces, bound < piece.event.pos

theorem extended_span_covers {outer inner : Span} {point : Int}
    (encloses : outer.encloses inner) (contains : inner.contains point) : outer.contains point := by
  unfold Span.encloses Span.contains at *
  omega

#print axioms Prec.before_trans
#print axioms Prec.eq_of_neither_before
#print axioms equal_precedence_orders_by_valid_start
#print axioms disjoint_same_event_spans_follow_key_order
#print axioms extended_span_covers
#print axioms Op.erasesAt_downward

end RTDB.Repr
