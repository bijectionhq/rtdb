use rtdb_plan::{BuiltinFunction, FunctionId};
use rtdb_expr::kernels::FloatMath;

/// A built-in with a batch expression plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Function { Extract, Round, Abs, Upper, Lower, Length, OctetLength, Substring, Floor, Ceil, Mod, Nullif, Greatest, Least, Float(FloatMath) }

impl Function {
    /// The function a call of `name`, in any case and with hyphens or underscores, runs here.
    pub(super) fn for_call(name: &FunctionId) -> Option<Self> {
        use BuiltinFunction as Id;
        Some(match name.builtin()? {
            Id::Extract => Self::Extract,
            Id::Round => Self::Round,
            Id::Abs => Self::Abs,
            Id::Upper => Self::Upper,
            Id::Lower => Self::Lower,
            Id::Length | Id::CharacterLength | Id::CharLength => Self::Length,
            Id::OctetLength => Self::OctetLength,
            Id::Substring => Self::Substring,
            Id::Floor => Self::Floor,
            Id::Ceil | Id::Ceiling => Self::Ceil,
            Id::Mod => Self::Mod,
            Id::Nullif => Self::Nullif,
            Id::Greatest => Self::Greatest,
            Id::Least => Self::Least,
            id => Self::Float(FloatMath::for_builtin(id)?),
        })
    }

    /// The function of one double this is, if it is one: the float math of one argument, `floor`, `ceil` and `abs`.
    /// An integer argument reaches these functions as the double nearest it.
    pub(super) fn double(self) -> Option<fn(f64) -> f64> {
        match self {
            Self::Floor => Some(f64::floor),
            Self::Ceil => Some(f64::ceil),
            Self::Abs => Some(f64::abs),
            Self::Float(math) => math.unary(),
            Self::Extract | Self::Round | Self::Upper | Self::Lower | Self::Length | Self::OctetLength | Self::Substring | Self::Mod
                | Self::Nullif | Self::Greatest | Self::Least => None,
        }
    }

    /// The function of two doubles this is, if it is one: LOG and POWER, taking their arguments in call order.
    /// Integer arguments reach it as the doubles nearest them.
    pub(super) fn double2(self) -> Option<fn(f64, f64) -> f64> {
        match self { Self::Float(math) => math.binary(), _ => None }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn function_names_resolve_in_every_spelling() {
        assert_eq!(Function::for_call(&FunctionId::from("CHARACTER-LENGTH")), Some(Function::Length));
        assert_eq!(Function::for_call(&FunctionId::from("Ceiling")), Some(Function::Ceil));
        assert_eq!(Function::for_call(&FunctionId::from("log10")), Some(Function::Float(FloatMath::Log10)));
        assert_eq!(Function::for_call(&FunctionId::from("coalesce")), None);
    }

    #[test]
    fn batch_function_selectors_distinguish_unary_and_binary_float_kernels() {
        let power = Function::for_call(&FunctionId::from("POWER")).unwrap();
        assert!(power.double().is_none());
        assert_eq!(power.double2().unwrap()(2.0, 3.0), 8.0);
        let sqrt = Function::for_call(&FunctionId::from("SQRT")).unwrap();
        assert_eq!(sqrt.double().unwrap()(9.0), 3.0);
        assert!(sqrt.double2().is_none());
        for name in ["round", "upper", "extract"] {
            assert!(Function::for_call(&FunctionId::from(name)).and_then(Function::double).is_none(), "{name}");
        }
    }
}
