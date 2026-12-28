use std::collections::BTreeSet;

use rtdb_value::error::{Anomaly, Result};

use crate::{Entry, Section};

pub trait Register<C>: Sized {
    const FAMILIES: &'static [&'static str];
    const SNAPSHOT: &'static str;

    fn fold(&self, section: &Section, context: &C) -> Result<Self>;
    /// The register's snapshot section, read in `context` as it folds: a register whose state is not yet complete
    /// in that context refuses.
    fn snapshot(&self, context: &C) -> Result<Section>;
    fn restore(snapshot: &Section, context: &C) -> Result<Self>;

    /// The register's state when an image carries no snapshot of it: `None` for a register every image records.
    /// A register with an absent state writes no snapshot while it is absent, and an image never records it absent.
    fn absent() -> Option<Self> { None }

    /// Whether the register is at its [`Register::absent`] state, which writes no snapshot.
    fn is_absent(&self) -> bool { false }
}

pub trait RegisterSet<C>: Sized {
    fn families() -> Result<BTreeSet<&'static str>>;
    fn snapshot_families() -> Result<BTreeSet<&'static str>>;
    fn fold(&self, section: &Section, context: &C) -> Result<Option<Self>>;
    fn snapshots(&self, context: &C) -> Result<Vec<Section>>;
    fn restore(snapshots: &Entry, context: &C) -> Result<Self>;
}

impl<C> RegisterSet<C> for () {
    fn families() -> Result<BTreeSet<&'static str>> { Ok(BTreeSet::new()) }
    fn snapshot_families() -> Result<BTreeSet<&'static str>> { Ok(BTreeSet::new()) }
    fn fold(&self, _: &Section, _: &C) -> Result<Option<Self>> { Ok(None) }
    fn snapshots(&self, _: &C) -> Result<Vec<Section>> { Ok(Vec::new()) }
    fn restore(_: &Entry, _: &C) -> Result<Self> { Ok(()) }
}

fn add_claim(claims: &mut BTreeSet<&'static str>, family: &'static str) -> Result<()> {
    if claims.insert(family) {
        Ok(())
    } else {
        Err(Anomaly::from_code(crate::errors::DUPLICATE_CLAIM, format!("Two registers claim {family}")))
    }
}

fn restore<R: Register<C>, C>(snapshots: &Entry, context: &C) -> Result<R> {
    let Some(section) = snapshots.section(R::SNAPSHOT) else {
        return R::absent().ok_or_else(|| {
            Anomaly::from_code(crate::errors::MISSING_SNAPSHOT, format!("Missing register snapshot for {}", R::SNAPSHOT))
        });
    };
    let register = R::restore(section, context)?;
    if register.is_absent() {
        return Err(Anomaly::from_code(crate::errors::ABSENT_SNAPSHOT, format!("The register snapshot {} records the absent state", R::SNAPSHOT)));
    }
    Ok(register)
}

macro_rules! registers {
    ($($register:ident $field:tt),+ $(,)?) => {
        impl<C, $($register: Register<C> + Clone),+> RegisterSet<C> for ($($register,)+) {
            fn families() -> Result<BTreeSet<&'static str>> {
                let mut claims = BTreeSet::new();
                $(for &family in $register::FAMILIES { add_claim(&mut claims, family)?; })+
                Ok(claims)
            }

            fn snapshot_families() -> Result<BTreeSet<&'static str>> {
                let mut claims = BTreeSet::new();
                $(add_claim(&mut claims, $register::SNAPSHOT)?;)+
                Ok(claims)
            }

            fn fold(&self, section: &Section, context: &C) -> Result<Option<Self>> {
                if !<Self as RegisterSet<C>>::families()?.contains(section.family()) {
                    return Ok(None);
                }
                Ok(Some(($(
                    if $register::FAMILIES.contains(&section.family()) {
                        self.$field.fold(section, context)?
                    } else {
                        self.$field.clone()
                    },
                )+)))
            }

            fn snapshots(&self, context: &C) -> Result<Vec<Section>> {
                <Self as RegisterSet<C>>::snapshot_families()?;
                let mut sections = Vec::new();
                $(if !self.$field.is_absent() { sections.push(self.$field.snapshot(context)?); })+
                Ok(sections)
            }

            fn restore(snapshots: &Entry, context: &C) -> Result<Self> {
                <Self as RegisterSet<C>>::snapshot_families()?;
                Ok(($(restore::<$register, C>(snapshots, context)?,)+))
            }
        }
    };
}

registers!(A 0);
registers!(A 0, B 1);
registers!(A 0, B 1, D 2);
registers!(A 0, B 1, D 2, E 3);
registers!(A 0, B 1, D 2, E 3, F 4);
registers!(A 0, B 1, D 2, E 3, F 4, G 5);
registers!(A 0, B 1, D 2, E 3, F 4, G 5, H 6);
registers!(A 0, B 1, D 2, E 3, F 4, G 5, H 6, I 7);

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::schema::SchemaId;

    use super::*;

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Kept(u8);

    impl Register<()> for Kept {
        const FAMILIES: &'static [&'static str] = &[];
        const SNAPSHOT: &'static str = "rtdb.test.Kept";

        fn fold(&self, _: &Section, _: &()) -> Result<Self> { Ok(self.clone()) }
        fn snapshot(&self, _: &()) -> Result<Section> { Ok(Section::from_parts(Self::SNAPSHOT.into(), SchemaId([1; 32]), vec![self.0])) }
        fn restore(snapshot: &Section, _: &()) -> Result<Self> { Ok(Self(snapshot.bytes()[0])) }
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Placed(u8);

    impl Register<()> for Placed {
        const FAMILIES: &'static [&'static str] = &[];
        const SNAPSHOT: &'static str = "rtdb.test.Placed";

        fn fold(&self, _: &Section, _: &()) -> Result<Self> { Ok(self.clone()) }
        fn snapshot(&self, _: &()) -> Result<Section> { Ok(Section::from_parts(Self::SNAPSHOT.into(), SchemaId([2; 32]), vec![self.0])) }
        fn restore(snapshot: &Section, _: &()) -> Result<Self> { Ok(Self(snapshot.bytes()[0])) }
        fn absent() -> Option<Self> { Some(Self(0)) }
        fn is_absent(&self) -> bool { self.0 == 0 }
    }

    #[test]
    fn an_absent_register_writes_no_snapshot_and_restores_absent() {
        let absent = (Kept(4), Placed(0));
        let snapshots = absent.snapshots(&()).unwrap();
        assert_eq!(snapshots.iter().map(Section::family).collect::<Vec<_>>(), [Kept::SNAPSHOT]);
        assert_eq!(<(Kept, Placed)>::restore(&Entry::new(snapshots).unwrap(), &()).unwrap(), absent);

        let present = (Kept(4), Placed(3));
        let snapshots = Entry::new(present.snapshots(&()).unwrap()).unwrap();
        assert_eq!(snapshots.sections().len(), 2);
        assert_eq!(<(Kept, Placed)>::restore(&snapshots, &()).unwrap(), present);
    }

    #[test]
    fn a_snapshot_of_the_absent_state_and_a_missing_required_snapshot_are_refused() {
        let recorded_absent = Entry::new(vec![Kept(4).snapshot(&()).unwrap(), Placed(0).snapshot(&()).unwrap()]).unwrap();
        assert_eq!(<(Kept, Placed)>::restore(&recorded_absent, &()).unwrap_err().code.name, "rtdb.history/absent-snapshot");
        let without_kept = Entry::new(vec![Placed(3).snapshot(&()).unwrap()]).unwrap();
        assert_eq!(<(Kept, Placed)>::restore(&without_kept, &()).unwrap_err().code.name, "rtdb.history/missing-snapshot");
    }
}
