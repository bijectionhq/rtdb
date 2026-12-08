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
        Err(Anomaly::incorrect("rtdb.history/duplicate-claim", format!("Two registers claim {family}")))
    }
}

fn restore<R: Register<C>, C>(snapshots: &Entry, context: &C) -> Result<R> {
    let section = snapshots.section(R::SNAPSHOT).ok_or_else(|| {
        Anomaly::incorrect("rtdb.history/missing-snapshot", format!("Missing register snapshot for {}", R::SNAPSHOT))
    })?;
    R::restore(section, context)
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
                Ok(vec![$(self.$field.snapshot(context)?,)+])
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
