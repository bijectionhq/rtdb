//! A persisted register image proves what may be opened. It never grants
//! live authority. The native member names one version of one live register.
use std::{ops::Deref, sync::{Arc, Weak}};

use rtdb_typed_engine::suspension::{Lift, Receipt, Refused, RegisterStamp, Standing};
use rtdb_value::error::Anomaly;

use super::{ManagedFamilies, MemoryDatabase, WriterImage, invalid, transition::{FamilyCut, MemberWriter}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod register_w31_step;

pub struct WriterRegister<W, S, R> {
    value: Standing<W, S, R>,
    version: Weak<()>,
}

impl<W, S, R> WriterRegister<W, S, R> {
    pub fn detached(value: Standing<W, S, R>) -> Self {
        Self { value, version: Weak::new() }
    }

    pub fn into_image(self) -> Standing<W, S, R> { self.value }
}

impl<W: Clone, S: Clone, R: Clone> Clone for WriterRegister<W, S, R> {
    fn clone(&self) -> Self { Self::detached(self.value.clone()) }
}

impl<W, S, R> Deref for WriterRegister<W, S, R> {
    type Target = Standing<W, S, R>;
    fn deref(&self) -> &Self::Target { &self.value }
}

/// A single fresh order. Even an unspent permit expires on a transition,
/// directory replacement or engine copy.
pub struct WritePermit {
    version: Weak<()>,
}

fn current(db: &MemoryDatabase, version: &Weak<()>) -> Result<(), Anomaly> {
    db.require_live()?;
    let member = db.publication.member.lock().expect("membership identity");
    if member.as_ref().is_some_and(|m| register_w31_step::is_current(
        m.lease.upgrade().is_some(), m.version.as_ref().is_some_and(|link| version.ptr_eq(&Arc::downgrade(link))),
    )) {
        Ok(())
    } else {
        Err(invalid("The writer register is not current for this member"))
    }
}

impl WritePermit {
    pub(crate) fn require(&self, db: &MemoryDatabase) -> Result<(), Anomaly> {
        current(db, &self.version)
    }

    pub(super) fn control(self, db: &MemoryDatabase) -> Result<Arc<()>, Anomaly> {
        self.require(db)?;
        let grant = Arc::new(());
        let mut member = db.publication.member.lock().expect("membership identity");
        let m = member.as_mut().ok_or_else(|| invalid("Missing family membership"))?;
        m.control = Arc::downgrade(&grant);
        Ok(grant)
    }
}

/// Authority for a stationary firing only. A reserved child has a live
/// register for recovery, but cannot obtain this permit until attachment.
pub struct FiringPermit(WritePermit);

impl super::FamilySet<super::Registered> {
    pub fn firing_permit(&self, db: &MemoryDatabase, permit: WritePermit) -> Result<FiringPermit, Anomaly> {
        self.require_published(db.id)?;
        self.check_member(db)?;
        permit.require(db)?;
        Ok(FiringPermit(permit))
    }
}

impl FiringPermit {
    pub(crate) fn activate(self, db: &MemoryDatabase) -> Result<Arc<()>, Anomaly> {
        self.0.control(db)
    }
}

pub(crate) enum Mutation {
    Standalone,
    Registered(WritePermit),
    /// Issued only by the native expiry planner for its immutable page.
    Expiry(Weak<()>),
}

impl Mutation {
    pub(crate) fn expiry(db: &MemoryDatabase) -> Result<Self, Anomaly> {
        db.publication.require_control()?;
        let member = db.publication.member.lock().expect("membership identity");
        Ok(match member.as_ref() {
            Some(m) if matches!(m.image, WriterImage::Registered(_)) => Self::Expiry(m.control.clone()),
            _ => Self::Standalone,
        })
    }

    pub(crate) fn require(&self, db: &MemoryDatabase) -> Result<(), Anomaly> {
        match self {
            Self::Standalone => db.publication.require_standalone(),
            Self::Registered(permit) => permit.require(db),
            Self::Expiry(grant) => {
                let member = db.publication.member.lock().expect("membership identity");
                if member.as_ref().is_some_and(|m| register_w31_step::in_planned_turn(m.control.ptr_eq(grant), grant.upgrade().is_some())) {
                    Ok(())
                } else {
                    Err(invalid("Expiry must publish in the control turn that planned the page"))
                }
            }
        }
    }
}

impl<W: MemberWriter, S, R> WriterRegister<W, S, R> {
    pub(super) fn require(&self, db: &MemoryDatabase, expected: W) -> Result<(), Anomaly> {
        current(db, &self.version)?;
        self.require_writer(expected).map_err(|_| invalid("The ordered family writer has been replaced"))
    }

    pub fn write_permit(&self, db: &MemoryDatabase, expected: W) -> Result<WritePermit, Anomaly> {
        self.require(db, expected)?;
        if self.held().is_some() { return Err(invalid("The writer is suspended")); }
        Ok(WritePermit { version: self.version.clone() })
    }
}

impl<W: MemberWriter, S: Receipt, R: Receipt> WriterRegister<W, S, R> {
    /// A new member accepts only a serving first epoch. An already opened
    /// register cannot be displaced, even by a byte-identical image.
    pub fn bind(&mut self, db: &MemoryDatabase) -> Result<(), Anomaly> {
        db.require_live()?;
        if !register_w31_step::may_bind(self.writer().database() == db.id, self.version.upgrade().is_some()) {
            return Err(invalid("Invalid writer register identity"));
        }
        let stamp = self.stamp().map_err(|_| invalid("Invalid register receipt"))?;
        let mut member = db.publication.member.lock().expect("membership identity");
        let m = member.as_mut().ok_or_else(|| invalid("Missing family membership"))?;
        let same_stamp = match m.image {
            WriterImage::Registered(saved) => Some(stamp == saved),
            WriterImage::Standalone => None,
        };
        if !register_w31_step::opens(same_stamp, m.version.is_some(), m.lease.upgrade().is_some()) {
            return Err(invalid("Register does not open this family member"));
        }
        let version = Arc::new(());
        self.version = Arc::downgrade(&version);
        m.image = WriterImage::Registered(stamp);
        m.version = Some(version);
        m.control = Weak::new();
        Ok(())
    }

    // Only after checking the old version and computing the next stamp.
    pub(super) fn install(&mut self, db: &mut MemoryDatabase, value: Standing<W, S, R>, stamp: RegisterStamp) {
        let m = db.publication.member.get_mut().expect("membership identity").as_mut().expect("bound member");
        let version = Arc::new(());
        self.version = Arc::downgrade(&version);
        self.value = value;
        m.image = WriterImage::Registered(stamp);
        m.version = Some(version);
        m.control = Weak::new();
    }

    fn ordered_head(&self, families: &ManagedFamilies, db: &MemoryDatabase, writer: W) -> Result<FamilyCut, Refused> {
        let current = families.require_published(db.id)
            .and_then(|()| families.check_member(db))
            .and_then(|()| self.require(db, writer));
        if !register_w31_step::takes_orders(current.is_ok(), db.is_terminal()) { return Err(Refused::Replaced); }
        Ok(db.family_cut())
    }

    /// The host attests the receipt. Only the installed engine can name the fence.
    pub fn suspend(
        &mut self, families: &ManagedFamilies, db: &mut MemoryDatabase, writer: W, fence: FamilyCut, receipt: S,
    ) -> Result<(), Refused> {
        if self.ordered_head(families, db, writer)? != fence { return Err(Refused::HeadMoved); }
        self.admit(writer)?;
        let mut next = Standing::serving(writer);
        next.suspend(writer, receipt)?;
        let stamp = next.stamp().map_err(|_| Refused::Replaced)?;
        self.install(db, next, stamp);
        Ok(())
    }

    /// The current head can move under a suspension during inherited erasure.
    /// Compare the requested cut with that head, independently of the older fence.
    pub fn resume(
        &mut self, families: &ManagedFamilies, db: &mut MemoryDatabase, request: Lift<'_, W, FamilyCut>,
        key: fn(&S) -> [u8; 32], issue: impl FnOnce(&S, W) -> R,
    ) -> Result<R, Refused> where S: Clone, R: Clone {
        let head = self.ordered_head(families, db, request.writer)?;
        let mut next = self.value.clone();
        let reply = next.resume(request, &head, key, issue)?;
        if !register_w31_step::is_next_writer(next.writer().database() == db.id, self.writer().epoch(), next.writer().epoch()) {
            return Err(Refused::Replaced);
        }
        let stamp = next.stamp().map_err(|_| Refused::Replaced)?;
        self.install(db, next, stamp);
        Ok(reply)
    }
}
