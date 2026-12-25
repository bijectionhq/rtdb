//! The expiry of a reserved fork against its attach and its discard, over every order of their steps.
//!
//! The model is the register that holds the disposition, and the head of the fork. Each write of the register compares the
//! version that was read and follows the shipped `may_follow`. The timer runs the shipped steps and can stop after any of them.
//! The attach goes by the shipped `attach_step`: it claims, goes on, publishes the head (`bind_run`) and writes that. A discard
//! claims the fork and ends it.

use crate::{contract::Next, expire_run::*, fork_step::*};
use vstd::prelude::*;

verus! {

pub struct World {
    pub version: u64,
    pub phase: Option<Phase>,
    /// The head of the fork has an End. A published head gets none here, and an ended one is never published (`bind_run`).
    pub ended: bool,
    pub published: bool,
}

pub enum Timer {
    Idle,
    Waits { act: Act<u64, ()>, run: ExpireRun },
    Told { ended: bool },
}

pub enum Attach {
    /// It asks what stands.
    Asks,
    /// It read no disposition at `version`.
    Claims { version: u64 },
    /// It read its own claim at `version`.
    Goes { version: u64 },
    /// The register says that it goes on.
    Publishes,
    Writes { version: u64 },
    Told { attached: bool },
}

pub enum Discarder {
    Asks,
    Claims { version: u64 },
    /// The register holds its claim.
    Ends,
    Over,
}

#[derive(Clone, Copy)]
pub enum Who {
    Timer,
    Attach,
    Discard,
    StopTimer,
    StopAttach,
    /// The attach cannot place its marked fork any more.
    Unplaceable,
}

pub struct Outcome {
    pub world: World,
    pub timer: Timer,
    pub attach: Attach,
    pub other: Attach,
}

impl Attach {
    pub open spec fn attached(self) -> bool { self matches Attach::Told { attached } && attached }

    pub open spec fn refused(self) -> bool { self matches Attach::Told { attached } && !attached }
}

pub open spec fn goes_on(phase: Option<Phase>) -> bool { phase == Some(Phase::Attaching) || phase == Some(Phase::Attached) }

pub open spec fn given_up(phase: Option<Phase>) -> bool { attach(phase) is GivenUp }

/// A published fork has an attach that went on, and an End needs the expiry, a discard or an attach that cannot place the fork.
pub open spec fn holds(world: World) -> bool {
    &&& world.published ==> goes_on(world.phase) && !world.ended
    &&& world.ended ==> given_up(world.phase) || world.phase == Some(Phase::Attaching)
    &&& world.phase == Some(Phase::Attached) ==> world.published
    &&& world.phase != Some(Phase::Ended)
}

pub open spec fn fits(stage: Stage, act: Act<u64, ()>) -> bool {
    match (stage, act) {
        (Stage::Taking, Act::Take) | (Stage::Looking, Act::Look) | (Stage::TakingFrom, Act::TakeFrom(_)) => true,
        (Stage::Ending, Act::End) | (Stage::Unplacing, Act::EndUnplaced) | (Stage::Discarding, Act::Discard(_)) => true,
        _ => false,
    }
}

/// What the register says while the timer sends `act`.
pub open spec fn stands(act: Act<u64, ()>, world: World) -> bool {
    match act {
        Act::Take | Act::Look => true,
        Act::TakeFrom(version) => read_at(version, Some(Phase::Claimed), world),
        Act::End => world.phase == Some(Phase::Expired),
        Act::EndUnplaced => goes_on(world.phase),
        Act::Discard(_) => world.phase == Some(Phase::Discarding) || world.phase == Some(Phase::Discarded),
    }
}

/// `phase` was read at `version`, and the register still holds it unless it moved.
pub open spec fn read_at(version: u64, phase: Option<Phase>, world: World) -> bool {
    version <= world.version && (version == world.version ==> world.phase == phase)
}

pub open spec fn timer_sound(timer: Timer, world: World) -> bool {
    match timer {
        Timer::Idle => true,
        Timer::Waits { act, run } => fits(run.stage, act) && stands(act, world),
        Timer::Told { ended } => ended ==> world.ended,
    }
}

pub open spec fn attach_sound(attach: Attach, world: World) -> bool {
    match attach {
        Attach::Asks => true,
        Attach::Claims { version } => read_at(version, None, world),
        Attach::Goes { version } => read_at(version, Some(Phase::Claimed), world),
        Attach::Publishes => goes_on(world.phase),
        Attach::Writes { version } => world.published && read_at(version, Some(Phase::Attaching), world),
        Attach::Told { attached } => if attached { world.published } else { given_up(world.phase) || world.ended },
    }
}

pub open spec fn discard_sound(discard: Discarder, world: World) -> bool {
    match discard {
        Discarder::Claims { version } => read_at(version, None, world),
        Discarder::Ends => world.phase == Some(Phase::Discarding) || world.phase == Some(Phase::Discarded),
        _ => true,
    }
}

/// What one step can do to the world: an answer that was once true stays true.
pub open spec fn follows_on(before: World, after: World) -> bool {
    &&& before.version <= after.version <= before.version + 1
    &&& before.version == after.version ==> before.phase == after.phase
    &&& before.ended ==> after.ended
    &&& before.published ==> after.published
    &&& given_up(before.phase) ==> given_up(after.phase)
    &&& before.phase == Some(Phase::Expired) ==> after.phase == Some(Phase::Expired)
    &&& goes_on(before.phase) ==> goes_on(after.phase)
    &&& before.phase == Some(Phase::Discarding) || before.phase == Some(Phase::Discarded)
        ==> after.phase == Some(Phase::Discarding) || after.phase == Some(Phase::Discarded)
}

/// The compare of the register, and the shipped rule on what may follow.
fn put(world: &mut World, version: Option<u64>, next: Phase) -> (landed: bool)
    requires
        old(world).version < u64::MAX,
        holds(*old(world)),
        !(next is Ended),
        next is Attached ==> old(world).published,
    ensures
        holds(*final(world)),
        follows_on(*old(world), *final(world)),
        landed ==> final(world).phase == Some(next) && final(world).version == old(world).version + 1
            && step(old(world).phase, next, true)
            && (version matches Some(version) ==> version == old(world).version)
            && (version is None ==> old(world).phase is None),
        !landed ==> *final(world) == *old(world),
{
    let held = match version {
        Some(version) => version == world.version,
        None => world.phase.is_none(),
    };
    if !held || !may_follow(world.phase, next, true) { return false; }
    world.phase = Some(next);
    world.version = world.version + 1;
    true
}

/// Ends the head, unless it was published.
fn end(world: &mut World) -> (ended: bool)
    requires
        holds(*old(world)),
        given_up(old(world).phase) || old(world).phase == Some(Phase::Attaching) || old(world).published,
    ensures
        holds(*final(world)),
        follows_on(*old(world), *final(world)),
        final(world).version == old(world).version,
        final(world).phase == old(world).phase,
        ended ==> final(world).ended,
{
    if world.published { return false; }
    world.ended = true;
    true
}

fn carry_out(world: &mut World, act: Act<u64, ()>, unplaceable: bool) -> (told: Told<u64, (), ()>)
    requires
        old(world).version < u64::MAX,
        holds(*old(world)),
        stands(act, *old(world)),
    ensures
        holds(*final(world)),
        follows_on(*old(world), *final(world)),
        match act {
            Act::Take | Act::TakeFrom(_) =>
                told is Moved || (told is Taken && final(world).phase == Some(Phase::Expired)),
            Act::Look => *final(world) == *old(world) && match old(world).phase {
                None => told == Told::<u64, (), ()>::Found(Found::Missing),
                Some(Phase::Claimed) => told == Told::<u64, (), ()>::Found(Found::Claimed(old(world).version)),
                Some(Phase::Attaching) => told == Told::<u64, (), ()>::Found(Found::Attaching),
                Some(Phase::Expired) => told == Told::<u64, (), ()>::Found(Found::Expired),
                Some(Phase::Discarding) => told == Told::<u64, (), ()>::Found(Found::Discarding(())),
                _ => told == Told::<u64, (), ()>::Found(Found::Over),
            },
            Act::End | Act::EndUnplaced | Act::Discard(_) => told is Left || (told is Ended && final(world).ended),
        },
{
    match act {
        Act::Take => if put(world, None, Phase::Expired) { Told::Taken } else { Told::Moved },
        Act::TakeFrom(version) => if put(world, Some(version), Phase::Expired) { Told::Taken } else { Told::Moved },
        Act::Look => match world.phase {
            None => Told::Found(Found::Missing),
            Some(Phase::Claimed) => Told::Found(Found::Claimed(world.version)),
            Some(Phase::Attaching) => Told::Found(Found::Attaching),
            Some(Phase::Expired) => Told::Found(Found::Expired),
            Some(Phase::Discarding) => Told::Found(Found::Discarding(())),
            Some(Phase::Attached | Phase::Ended | Phase::Discarded) => Told::Found(Found::Over),
        },
        Act::EndUnplaced => {
            if !unplaceable { return Told::Left; }
            if end(world) { Told::Ended } else { Told::Left }
        }
        Act::End | Act::Discard(_) => if end(world) { Told::Ended } else { Told::Left },
    }
}

/// One act of the timer, and the shipped step that hears its answer.
fn timer_steps(world: &mut World, timer: Timer, unplaceable: bool) -> (out: Timer)
    requires
        old(world).version < u64::MAX,
        holds(*old(world)),
        timer_sound(timer, *old(world)),
    ensures
        holds(*final(world)),
        follows_on(*old(world), *final(world)),
        timer_sound(out, *final(world)),
{
    let turn = match timer {
        Timer::Idle => begin(),
        Timer::Waits { act, run } => {
            let told = carry_out(world, act, unplaceable);
            run.on(told)
        }
        told => return told,
    };
    match turn {
        Next::Ask(act, run) => Timer::Waits { act, run },
        Next::Done(Ok(ended)) => Timer::Told { ended },
        // The timer stays armed and comes again.
        Next::Done(Err(_)) => Timer::Idle,
    }
}

/// One step of an attach. What it may do is the shipped `attach_step`.
fn attach_steps(world: &mut World, attach: Attach) -> (out: Attach)
    requires
        old(world).version < u64::MAX,
        holds(*old(world)),
        attach_sound(attach, *old(world)),
    ensures
        holds(*final(world)),
        follows_on(*old(world), *final(world)),
        attach_sound(out, *final(world)),
{
    match attach {
        Attach::Asks => match attach_step(world.phase) {
            AttachStep::Claim => Attach::Claims { version: world.version },
            AttachStep::GoOn => match world.phase {
                Some(Phase::Claimed) => Attach::Goes { version: world.version },
                _ => Attach::Publishes,
            },
            AttachStep::Published => Attach::Told { attached: true },
            AttachStep::Over | AttachStep::GivenUp => Attach::Told { attached: false },
        },
        Attach::Claims { version } => {
            put(world, Some(version), Phase::Claimed);
            Attach::Asks
        }
        Attach::Goes { version } => if put(world, Some(version), Phase::Attaching) { Attach::Publishes } else { Attach::Asks },
        Attach::Publishes => {
            if world.ended { return Attach::Told { attached: false }; }
            world.published = true;
            match world.phase {
                Some(Phase::Attaching) => Attach::Writes { version: world.version },
                _ => Attach::Asks,
            }
        }
        Attach::Writes { version } => {
            put(world, Some(version), Phase::Attached);
            Attach::Asks
        }
        told => told,
    }
}

fn discard_steps(world: &mut World, discard: Discarder) -> (out: Discarder)
    requires
        old(world).version < u64::MAX,
        holds(*old(world)),
        discard_sound(discard, *old(world)),
    ensures
        holds(*final(world)),
        follows_on(*old(world), *final(world)),
        discard_sound(out, *final(world)),
{
    match discard {
        Discarder::Asks => match world.phase {
            None => Discarder::Claims { version: world.version },
            Some(Phase::Discarding) => Discarder::Ends,
            _ => Discarder::Over,
        },
        Discarder::Claims { version } => if put(world, Some(version), Phase::Discarding) { Discarder::Ends } else { Discarder::Asks },
        Discarder::Ends => {
            end(world);
            let version = world.version;
            put(world, Some(version), Phase::Discarded);
            Discarder::Over
        }
        Discarder::Over => Discarder::Over,
    }
}

/// **The timer and an attach have one winner, and both hear of it.** Whoever was told "attached" has a fork that no expiry and
/// no discard ends, and whoever was refused has one that was given up or has ended. The timer is told that it ended a fork only
/// where nobody was told "attached". That holds for every order of the timer, two attempts at the attach and a discard, with a
/// stop after each step.
fn the_timer_and_an_attach_have_one_winner(orders: &Vec<Who>) -> (out: Outcome)
    requires orders@.len() < u64::MAX - 1,
    ensures
        out.attach.attached() || out.other.attached() ==> out.world.published && !out.world.ended,
        out.attach.refused() || out.other.refused() ==> given_up(out.world.phase) || out.world.ended,
        out.timer matches Timer::Told { ended } && ended ==> out.world.ended && !out.attach.attached() && !out.other.attached(),
        !(out.attach.attached() && out.other.refused()),
{
    let mut world = World { version: 0, phase: None, ended: false, published: false };
    let mut timer = Timer::Idle;
    let mut attach = Attach::Asks;
    let mut other = Attach::Asks;
    let mut discard = Discarder::Asks;
    let mut unplaceable = false;
    let mut at: usize = 0;
    while at < orders.len()
        invariant
            at <= orders@.len(),
            orders@.len() < u64::MAX - 1,
            world.version <= at,
            holds(world),
            timer_sound(timer, world),
            attach_sound(attach, world),
            attach_sound(other, world),
            discard_sound(discard, world),
        decreases orders@.len() - at,
    {
        match orders[at] {
            Who::Timer => { timer = timer_steps(&mut world, timer, unplaceable); }
            Who::Attach => { attach = attach_steps(&mut world, attach); }
            Who::Discard => { discard = discard_steps(&mut world, discard); }
            Who::StopTimer => { timer = Timer::Idle; }
            Who::StopAttach => {
                // The next attempt runs in its place.
                let left = attach;
                attach = other;
                other = match left { Attach::Told { attached } => Attach::Told { attached }, _ => Attach::Asks };
            }
            Who::Unplaceable => { unplaceable = true; }
        }
        at += 1;
    }
    Outcome { world, timer, attach, other }
}

/// **An unknown answer is never taken as an end.** The caller hears the failure, and the timer comes again.
fn a_failure_is_told_as_it_came<P, D, F>(run: ExpireRun, why: F) -> (out: Turn<P, D, F>)
    ensures out == ends::<P, D, F>(Err(Unfinished::Failed(why))),
{
    run.on(Told::Failed(why))
}

/// **An attach that holds its name is not ended by its expiry**, unless it cannot place its fork.
fn an_expiry_leaves_an_attach_that_goes_on() -> (out: (Turn<u64, (), ()>, Turn<u64, (), ()>))
    ensures
        out.0 == next::<u64, (), ()>(Act::EndUnplaced, Stage::Unplacing),
        out.1 == ends::<u64, (), ()>(Ok(false)),
{
    let looks = ExpireRun { stage: Stage::Looking };
    let unplaces = ExpireRun { stage: Stage::Unplacing };
    (looks.on(Told::Found(Found::Attaching)), unplaces.on(Told::Left))
}

}
