#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match charge {
        Ok(settings) => out == Ok(()) && *final(current) == settings &&
            match placement {
                Some(next) => *final(service) == next,
                None => *final(service) == *old(service),
            },
        Err(reason) => out == Err(reason) && *final(current) == *old(current)
            && *final(service) == *old(service),
    },
))]
pub(super) fn charged_settings<S, P, E>(
    current: &mut S, service: &mut P, charge: Result<S, E>, placement: Option<P>,
) -> Result<(), E> {
    match charge {
        Ok(settings) => {
            if let Some(next) = placement { *service = next; }
            *current = settings;
            Ok(())
        }
        Err(reason) => Err(reason),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match charge {
        None => out == Ok(()) && *final(current) == None::<F>,
        Some(Ok(floor)) => out == Ok(()) && *final(current) == Some(floor),
        Some(Err(reason)) => out == Err(reason) && *final(current) == *old(current),
    },
))]
pub(super) fn charged_floor<F, E>(current: &mut Option<F>, charge: Option<Result<F, E>>) -> Result<(), E> {
    match charge {
        None => *current = None,
        Some(Ok(floor)) => *current = Some(floor),
        Some(Err(reason)) => return Err(reason),
    }
    Ok(())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match staged {
        Ok(rows) => out == Ok(rows),
        Err(reason) => out == Err((session, reason)),
    },
))]
pub(super) fn staged_result<R, E, S>(staged: Result<Option<R>, E>, session: S) -> Result<Option<R>, (S, E)> {
    match staged {
        Ok(rows) => Ok(rows),
        Err(reason) => Err((session, reason)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.1 == 1,
        match current {
            Some(floor) => out.0 == floor,
            None => out.0 == empty,
        },
))]
pub(super) fn submission_floor<F>(current: Option<F>, empty: F) -> (F, usize) {
    let floor = match current {
        Some(floor) => floor,
        None => empty,
    };
    (floor, 1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match reply {
        Ok(submitted) => out == Ok(submitted),
        Err(reason) => out == Err((reason, observer)),
    },
))]
pub(super) fn submission_report<T, E, O>(reply: Result<T, E>, observer: Option<O>) -> Result<T, (E, Option<O>)> {
    match reply {
        Ok(submitted) => Ok(submitted),
        Err(reason) => Err((reason, observer)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match declared {
        Some(options) => out == options,
        None => out == defaults,
    },
))]
pub(super) fn read_options<T>(declared: Option<T>, defaults: T) -> T {
    match declared {
        Some(options) => options,
        None => defaults,
    }
}
