//! Micrometer's `ProcessorMetrics` gauges, read from the operating system rather than a JVM bean.

#[path = "processor_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod processor_step;
use processor_step as step;

use std::time::Duration;

use bijection_effects::Tick;

/// The previous CPU reading, from which the next one's recent usage is measured.
pub(crate) struct CpuSampler { previous: Option<CpuSample> }
#[derive(Clone, Copy)]
struct CpuSample { at: Tick, process: Duration, system: Option<SystemTicks> }
#[derive(Clone, Copy)]
struct SystemTicks { busy: u64, total: u64 }

/// `None` is a value this platform cannot report, exported as NaN.
pub(crate) struct ProcessorReading { pub(crate) system_cpu_usage: Option<f64>, pub(crate) process_cpu_usage: Option<f64>, pub(crate) load_average: Option<f64> }

#[forbid(unsafe_code)]
impl CpuSampler {
    /// `now` is the registry's reading of its injected monotonic clock.
    pub(crate) fn new(now: Tick) -> Self { Self { previous: sample(now) } }

    /// Usage since the previous reading, like the JDK's `getCpuLoad` and `getProcessCpuLoad`, normalised over every processor.
    /// The elapsed interval is measured between the registry's monotonic readings `now`, never the host's own clock.
    pub(crate) fn read(&mut self, now: Tick, processors: usize) -> ProcessorReading {
        let current = sample(now);
        if self.previous.is_none() { self.previous = current; }
        let (system_cpu_usage, process_cpu_usage) = match (self.previous, current) {
            (Some(previous), Some(current)) if current.at > previous.at => {
                let wall = current.at.saturating_duration_since(previous.at).as_secs_f64() * step::processor_count(processors) as f64;
                let process = current.process.saturating_sub(previous.process).as_secs_f64() / wall;
                let system = previous.system.zip(current.system).and_then(|(old, new)| {
                    let (busy, total) = step::usage_interval(old.busy, old.total, new.busy, new.total)?;
                    Some(busy as f64 / total as f64)
                });
                self.previous = Some(current);
                (system.map(|usage| usage.clamp(0.0, 1.0)), Some(process.clamp(0.0, 1.0)))
            }
            _ => (None, None),
        };
        ProcessorReading { system_cpu_usage, process_cpu_usage, load_average: load_average() }
    }
}

#[forbid(unsafe_code)]
fn sample(at: Tick) -> Option<CpuSample> {
    Some(CpuSample { at, process: process_cpu_time()?, system: system_ticks() })
}

#[cfg(unix)]
fn process_cpu_time() -> Option<Duration> {
    let (user, system) = {
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
        let ptr = usage.as_mut_ptr();
        // SAFETY: getrusage has exclusive, aligned storage for one rusage.
        // Success initializes both timevals. No other fields are read.
        #[allow(unsafe_code)]
        unsafe {
            if libc::getrusage(libc::RUSAGE_SELF, ptr) != 0 { return None; }
            ((*ptr).ru_utime, (*ptr).ru_stime)
        }
    };
    #[forbid(unsafe_code)]
    {
        let time = |value: libc::timeval| {
            Duration::from_secs(step::nonnegative(value.tv_sec as i64))
                + Duration::from_micros(step::nonnegative(value.tv_usec as i64))
        };
        Some(time(user) + time(system))
    }
}
#[cfg(not(unix))]
#[forbid(unsafe_code)]
fn process_cpu_time() -> Option<Duration> { None }

/// The aggregate `cpu` line of Linux's `/proc/stat`: user, nice, system, idle, iowait, irq, softirq and steal ticks.
#[forbid(unsafe_code)]
fn system_ticks() -> Option<SystemTicks> {
    let stat = std::fs::read_to_string("/proc/stat").ok()?;
    parse_system_ticks(stat.lines().next()?)
}

#[forbid(unsafe_code)]
fn parse_system_ticks(line: &str) -> Option<SystemTicks> {
    let mut fields = line.split_ascii_whitespace();
    if fields.next()? != "cpu" { return None; }
    let ticks = fields.take(8).map(|field| field.parse::<u64>().ok()).collect::<Option<Vec<_>>>()?;
    let total = ticks.iter().try_fold(0u64, |total, tick| step::add_ticks(total, *tick))?;
    let idle = step::idle_ticks(*ticks.get(3)?, ticks.get(4).copied())?;
    Some(SystemTicks { busy: step::busy_ticks(total, idle)?, total })
}

#[cfg(any(target_os = "linux", target_vendor = "apple"))]
fn load_average() -> Option<f64> {
    let mut load = 0.0;
    // SAFETY: the exclusive double holds the single requested sample for the entire call.
    #[allow(unsafe_code)]
    let count = unsafe { libc::getloadavg(&mut load, 1) };
    #[forbid(unsafe_code)]
    { step::load_available(count, load >= 0.0).then_some(load) }
}
#[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
#[forbid(unsafe_code)]
fn load_average() -> Option<f64> { None }

#[cfg(test)]
#[forbid(unsafe_code)]
mod tests {
    use super::*;

    #[test]
    fn proc_stat_busy_ticks_exclude_idle_and_iowait() {
        let ticks = parse_system_ticks("cpu  10 2 3 80 5 0 0 0 0 0").unwrap();
        assert_eq!((ticks.busy, ticks.total), (15, 100));
        assert!(parse_system_ticks("cpu0 1 2 3 4").is_none());
        assert!(parse_system_ticks("cpu  x").is_none());
    }

    #[cfg(unix)]
    #[test]
    fn process_usage_is_a_fraction_of_every_processor() {
        let monotonic = rtdb_effects::system::monotonic();
        let started = monotonic.now();
        let mut sampler = CpuSampler::new(started);
        let mut spin = 0u64;
        while monotonic.now().saturating_duration_since(started) < Duration::from_millis(50) { spin = std::hint::black_box(spin.wrapping_add(1)); }
        let reading = sampler.read(monotonic.now(), 1);
        let usage = reading.process_cpu_usage.expect("unix reports process CPU time");
        assert!(usage > 0.0 && usage <= 1.0, "{usage}");
        #[cfg(target_os = "linux")]
        assert!(reading.system_cpu_usage.is_some_and(|usage| (0.0..=1.0).contains(&usage)));
        #[cfg(any(target_os = "linux", target_vendor = "apple"))]
        assert!(reading.load_average.is_some_and(|load| load >= 0.0));
    }

    #[test]
    fn usage_is_measured_over_the_injected_clock_and_a_still_clock_reports_none() {
        let origin = rtdb_effects::system::monotonic().now();
        let mut sampler = CpuSampler::new(origin);
        let still = sampler.read(origin, 1);
        assert_eq!((still.system_cpu_usage, still.process_cpu_usage), (None, None));
        #[cfg(unix)]
        {
            let later = origin.checked_add(Duration::from_secs(3600)).unwrap();
            let usage = sampler.read(later, 1).process_cpu_usage.expect("unix reports process CPU time");
            assert!((0.0..1.0).contains(&usage), "an hour of injected time dwarfs this test's CPU time: {usage}");
        }
    }
}
