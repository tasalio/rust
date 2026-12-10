//! Heartbeats for `tokio-cron-scheduler`: a job made with [`job`] or [`every`] checks in under the
//! handle you give it, and sends its own schedule, so the heartbeat exists from the first run.
//! Jobs added to the scheduler any other way are left alone: they carry no name to check in by,
//! so `TASALIO_HEARTBEATS=all` adds none of them.
//!
//! ```no_run
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let tasalio = tasalio::init(tasalio::Options::default());
//! let scheduler = tokio_cron_scheduler::JobScheduler::new().await?;
//! let nightly = tasalio::scheduler::job(&tasalio, "0 0 3 * * *", "nightly-sync", || async {
//!     Ok::<_, std::io::Error>(())
//! })?;
//! scheduler.add(nightly).await?;
//! # Ok(())
//! # }
//! ```

use crate::{Client, Level, Monitor};
use std::fmt::Display;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;
use tokio_cron_scheduler::{Job, JobSchedulerError};

type Run = Pin<Box<dyn Future<Output = ()> + Send>>;

/// A cron job that checks in as `name`: start with the schedule, then ok, or fail with the
/// error the run returned. The schedule is read in UTC, as `Job::new_async` reads it. A job
/// that runs more often than once a minute still runs, without check-ins.
pub fn job<F, Fut, T, E>(client: &Client, schedule: &str, name: &str, run: F) -> Result<Job, JobSchedulerError>
where
    F: FnMut() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + 'static,
    E: Display + Send + 'static,
{
    let mut each = watch(client, name, plan(schedule), run);
    Job::new_async(schedule, move |_, _| each())
}

/// A job run every `interval`, as `Job::new_repeated_async` runs it, that checks in as `name`
/// and sends the interval as `interval_seconds`. One under a minute runs without check-ins.
pub fn every<F, Fut, T, E>(client: &Client, interval: Duration, name: &str, run: F) -> Result<Job, JobSchedulerError>
where
    F: FnMut() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + 'static,
    E: Display + Send + 'static,
{
    let mut each = watch(client, name, Plan::every(interval), run);
    Job::new_repeated_async(interval, move |_, _| each())
}

/// One run of a job made with [`job`] (`interval` `None`) or [`every`], for the spec's fixtures.
#[doc(hidden)]
pub fn __run_once<F, Fut, T, E>(client: &Client, schedule: &str, interval: Option<Duration>, name: &str, run: F) -> Run
where
    F: FnMut() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + 'static,
    E: Display + Send + 'static,
{
    watch(client, name, interval.map_or_else(|| plan(schedule), Plan::every), run)()
}

fn watch<F, Fut, T, E>(
    client: &Client,
    name: &str,
    plan: Plan,
    mut run: F,
) -> impl FnMut() -> Run + Send + Sync + use<F, Fut, T, E>
where
    F: FnMut() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + 'static,
    E: Display + Send + 'static,
{
    let (client, handle) = (client.clone(), handle(name));
    if plan == Plan::TooOften {
        let message = format!("{handle} runs more often than once a minute; it will not check in");
        client.inner.diag.log(Level::Warn, "heartbeat_schedule", &message);
    }
    move || {
        let (client, handle, plan, run) = (client.clone(), handle.clone(), plan.clone(), run());
        Box::pin(async move {
            let _ = match plan {
                Plan::TooOften => run.await,
                Plan::Unknown => client.heartbeat(&handle, run).await,
                Plan::Cron(cron) => client.heartbeat_monitor(&handle, &Monitor::schedule(cron), run).await,
                Plan::Every(seconds) => {
                    client.heartbeat_monitor(&handle, &Monitor::interval(Duration::from_secs(seconds)), run).await
                }
            };
        })
    }
}

/// The job's name as a handle: lowercase, every run of other characters one `-`, at most 64.
fn handle(name: &str) -> String {
    let mut handle = String::new();
    for c in name.to_lowercase().chars() {
        if matches!(c, 'a'..='z' | '0'..='9' | '_' | '-') {
            handle.push(c);
        } else if !handle.ends_with('-') {
            handle.push('-');
        }
    }
    handle.truncate(64);
    handle
}

#[derive(Clone, Debug, PartialEq)]
enum Plan {
    /// The five-field cron expression the server reads.
    Cron(String),
    /// An interval in whole seconds.
    Every(u64),
    /// A schedule with no cron form here: the job checks in without one.
    Unknown,
    TooOften,
}

impl Plan {
    fn every(interval: Duration) -> Plan {
        if interval < Duration::from_secs(60) { Plan::TooOften } else { Plan::Every(interval.as_secs()) }
    }
}

/// The scheduler's expression leads with seconds and may end with a year.
fn plan(schedule: &str) -> Plan {
    let fields: Vec<&str> = schedule.split_whitespace().collect();
    match fields.len() {
        5 => Plan::Cron(fields.join(" ")),
        6 | 7 if fields[0].parse::<u8>().is_err() => Plan::TooOften,
        6 | 7 if fields.get(6).is_none_or(|year| *year == "*") => Plan::Cron(fields[1..6].join(" ")),
        _ => Plan::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_job_name_becomes_a_handle_and_its_schedule_a_monitor() {
        assert_eq!(handle("Nightly Sync: EU/West"), "nightly-sync-eu-west");
        assert_eq!(handle(&"A".repeat(80)).len(), 64);
        assert_eq!(plan("0 0 3 * * *"), Plan::Cron("0 3 * * *".into()));
        assert_eq!(plan("0 30 9 * * Mon *"), Plan::Cron("30 9 * * Mon".into()));
        assert_eq!(plan("*/5 * * * *"), Plan::Cron("*/5 * * * *".into()));
        assert_eq!(plan("1/10 * * * * *"), Plan::TooOften);
        assert_eq!(plan("* * * * * *"), Plan::TooOften);
        assert_eq!(plan("0 0 3 * * * 2030"), Plan::Unknown);
        assert_eq!(plan("every day"), Plan::Unknown);
        assert_eq!(Plan::every(Duration::from_secs(3600)), Plan::Every(3600));
        assert_eq!(Plan::every(Duration::from_secs(30)), Plan::TooOften);
    }

    #[test]
    fn a_job_is_built_from_a_schedule_the_scheduler_reads() {
        let client = Client::new(crate::Options::new().enabled(false));
        let run = || async { Ok::<_, std::io::Error>(()) };
        assert!(job(&client, "0 0 3 * * *", "nightly-sync", run).is_ok());
        assert!(job(&client, "not a schedule", "nightly-sync", run).is_err());
        assert!(every(&client, Duration::from_secs(3600), "hourly-export", run).is_ok());
    }
}
