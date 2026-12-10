//! Heartbeats for `tokio-cron-scheduler`: a job made with [`job`] checks in under the handle you
//! give it, and sends its own schedule, so the heartbeat exists from the first run. Jobs added
//! to the scheduler any other way are left alone.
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
use tokio_cron_scheduler::{Job, JobSchedulerError};

/// A cron job that checks in as `name`: start with the schedule, then ok, or fail with the
/// error the run returned. The schedule is read in UTC, as `Job::new_async` reads it. A job
/// that runs more often than once a minute still runs, without check-ins.
pub fn job<F, Fut, T, E>(client: &Client, schedule: &str, name: &str, mut run: F) -> Result<Job, JobSchedulerError>
where
    F: FnMut() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: Send,
    E: Display + Send,
{
    let (client, handle, plan) = (client.clone(), handle(name), plan(schedule));
    if plan == Plan::TooOften {
        let message = format!("{handle} runs more often than once a minute; it will not check in");
        client.inner.diag.log(Level::Warn, "heartbeat_schedule", &message);
    }
    Job::new_async(schedule, move |_, _| {
        let (client, handle, plan, run) = (client.clone(), handle.clone(), plan.clone(), run());
        Box::pin(async move {
            let _ = match plan {
                Plan::TooOften => run.await,
                Plan::Unknown => client.heartbeat(&handle, run).await,
                Plan::Cron(cron) => client.heartbeat_monitor(&handle, &Monitor::schedule(cron), run).await,
            };
        })
    })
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
    /// A schedule with no cron form here: the job checks in without one.
    Unknown,
    TooOften,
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
    }

    #[test]
    fn a_job_is_built_from_a_schedule_the_scheduler_reads() {
        let client = Client::new(crate::Options::new().enabled(false));
        let run = || async { Ok::<_, std::io::Error>(()) };
        assert!(job(&client, "0 0 3 * * *", "nightly-sync", run).is_ok());
        assert!(job(&client, "not a schedule", "nightly-sync", run).is_err());
    }
}
