//! Job and JobStats definitions for beanstalkd implementation.
//!
//! These types are designed for use with a key-value store backend.

// use std::time::{Duration, SystemTime};
use super::ids::JobId;
use tokio::time::Duration;
use std::time::SystemTime;

/// Represents the different states a job can be in within a tube
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobState {
    Ready,
    Delayed,
    Reserved,
    Buried,
}
// /// Tracks statistics for a job.
// #[derive(Debug, Clone, Default)]
// pub struct JobStats {
//     /// Number of times this job has been reserved.
//     pub reserves: u32,
//     /// Number of times this job has timed out during a reservation.
//     pub timeouts: u32,
//     /// Number of times a client has released this job from a reservation.
//     pub releases: u32,
//     /// Number of times this job has been buried.
//     pub buries: u32,
//     /// Number of times this job has been kicked.
//     pub kicks: u32,
// }

/// Represents a job in the queue.
#[derive(Debug, Clone)]
pub struct Job {
    /// Unique job ID.
    pub id: JobId,
    /// Priority (lower values are more urgent).
    pub priority: u32,
    /// Delay in seconds before the job becomes ready.
    pub delay: u32,
    /// Time-to-run in seconds.
    pub ttr: u32,
    /// Opaque job body.
    pub body: Vec<u8>,
    // /// Time when the job was created.
    pub created_at: SystemTime,
    // /// Time when the job was reserved (if any).
    pub reserved_at: Option<SystemTime>,

    pub state: JobState,
    // /// Statistics for this job.
    //pub stats: JobStats,
}

impl Job {
    /// Create a new job.
    pub fn new(id: JobId, priority: u32, delay: u32, ttr: u32, body: Vec<u8>) -> Self {

       let state = if  delay > 0 {
            JobState::Delayed
        } else {
            JobState::Ready
        } ;

        Job {
            id: id,
            priority,
            delay,
            ttr,
            body,
            created_at: SystemTime::now(),
            reserved_at: None,
            state,
        }
    }

    /// Returns the age of the job in seconds.
    pub fn age(&self) -> Option<u64> {
        self.created_at.elapsed().ok().map(|d| d.as_secs())
    }

    /// Returns the number of seconds left until the job is ready (for delayed jobs).
    pub fn delay_left(&self) -> Option<u64> {
            self.created_at
                .checked_add(Duration::from_secs(self.delay as u64))
                .and_then(|ready_time| ready_time.duration_since(SystemTime::now()).ok())
                .map(|d| d.as_secs())
    }

    /// Returns the number of seconds left to run (for reserved jobs).
    pub fn time_left(&self) -> Option<u64> {
            if let Some(reserved_at) = self.reserved_at {
                reserved_at
                    .checked_add(Duration::from_secs(self.ttr as u64))
                    .and_then(|deadline| deadline.duration_since(SystemTime::now()).ok())
                    .map(|d| d.as_secs())
            } else {
                None
            }
    }
}
