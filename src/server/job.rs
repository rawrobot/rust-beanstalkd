//! Job and JobStats definitions for beanstalkd implementation.
//!
//! These types are designed for use with a key-value store backend.

use super::ids::{ConnectionId, JobId};
use std::time::SystemTime;
use tokio::time::{Duration, Instant};

/// Represents the different states a job can be in within a tube
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum JobState {
    Ready,
    Delayed,
    Reserved,
    Buried,
}

/// Error types for invalid job state transitions
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransitionError {
    /// Transition is not allowed by beanstalkd protocol
    InvalidTransition { from: JobState, to: JobState },
    /// Job is reserved by a different connection
    WrongConnection {
        reserved_by: Option<ConnectionId>,
        attempted_by: Option<ConnectionId>,
    },
    /// Job is not in the expected state for this operation
    UnexpectedState {
        expected: JobState,
        actual: JobState,
    },
}

impl std::fmt::Display for TransitionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TransitionError::InvalidTransition { from, to } => {
                write!(f, "Invalid transition from {:?} to {:?}", from, to)
            }
            TransitionError::WrongConnection {
                reserved_by,
                attempted_by,
            } => {
                write!(
                    f,
                    "Job reserved by {:?}, attempted by {:?}",
                    reserved_by, attempted_by
                )
            }
            TransitionError::UnexpectedState { expected, actual } => {
                write!(f, "Expected job state {:?}, but was {:?}", expected, actual)
            }
        }
    }
}

impl std::error::Error for TransitionError {}

/// Queue-specific metadata for jobs
#[derive(Debug, Clone)]
pub struct QueueMetadata {
    /// When a delayed job becomes ready
    pub ready_at: Option<Instant>,
    /// Priority for queue ordering (lower = higher priority)
    pub effective_priority: u32,
    /// When job was reserved (for TTR calculations)
    pub reserved_at: Option<SystemTime>,
    /// Which connection reserved this job
    pub reserved_by: Option<ConnectionId>,
}

impl QueueMetadata {
    pub fn new(priority: u32) -> Self {
        Self {
            ready_at: None,
            effective_priority: priority,
            reserved_at: None,
            reserved_by: None,
        }
    }

    pub fn with_delay(priority: u32, delay_seconds: u32) -> Self {
        Self {
            ready_at: Some(Instant::now() + Duration::from_secs(delay_seconds as u64)),
            effective_priority: priority,
            reserved_at: None,
            reserved_by: None,
        }
    }
}

/// Enhanced job with queue metadata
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
    /// Time when the job was created.
    pub created_at: SystemTime,
    /// Current state of the job.
    pub state: JobState,
    /// Queue-specific metadata.
    pub queue_metadata: QueueMetadata,
}

impl Job {
    /// Create a new job.
    pub fn new(id: JobId, priority: u32, delay: u32, ttr: u32, body: Vec<u8>) -> Self {
        let state = if delay > 0 {
            JobState::Delayed
        } else {
            JobState::Ready
        };

        let queue_metadata = if delay > 0 {
            QueueMetadata::with_delay(priority, delay)
        } else {
            QueueMetadata::new(priority)
        };

        Job {
            id: id,
            priority,
            delay,
            ttr,
            body,
            created_at: SystemTime::now(),
            state,
            queue_metadata,
        }
    }

    /// Validate if a state transition is allowed according to beanstalkd protocol
    pub fn is_valid_transition(from: JobState, to: JobState) -> bool {
        use JobState::*;

        match (from, to) {
            // From Ready state
            (Ready, Reserved) => true, // reserve command
            (Ready, Delayed) => true,  // kick with delay (rare)
            (Ready, Ready) => true,    // no-op

            // From Reserved state
            (Reserved, Ready) => true,    // release command
            (Reserved, Delayed) => true,  // release with delay
            (Reserved, Buried) => true,   // bury command
            (Reserved, Reserved) => true, // no-op

            // From Delayed state
            (Delayed, Ready) => true,   // kick command or time expiration
            (Delayed, Delayed) => true, // no-op or delay update

            // From Buried state
            (Buried, Ready) => true,  // kick command
            (Buried, Buried) => true, // no-op

            // Invalid transitions
            (Ready, Buried) => false,     // Can't bury non-reserved jobs
            (Delayed, Reserved) => false, // Can't reserve delayed jobs directly
            (Delayed, Buried) => false,   // Can't bury delayed jobs
            (Buried, Reserved) => false,  // Can't reserve buried jobs directly
            (Buried, Delayed) => false,   // Can't delay buried jobs
        }
    }

    /// Attempt to transition job to a new state with validation
    pub fn transition_to(
        &mut self,
        new_state: JobState,
        connection_id: Option<ConnectionId>,
    ) -> Result<(), TransitionError> {
        // Check if transition is valid according to protocol
        if !Self::is_valid_transition(self.state, new_state) {
            return Err(TransitionError::InvalidTransition {
                from: self.state,
                to: new_state,
            });
        }

        // Special validation for operations on reserved jobs
        if self.state == JobState::Reserved {
            // Only the connection that reserved the job can operate on it
            if self.queue_metadata.reserved_by != connection_id {
                return Err(TransitionError::WrongConnection {
                    reserved_by: self.queue_metadata.reserved_by,
                    attempted_by: connection_id,
                });
            }
        }

        // Special validation for reserving jobs
        if new_state == JobState::Reserved {
            // Can only reserve ready jobs
            if self.state != JobState::Ready {
                return Err(TransitionError::UnexpectedState {
                    expected: JobState::Ready,
                    actual: self.state,
                });
            }
        }

        // Perform the transition
        self.state = new_state;

        // Update metadata based on new state
        match new_state {
            JobState::Reserved => {
                self.queue_metadata.reserved_at = Some(SystemTime::now());
                self.queue_metadata.reserved_by = connection_id;
            }
            JobState::Ready => {
                // Clear reservation metadata when moving to ready
                self.queue_metadata.reserved_at = None;
                self.queue_metadata.reserved_by = None;
                self.queue_metadata.ready_at = None;
            }
            JobState::Buried => {
                // Clear reservation metadata when burying
                self.queue_metadata.reserved_at = None;
                self.queue_metadata.reserved_by = None;
                self.queue_metadata.ready_at = None;
            }
            JobState::Delayed => {
                // Clear reservation metadata when delaying
                self.queue_metadata.reserved_at = None;
                self.queue_metadata.reserved_by = None;
                // ready_at should be set separately via set_delay()
            }
        }
        self.state = new_state; // Update state for next round of processing
        Ok(())
    }

    /// Convenience method for reserving jobs
    pub fn reserve_by(&mut self, connection_id: ConnectionId) -> Result<(), TransitionError> {
        self.transition_to(JobState::Reserved, Some(connection_id))
    }

    /// Release job back to ready or delayed state
    pub fn release_by(
        &mut self,
        connection_id: ConnectionId,
        delay_seconds: u32,
    ) -> Result<(), TransitionError> {
        // Validate the connection can release this job
        if self.state != JobState::Reserved {
            return Err(TransitionError::UnexpectedState {
                expected: JobState::Reserved,
                actual: self.state,
            });
        }

        if self.queue_metadata.reserved_by != Some(connection_id) {
            return Err(TransitionError::WrongConnection {
                reserved_by: self.queue_metadata.reserved_by,
                attempted_by: Some(connection_id),
            });
        }

        if delay_seconds > 0 {
            self.set_delay(delay_seconds);
            self.transition_to(JobState::Delayed, Some(connection_id))
        } else {
            self.transition_to(JobState::Ready, Some(connection_id))
        }
    }

    /// Bury a reserved job
    pub fn bury_by(&mut self, connection_id: ConnectionId) -> Result<(), TransitionError> {
        if self.state != JobState::Reserved {
            return Err(TransitionError::UnexpectedState {
                expected: JobState::Reserved,
                actual: self.state,
            });
        }

        if self.queue_metadata.reserved_by != Some(connection_id) {
            return Err(TransitionError::WrongConnection {
                reserved_by: self.queue_metadata.reserved_by,
                attempted_by: Some(connection_id),
            });
        }

        self.transition_to(JobState::Buried, Some(connection_id))
    }

    /// Kick a buried or delayed job to ready state
    pub fn kick(&mut self) -> Result<(), TransitionError> {
        match self.state {
            JobState::Buried | JobState::Delayed => self.transition_to(JobState::Ready, None),
            _ => Err(TransitionError::UnexpectedState {
                expected: JobState::Buried, // or Delayed, but we'll use Buried as primary
                actual: self.state,
            }),
        }
    }

    /// Set the delay for this job
    pub fn set_delay(&mut self, delay_seconds: u32) {
        if delay_seconds > 0 {
            self.queue_metadata.ready_at =
                Some(Instant::now() + Duration::from_secs(delay_seconds as u64));
        } else {
            self.queue_metadata.ready_at = None;
        }
    }

    /// Update the priority of this job
    pub fn update_priority(&mut self, new_priority: u32) {
        self.priority = new_priority;
        self.queue_metadata.effective_priority = new_priority;
    }

    /// Check if job is reserved by a specific connection
    pub fn is_reserved_by(&self, connection_id: ConnectionId) -> bool {
        self.state == JobState::Reserved && self.queue_metadata.reserved_by == Some(connection_id)
    }

    /// Check if job can be operated on by a connection (for delete operations)
    pub fn can_be_operated_by(&self, connection_id: ConnectionId) -> bool {
        match self.state {
            JobState::Reserved => self.queue_metadata.reserved_by == Some(connection_id),
            _ => true, // Non-reserved jobs can be deleted by anyone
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
        if let Some(reserved_at) = self.queue_metadata.reserved_at {
            reserved_at
                .checked_add(Duration::from_secs(self.ttr as u64))
                .and_then(|deadline| deadline.duration_since(SystemTime::now()).ok())
                .map(|d| d.as_secs())
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn create_test_job() -> Job {
        Job::new(JobId::from(123), 1024, 0, 60, b"test data".to_vec())
    }

    fn create_delayed_job() -> Job {
        Job::new(JobId::from(456), 1024, 5, 60, b"delayed data".to_vec())
    }

    #[test]
    fn test_job_creation_ready() {
        let job = create_test_job();

        assert_eq!(job.id, JobId::from(123));
        assert_eq!(job.priority, 1024);
        assert_eq!(job.delay, 0);
        assert_eq!(job.ttr, 60);
        assert_eq!(job.body, b"test data");
        assert_eq!(job.state, JobState::Ready);
        assert!(job.queue_metadata.ready_at.is_none());
        assert_eq!(job.queue_metadata.effective_priority, 1024);
        assert!(job.queue_metadata.reserved_at.is_none());
        assert!(job.queue_metadata.reserved_by.is_none());
    }

    #[test]
    fn test_job_creation_delayed() {
        let job = create_delayed_job();

        assert_eq!(job.state, JobState::Delayed);
        assert!(job.queue_metadata.ready_at.is_some());
        // Should be ready in approximately 5 seconds
        let ready_at = job.queue_metadata.ready_at.unwrap();
        let expected_delay = Duration::from_secs(5);
        let actual_delay = ready_at.duration_since(Instant::now());
        assert!(actual_delay <= expected_delay + Duration::from_millis(100));
        assert!(actual_delay >= expected_delay - Duration::from_millis(100));
    }

    #[test]
    fn test_valid_transitions() {
        // Test Ready -> Reserved
        let mut job = create_test_job();
        let conn_id = ConnectionId::from(1);

        assert!(job.transition_to(JobState::Reserved, Some(conn_id)).is_ok());
        assert_eq!(job.state, JobState::Reserved);
        assert_eq!(job.queue_metadata.reserved_by, Some(conn_id));
        assert!(job.queue_metadata.reserved_at.is_some());

        // Test Reserved -> Ready
        assert!(job.transition_to(JobState::Ready, Some(conn_id)).is_ok());
        assert_eq!(job.state, JobState::Ready);
        assert!(job.queue_metadata.reserved_by.is_none());
        assert!(job.queue_metadata.reserved_at.is_none());

        // Test Ready -> Reserved -> Buried
        assert!(job.transition_to(JobState::Reserved, Some(conn_id)).is_ok());
        assert!(job.transition_to(JobState::Buried, Some(conn_id)).is_ok());
        assert_eq!(job.state, JobState::Buried);

        // Test Buried -> Ready
        assert!(job.transition_to(JobState::Ready, None).is_ok());
        assert_eq!(job.state, JobState::Ready);
    }

    #[test]
    fn test_invalid_transitions() {
        let mut job = create_test_job();

        // Can't bury a ready job directly
        let result = job.transition_to(JobState::Buried, None);
        assert!(matches!(
            result,
            Err(TransitionError::InvalidTransition {
                from: JobState::Ready,
                to: JobState::Buried
            })
        ));

        // Can't reserve a buried job
        job.state = JobState::Buried;
        let result = job.transition_to(JobState::Reserved, Some(ConnectionId::from(1)));
        assert!(matches!(
            result,
            Err(TransitionError::InvalidTransition {
                from: JobState::Buried,
                to: JobState::Reserved
            })
        ));

        // Can't reserve a delayed job directly
        job.state = JobState::Delayed;
        let result = job.transition_to(JobState::Reserved, Some(ConnectionId::from(1)));
        assert!(matches!(
            result,
            Err(TransitionError::InvalidTransition {
                from: JobState::Delayed,
                to: JobState::Reserved
            })
        ));
    }

    #[test]
    fn test_wrong_connection_transitions() {
        let mut job = create_test_job();
        let conn1 = ConnectionId::from(1);
        let conn2 = ConnectionId::from(2);

        // Reserve with conn1
        assert!(job.transition_to(JobState::Reserved, Some(conn1)).is_ok());

        // Try to release with conn2 (should fail)
        let result = job.transition_to(JobState::Ready, Some(conn2));
        assert!(
            matches!(result, Err(TransitionError::WrongConnection { reserved_by: Some(c1), attempted_by: Some(c2) }) if c1 == conn1 && c2 == conn2)
        );

        // Try to bury with conn2 (should fail)
        let result = job.transition_to(JobState::Buried, Some(conn2));
        assert!(matches!(
            result,
            Err(TransitionError::WrongConnection { .. })
        ));

        // Release with correct connection should work
        assert!(job.transition_to(JobState::Ready, Some(conn1)).is_ok());
    }

    #[test]
    fn test_reserve_by_convenience_method() {
        let mut job = create_test_job();
        let conn_id = ConnectionId::from(1);

        assert!(job.reserve_by(conn_id).is_ok());
        assert_eq!(job.state, JobState::Reserved);
        assert_eq!(job.queue_metadata.reserved_by, Some(conn_id));

        // Can't reserve already reserved job
        let result = job.reserve_by(ConnectionId::from(2));
        assert!(matches!(
            result,
            Err(TransitionError::WrongConnection { .. })
        ));
    }

    #[test]
    fn test_release_by_convenience_method() {
        let mut job = create_test_job();
        let conn_id = ConnectionId::from(1);

        // Reserve first
        assert!(job.reserve_by(conn_id).is_ok());

        // Release without delay
        assert!(job.release_by(conn_id, 0).is_ok());
        assert_eq!(job.state, JobState::Ready);
        assert!(job.queue_metadata.ready_at.is_none());

        // Reserve again and release with delay
        assert!(job.reserve_by(conn_id).is_ok());
        assert!(job.release_by(conn_id, 10).is_ok());
        assert_eq!(job.state, JobState::Delayed);
        assert!(job.queue_metadata.ready_at.is_some());

        // Try to release non-reserved job
        job.state = JobState::Ready;
        let result = job.release_by(conn_id, 0);
        assert!(matches!(
            result,
            Err(TransitionError::UnexpectedState {
                expected: JobState::Reserved,
                actual: JobState::Ready
            })
        ));
    }

    #[test]
    fn test_bury_by_convenience_method() {
        let mut job = create_test_job();
        let conn_id = ConnectionId::from(1);

        // Can't bury non-reserved job
        let result = job.bury_by(conn_id);
        assert!(matches!(
            result,
            Err(TransitionError::UnexpectedState {
                expected: JobState::Reserved,
                actual: JobState::Ready
            })
        ));

        // Reserve and bury
        assert!(job.reserve_by(conn_id).is_ok());
        assert!(job.bury_by(conn_id).is_ok());
        assert_eq!(job.state, JobState::Buried);

        // Wrong connection can't bury
        job.state = JobState::Reserved;
        job.queue_metadata.reserved_by = Some(ConnectionId::from(1));
        let result = job.bury_by(ConnectionId::from(2));
        assert!(matches!(
            result,
            Err(TransitionError::WrongConnection { .. })
        ));
    }

    #[test]
    fn test_kick_convenience_method() {
        let mut job = create_test_job();

        // Can't kick ready job
        let result = job.kick();
        assert!(matches!(
            result,
            Err(TransitionError::UnexpectedState {
                expected: JobState::Buried,
                actual: JobState::Ready
            })
        ));

        // Kick buried job
        job.state = JobState::Buried;
        assert!(job.kick().is_ok());
        assert_eq!(job.state, JobState::Ready);

        // Kick delayed job
        job.state = JobState::Delayed;
        assert!(job.kick().is_ok());
        assert_eq!(job.state, JobState::Ready);
    }

    #[test]
    fn test_set_delay() {
        let mut job = create_test_job();

        // Set delay
        job.set_delay(30);
        assert!(job.queue_metadata.ready_at.is_some());
        let ready_at = job.queue_metadata.ready_at.unwrap();
        let expected_delay = Duration::from_secs(30);
        let actual_delay = ready_at.duration_since(Instant::now());
        assert!(actual_delay <= expected_delay + Duration::from_millis(100));

        // Clear delay
        job.set_delay(0);
        assert!(job.queue_metadata.ready_at.is_none());
    }

    #[test]
    fn test_update_priority() {
        let mut job = create_test_job();

        job.update_priority(2048);
        assert_eq!(job.priority, 2048);
        assert_eq!(job.queue_metadata.effective_priority, 2048);
    }

    #[test]
    fn test_is_reserved_by() {
        let mut job = create_test_job();
        let conn_id = ConnectionId::from(1);

        assert!(!job.is_reserved_by(conn_id));

        job.reserve_by(conn_id).unwrap();
        assert!(job.is_reserved_by(conn_id));
        assert!(!job.is_reserved_by(ConnectionId::from(2)));

        job.transition_to(JobState::Ready, Some(conn_id)).unwrap();
        assert!(!job.is_reserved_by(conn_id));
    }

    #[test]
    fn test_can_be_operated_by() {
        let mut job = create_test_job();
        let conn1 = ConnectionId::from(1);
        let conn2 = ConnectionId::from(2);

        // Non-reserved jobs can be operated by anyone
        assert!(job.can_be_operated_by(conn1));
        assert!(job.can_be_operated_by(conn2));

        // Reserved jobs can only be operated by the reserving connection
        job.reserve_by(conn1).unwrap();
        assert!(job.can_be_operated_by(conn1));
        assert!(!job.can_be_operated_by(conn2));

        // After releasing, anyone can operate again
        job.transition_to(JobState::Ready, Some(conn1)).unwrap();
        assert!(job.can_be_operated_by(conn1));
        assert!(job.can_be_operated_by(conn2));
    }

    #[test]
    fn test_age() {
        let job = create_test_job();

        // Age should be very small (just created)
        let age = job.age().unwrap();
        assert!(age <= 1); // Should be 0 or 1 second
    }

    #[test]
    fn test_delay_left() {
        let job = create_delayed_job();

        let delay_left = job.delay_left();
        assert!(delay_left.is_some());
        assert!(delay_left.unwrap() <= 5); // Should be close to 5 seconds
    }
}
