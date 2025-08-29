//! Tube (queue) management for beanstalkd protocol with tokio support.

use super::ids::{ConnectionId, JobId};
use super::job::{Job, JobState};
use super::job_queues::JobQueues;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Notify};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Statistics for a tube.
#[derive(Debug, Clone, Default)]
pub struct TubeStats {
    /// Current number of ready jobs in this tube.
    pub current_jobs_ready: u32,
    /// Current number of delayed jobs in this tube.
    pub current_jobs_delayed: u32,
    /// Current number of reserved jobs in this tube.
    pub current_jobs_reserved: u32,
    /// Current number of buried jobs in this tube.
    pub current_jobs_buried: u32,
    /// Total number of jobs ever created in this tube.
    pub total_jobs: u64,
    /// Number of open connections that have issued a reserve command while watching this tube.
    pub current_watching: u32,
    /// Number of open connections that have issued a reserve command while watching this tube but not yet received a response.
    pub current_waiting: u32,
    /// Number of open connections that are currently using this tube.
    pub current_using: u32,
    /// Number of delete commands for this tube.
    pub cmd_delete: u64,
    /// Cumulative count of pause-tube commands.
    pub cmd_pause_tube: u64,
    /// Number of seconds the tube has been paused for.
    pub pause: u32,
    /// Number of seconds the tube has been paused for.
    pub pause_time_left: u32,
}

/// Internal tube state that needs to be protected by mutex.
#[derive(Debug)]
struct TubeState {
    /// All jobs in this tube, indexed by ID
    jobs: HashMap<JobId, Arc<Mutex<Job>>>,
    /// Specialized queues for different states
    queues: JobQueues,
    /// Set of reserved job IDs for quick lookup
    reserved: HashSet<JobId>,
    /// Statistics
    stats: TubeStats,
    /// Pause state
    paused_until: Option<Instant>,
}

/// Represents a tube (queue) in the beanstalkd system with tokio support.
#[derive(Debug, Clone)]
pub struct Tube {
    pub name: String,
    state: Arc<Mutex<TubeState>>,
    pub job_available: Arc<Notify>,
}

impl Tube {
    /// Creates a new tube with the given name.
    pub fn new(name: String) -> Self {
        Self {
            name,
            state: Arc::new(Mutex::new(TubeState {
                jobs: HashMap::new(),
                queues: JobQueues::new(),
                reserved: HashSet::new(),
                stats: TubeStats::default(),
                paused_until: None,
            })),
            job_available: Arc::new(Notify::new()),
        }
    }

    /// Add a job to this tube
    pub async fn add_job(&self, job: Job, delay_seconds: u32) -> JobId {
        let job_id = job.id;
        let priority = job.priority;
        let job_arc = Arc::new(Mutex::new(job));

        let mut state = self.state.lock().await;
        state.jobs.insert(job_id, job_arc.clone());

        // Add to appropriate queue based on delay
        if delay_seconds > 0 {
            let ready_at = Instant::now() + Duration::from_secs(delay_seconds as u64);
            state.queues.add_delayed(job_id, ready_at);
            state.stats.current_jobs_delayed += 1;

            // Update job state to delayed
            let job_arc_clone = job_arc.clone();
            drop(state);
            let mut job = job_arc_clone.lock().await;
            job.transition_to(JobState::Delayed, None);
            job.queue_metadata.ready_at = Some(ready_at);
            drop(job);
        } else {
            state.queues.add_ready(job_id, priority);
            state.stats.current_jobs_ready += 1;
            let should_notify = true;
            drop(state);

            // Update job state to ready
            let mut job = job_arc.lock().await;
            job.transition_to(JobState::Ready, None);
            drop(job);

            if should_notify {
                self.job_available.notify_one();
            }
        }

        // Update total jobs count
        let mut state = self.state.lock().await;
        state.stats.total_jobs += 1;
        drop(state);

        job_id
    }

/// Reserve the next ready job for a specific connection
pub async fn reserve_job(&self, connection_id: ConnectionId) -> Option<JobId> {
    self.process_delayed_jobs().await;

    let mut state = self.state.lock().await;

    if self.is_paused_internal(&state).await {
        return None;
    }

    if let Some(job_id) = state.queues.pop_ready() {
        state.stats.current_jobs_ready -= 1;
        let job_arc = match state.jobs.get(&job_id) {
            Some(j) => j.clone(),
            None => {
                // No job found, put stats back
                state.stats.current_jobs_ready += 1;
                return None;
            }
        };
        drop(state); // release state before touching job

        // Try to transition job itself first
        let mut job = job_arc.lock().await;
        if job.transition_to(JobState::Reserved, Some(connection_id)).is_ok() {
            drop(job);

            // Now update state to reflect reservation
            let mut state = self.state.lock().await;
            state.reserved.insert(job_id);
            state.stats.current_jobs_reserved += 1;
            Some(job_id)
        } else {
            let priority = job.priority;
            drop(job);

            // Transition failed: requeue job safely
            let mut state = self.state.lock().await;
            state.queues.add_ready(job_id, priority);
            state.stats.current_jobs_ready += 1;
            None
        }
    } else {
        None
    }
}
    /// Reserve a job with optional timeout and mandatory cancellation support
    pub async fn reserve_job_with_timeout(
        &self,
        connection_id: ConnectionId,
        timeout: Option<Duration>,
        cancellation_token: CancellationToken,
    ) -> Option<JobId> {
        let timeout_instant = timeout.map(|d| Instant::now() + d);

        loop {
            // Always check cancellation first
            if cancellation_token.is_cancelled() {
                return None;
            }

            // Try to reserve immediately
            if let Some(job_id) = self.reserve_job(connection_id).await {
                return Some(job_id);
            }

            // Check timeout
            if let Some(deadline) = timeout_instant
                && Instant::now() >= deadline
            {
                return None;
            }

            // Wait for notification, timeout, or cancellation
            match timeout_instant {
                Some(deadline) => {
                    tokio::select! {
                        _ = self.job_available.notified() => continue,
                        _ = tokio::time::sleep_until(deadline) => return None,
                        _ = cancellation_token.cancelled() => return None,
                    }
                }
                None => {
                    tokio::select! {
                        _ = self.job_available.notified() => continue,
                        _ = cancellation_token.cancelled() => return None,
                    }
                }
            }
        }
    }

    /// Move job between states (much simpler now!)
    pub async fn move_job(
        &self,
        job_id: JobId,
        target_state: JobState,
        delay_seconds: Option<u32>,
    ) -> bool {
        let mut state = self.state.lock().await;

        let job_arc = match state.jobs.get(&job_id) {
            Some(job_arc) => job_arc.clone(),
            None => return false,
        };

        let mut job = job_arc.lock().await;
        let current_state = job.state;

        if current_state == target_state || !Job::is_valid_transition(current_state, target_state){
            drop(job);
            return true; // Already in target state
        }

        // Remove from current queue/set
        match current_state {
            JobState::Ready => {
                state.queues.remove_job(job_id);
                state.stats.current_jobs_ready -= 1;
            }
            JobState::Delayed => {
                state.queues.remove_job(job_id);
                state.stats.current_jobs_delayed -= 1;
            }
            JobState::Reserved => {
                state.reserved.remove(&job_id);
                state.stats.current_jobs_reserved -= 1;
            }
            JobState::Buried => {
                state.queues.remove_job(job_id);
                state.stats.current_jobs_buried -= 1;
            }
        }

        // Add to target queue/set
        let should_notify = match target_state {
            JobState::Ready => {
                let priority = job.priority;
                state.queues.add_ready(job_id, priority);
                state.stats.current_jobs_ready += 1;
                true
            }
            JobState::Delayed => {
                let delay = delay_seconds.unwrap_or(0);
                let ready_at = Instant::now() + Duration::from_secs(delay as u64);
                state.queues.add_delayed(job_id, ready_at);
                state.stats.current_jobs_delayed += 1;
                job.queue_metadata.ready_at = Some(ready_at);
                false
            }
            JobState::Reserved => {
                // Only allow moving to reserved from ready state
                if current_state != JobState::Ready {
                    // Put the job back where it came from
                    match current_state {
                        JobState::Delayed => {
                            if let Some(ready_at) = job.queue_metadata.ready_at {
                                state.queues.add_delayed(job_id, ready_at);
                                state.stats.current_jobs_delayed += 1;
                            }
                        }
                        JobState::Buried => {
                            state.queues.add_buried(job_id);
                            state.stats.current_jobs_buried += 1;
                        }
                        _ => {}
                    }
                    drop(job);
                    return false;
                }
                state.reserved.insert(job_id);
                state.stats.current_jobs_reserved += 1;
                false
            }
            JobState::Buried => {
                state.queues.add_buried(job_id);
                state.stats.current_jobs_buried += 1;
                false
            }
        };

        // Update job state
        job.transition_to(target_state, None);
        drop(job);
        drop(state);

        if should_notify {
            self.job_available.notify_one();
        }

        true
    }

    /// Release a reserved job back to ready or delayed queue
    pub async fn release_job(&self, job_id: JobId, delay_seconds: u32) -> bool {
        if self.get_job_state(job_id).await != Some(JobState::Reserved) {
            return false;
        }

        if delay_seconds > 0 {
            self.move_job(job_id, JobState::Delayed, Some(delay_seconds))
                .await
        } else {
            self.move_job(job_id, JobState::Ready, None).await
        }
    }

    /// Bury a reserved job
    pub async fn bury_job(&self, job_id: JobId) -> bool {
        if self.get_job_state(job_id).await != Some(JobState::Reserved) {
            return false;
        }

        self.move_job(job_id, JobState::Buried, None).await
    }

    /// Delete a job from any queue it's in
    pub async fn delete_job(&self, job_id: JobId) -> bool {
        let mut state = self.state.lock().await;

        let job_arc = match state.jobs.get(&job_id) {
            Some(job_arc) => job_arc.clone(),
            None => return false,
        };

        let job = job_arc.lock().await;
        let current_state = job.state;
        drop(job);

        // Remove from current queue/set
        match current_state {
            JobState::Ready => {
                state.queues.remove_job(job_id);
                state.stats.current_jobs_ready -= 1;
            }
            JobState::Delayed => {
                state.queues.remove_job(job_id);
                state.stats.current_jobs_delayed -= 1;
            }
            JobState::Reserved => {
                state.reserved.remove(&job_id);
                state.stats.current_jobs_reserved -= 1;
            }
            JobState::Buried => {
                state.queues.remove_job(job_id);
                state.stats.current_jobs_buried -= 1;
            }
        }

        // Remove from jobs map
        state.jobs.remove(&job_id);
        state.stats.cmd_delete += 1;
        drop(state);

        true
    }

    /// Kick buried jobs back to ready queue
    pub async fn kick_jobs(&self, bound: u32) -> u32 {
        let mut state = self.state.lock().await;
        let mut kicked = 0;

        while kicked < bound {
            if let Some(job_id) = state.queues.pop_buried() {
                // Move to ready queue
                let job_arc = state.jobs.get(&job_id).cloned();
                if let Some(job_arc) = job_arc {
                    let job = job_arc.lock().await;
                    let priority = job.priority;
                    drop(job);

                    state.queues.add_ready(job_id, priority);
                    state.stats.current_jobs_buried -= 1;
                    state.stats.current_jobs_ready += 1;
                    kicked += 1;
                } else {
                    break; // Job not found, stop kicking
                }
            } else {
                break; // No more buried jobs
            }
        }

        if kicked > 0 {
            drop(state);
            self.job_available.notify_waiters();
        }

        kicked
    }

    /// Pause the tube for specified seconds
    pub async fn pause(&self, delay_seconds: u32) {
        let mut state = self.state.lock().await;
        state.paused_until = Some(Instant::now() + Duration::from_secs(delay_seconds as u64));
        state.stats.cmd_pause_tube += 1;
        state.stats.pause = delay_seconds;
    }

    /// Check if tube is currently paused
    #[allow(dead_code)]
    pub async fn is_paused(&self) -> bool {
        let state = self.state.lock().await;
        self.is_paused_internal(&state).await
    }

    async fn is_paused_internal(&self, state: &TubeState) -> bool {
        if let Some(paused_until) = state.paused_until
            && Instant::now() < paused_until
        {
            return true;
        }
        false
    }

    /// Process delayed jobs that are ready to become ready
    pub async fn process_delayed_jobs(&self) -> u32 {
        let ready_jobs = {
            let mut state = self.state.lock().await;
            state.queues.delayed.pop_ready_jobs()
        };

        if ready_jobs.is_empty() {
            return 0;
        }

        let moved = ready_jobs.len() as u32;

        {
            let mut state = self.state.lock().await;

            for delayed_job in ready_jobs {
                let job_id = delayed_job.job_id;

                // Update stats
                state.stats.current_jobs_delayed -= 1;

                // Get job details for ready queue
                if let Some(job_arc) = state.jobs.get(&job_id) {
                    let job = job_arc.lock().await;
                    let priority = job.priority;
                    drop(job);

                    state.queues.add_ready(job_id, priority);
                    state.stats.current_jobs_ready += 1;
                }
            }
        }

        if moved > 0 {
            self.job_available.notify_waiters();
        }

        moved
    }

    /// Increment watching count
    pub async fn add_watcher(&self) {
        let mut state = self.state.lock().await;
        state.stats.current_watching += 1;
    }

    /// Decrement watching count
    pub async fn remove_watcher(&self) {
        let mut state = self.state.lock().await;
        if state.stats.current_watching > 0 {
            state.stats.current_watching -= 1;
        }
    }

    /// Increment using count
    pub async fn add_user(&self) {
        let mut state = self.state.lock().await;
        state.stats.current_using += 1;
    }

    /// Decrement using count
    pub async fn remove_user(&self) {
        let mut state = self.state.lock().await;
        if state.stats.current_using > 0 {
            state.stats.current_using -= 1;
        }
    }

    /// Get total current jobs
    pub async fn total_current_jobs(&self) -> u32 {
        let state = self.state.lock().await;
        state.stats.current_jobs_ready
            + state.stats.current_jobs_delayed
            + state.stats.current_jobs_reserved
            + state.stats.current_jobs_buried
    }

    /// Get individual job counts
    pub async fn get_job_counts(&self) -> (u32, u32, u32, u32, u64) {
        let state = self.state.lock().await;
        (
            state.stats.current_jobs_ready,
            state.stats.current_jobs_reserved,
            state.stats.current_jobs_delayed,
            state.stats.current_jobs_buried,
            state.stats.total_jobs,
        )
    }

    /// Generate YAML stats
    pub async fn stats_yaml(&self) -> String {
        let state = self.state.lock().await;
        format!(
            "---\n\
            name: {}\n\
            current-jobs-urgent: 0\n\
            current-jobs-ready: {}\n\
            current-jobs-reserved: {}\n\
            current-jobs-delayed: {}\n\
            current-jobs-buried: {}\n\
            cmd-delete: {}\n\
            cmd-pause-tube: {}\n\
            current-watching: {}\n\
            current-using: {}\n\
            pause: {}\n\
            pause-time-left: {}\n\
            total-jobs: {}\n",
            self.name,
            state.stats.current_jobs_ready,
            state.stats.current_jobs_reserved,
            state.stats.current_jobs_delayed,
            state.stats.current_jobs_buried,
            state.stats.cmd_delete,
            state.stats.cmd_pause_tube,
            state.stats.current_watching,
            state.stats.current_using,
            state.stats.pause,
            state.stats.pause_time_left,
            state.stats.total_jobs
        )
    }

    /// Peek at next ready job
    pub async fn peek_ready_job(&self) -> Option<JobId> {
        let state = self.state.lock().await;
        state.queues.peek_ready()
    }

    /// Peek at next delayed job
    pub async fn peek_delayed_job(&self) -> Option<JobId> {
        let state = self.state.lock().await;
        state.queues.peek_delayed().map(|job| job.job_id)
    }

    /// Peek at next buried job
    pub async fn peek_buried_job(&self) -> Option<JobId> {
        let state = self.state.lock().await;
        state.queues.peek_buried()
    }

    /// Kick a specific job from buried to ready
    pub async fn kick_job(&self, job_id: JobId) -> bool {
        self.move_job(job_id, JobState::Ready, None).await
    }

    /// Get a job by ID
    pub async fn get_job(&self, job_id: JobId) -> Option<Arc<Mutex<Job>>> {
        let state = self.state.lock().await;
        state.jobs.get(&job_id).cloned()
    }

    /// Check if pause has expired and notify waiters
    pub async fn check_pause_expiration(&self) {
        let mut state = self.state.lock().await;
        if let Some(paused_until) = state.paused_until {
            if Instant::now() >= paused_until {
                // Pause has expired
                state.paused_until = None;
                state.stats.pause = 0;
                state.stats.pause_time_left = 0;
                drop(state);

                // Notify all waiting reservers
                self.job_available.notify_waiters();
            } else {
                // Update remaining pause time
                let remaining = paused_until.duration_since(Instant::now());
                state.stats.pause_time_left = remaining.as_secs() as u32;
            }
        }
    }

    /// Get the current state of a job
    pub async fn get_job_state(&self, job_id: JobId) -> Option<JobState> {
        let state = self.state.lock().await;

        if !state.jobs.contains_key(&job_id) {
            return None;
        }

        if state.queues.contains_ready(job_id) {
            Some(JobState::Ready)
        } else if state.queues.contains_delayed(job_id) {
            Some(JobState::Delayed)
        } else if state.reserved.contains(&job_id) {
            Some(JobState::Reserved)
        } else if state.queues.contains_buried(job_id) {
            Some(JobState::Buried)
        } else {
            None // Job exists but not in any queue (shouldn't happen)
        }
    }
}

impl Default for Tube {
    fn default() -> Self {
        Self::new("default".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::ids::{ConnectionId, JobId};
    use crate::server::job::Job;
    use tokio::time::Duration;
    use tokio_util::sync::CancellationToken;

    fn create_test_job(id: u64, priority: u32) -> Job {
        Job::new(
            JobId::from(id),
            priority,
            0,
            60,
            format!("test data {}", id).into_bytes(),
        )
    }

    fn create_test_connection_id() -> ConnectionId {
        ConnectionId::from(1)
    }

    #[tokio::test]
    async fn test_tube_creation() {
        let tube = Tube::new("test-tube".to_string());
        assert_eq!(tube.name, "test-tube");
        assert_eq!(tube.total_current_jobs().await, 0);
    }

    #[tokio::test]
    async fn test_add_ready_job() {
        let tube = Tube::new("test".to_string());
        let job = create_test_job(123, 1024);

        let job_id = tube.add_job(job, 0).await;
        assert_eq!(job_id, JobId::from(123));
        assert_eq!(tube.total_current_jobs().await, 1);

        let (ready, reserved, delayed, buried, total) = tube.get_job_counts().await;
        assert_eq!(ready, 1);
        assert_eq!(reserved, 0);
        assert_eq!(delayed, 0);
        assert_eq!(buried, 0);
        assert_eq!(total, 1);
    }

    #[tokio::test]
    async fn test_add_delayed_job() {
        let tube = Tube::new("test".to_string());
        let job = create_test_job(456, 1024);

        let job_id = tube.add_job(job, 10).await;
        assert_eq!(job_id, JobId::from(456));

        let (ready, _reserved, delayed, _buried, total) = tube.get_job_counts().await;
        assert_eq!(ready, 0);
        assert_eq!(delayed, 1);
        assert_eq!(total, 1);
    }

    #[tokio::test]
    async fn test_reserve_job() {
        let tube = Tube::new("test".to_string());
        let job = create_test_job(123, 1024);
        let connection_id = create_test_connection_id();

        tube.add_job(job, 0).await;
        let reserved_job_id = tube.reserve_job(connection_id).await.unwrap();
        assert_eq!(reserved_job_id, JobId::from(123));

        let (ready, reserved, delayed, buried, total) = tube.get_job_counts().await;
        assert_eq!(ready, 0);
        assert_eq!(reserved, 1);
        assert_eq!(total, 1);
    }

    #[tokio::test]
    async fn test_reserve_no_jobs() {
        let tube = Tube::new("test".to_string());
        let connection_id = create_test_connection_id();
        assert_eq!(tube.reserve_job(connection_id).await, None);
    }

    #[tokio::test]
    async fn test_priority_ordering() {
        let tube = Tube::new("test".to_string());
        let connection_id = create_test_connection_id();

        // Add jobs with different priorities (lower number = higher priority)
        tube.add_job(create_test_job(1, 1000), 0).await; // Low priority
        tube.add_job(create_test_job(2, 100), 0).await; // High priority
        tube.add_job(create_test_job(3, 500), 0).await; // Medium priority

        // Should reserve highest priority first (lowest number)
        assert_eq!(tube.reserve_job(connection_id).await, Some(JobId::from(2))); // Priority 100
        assert_eq!(tube.reserve_job(connection_id).await, Some(JobId::from(3))); // Priority 500
        assert_eq!(tube.reserve_job(connection_id).await, Some(JobId::from(1))); // Priority 1000
    }

    #[tokio::test]
    async fn test_release_job() {
        let tube = Tube::new("test".to_string());
        let job = create_test_job(123, 1024);
        let connection_id = create_test_connection_id();

        tube.add_job(job, 0).await;
        let reserved_job_id = tube.reserve_job(connection_id).await.unwrap();

        // Release job back to ready queue
        assert!(tube.release_job(reserved_job_id, 0).await);

        let (ready, reserved, delayed, buried, total) = tube.get_job_counts().await;
        assert_eq!(ready, 1);
        assert_eq!(reserved, 0);
        assert_eq!(total, 1);
    }

    #[tokio::test]
    async fn test_release_job_with_delay() {
        let tube = Tube::new("test".to_string());
        let job = create_test_job(123, 1024);
        let connection_id = create_test_connection_id();

        tube.add_job(job, 0).await;
        let reserved_job_id = tube.reserve_job(connection_id).await.unwrap();

        // Release job with delay
        assert!(tube.release_job(reserved_job_id, 5).await);

        let (ready, reserved, delayed, buried, total) = tube.get_job_counts().await;
        assert_eq!(ready, 0);
        assert_eq!(reserved, 0);
        assert_eq!(delayed, 1);
        assert_eq!(total, 1);
    }

    #[tokio::test]
    async fn test_bury_job() {
        let tube = Tube::new("test".to_string());
        let job = create_test_job(123, 1024);
        let connection_id = create_test_connection_id();

        tube.add_job(job, 0).await;
        let reserved_job_id = tube.reserve_job(connection_id).await.unwrap();

        // Bury the job
        assert!(tube.bury_job(reserved_job_id).await);

        let (ready, reserved, delayed, buried, total) = tube.get_job_counts().await;
        assert_eq!(ready, 0);
        assert_eq!(reserved, 0);
        assert_eq!(buried, 1);
        assert_eq!(total, 1);
    }

    #[tokio::test]
    async fn test_delete_job() {
        let tube = Tube::new("test".to_string());
        let job = create_test_job(123, 1024);

        tube.add_job(job, 0).await;
        assert!(tube.delete_job(JobId::from(123)).await);
        assert_eq!(tube.total_current_jobs().await, 0);

        // Try to delete non-existent job
        assert!(!tube.delete_job(JobId::from(999)).await);
    }

    #[tokio::test]
    async fn test_kick_jobs() {
        let tube = Tube::new("test".to_string());

        // Add and bury some jobs
        for i in 1..=3 {
            let job = create_test_job(i, 1024);
            tube.add_job(job, 0).await;
            let job_id = tube.reserve_job(create_test_connection_id()).await.unwrap();
            tube.bury_job(job_id).await;
        }

        let (ready, reserved, delayed, buried, total) = tube.get_job_counts().await;
        assert_eq!(buried, 3);
        assert_eq!(ready, 0);

        // Kick 2 jobs
        let kicked = tube.kick_jobs(2).await;
        assert_eq!(kicked, 2);

        let (ready, reserved, delayed, buried, total) = tube.get_job_counts().await;
        assert_eq!(buried, 1);
        assert_eq!(ready, 2);
    }

    #[tokio::test]
    async fn test_kick_job_specific() {
        let tube = Tube::new("test".to_string());
        let job = create_test_job(123, 1024);
        let connection_id = create_test_connection_id();

        tube.add_job(job, 0).await;
        let job_id = tube.reserve_job(connection_id).await.unwrap();
        tube.bury_job(job_id).await;

        // Kick specific job
        assert!(tube.kick_job(job_id).await);

        let (ready, reserved, delayed, buried, total) = tube.get_job_counts().await;
        assert_eq!(buried, 0);
        assert_eq!(ready, 1);
    }

    #[tokio::test]
    async fn test_pause_tube() {
        let tube = Tube::new("test".to_string());
        let job = create_test_job(123, 1024);

        tube.add_job(job, 0).await;
        tube.pause(1).await; // Pause for 1 second

        // Should not be able to reserve while paused
        assert_eq!(tube.reserve_job(create_test_connection_id()).await, None);

        // Wait for pause to expire
        tokio::time::sleep(Duration::from_secs(2)).await;
        tube.check_pause_expiration().await;

        // Should be able to reserve after pause expires
        assert_eq!(
            tube.reserve_job(create_test_connection_id()).await,
            Some(JobId::from(123))
        );
    }

    #[tokio::test]
    async fn test_peek_operations() {
        let tube = Tube::new("test".to_string());
        let ready_job = create_test_job(123, 1024);
        let delayed_job = create_test_job(456, 1024);

        // Add jobs to different queues
        tube.add_job(ready_job, 0).await;
        tube.add_job(delayed_job, 10).await;

        // Reserve and bury a job
        let reserved_job_id = tube.reserve_job(create_test_connection_id()).await.unwrap();
        tube.bury_job(reserved_job_id).await;

        // Test peek operations
        assert_eq!(tube.peek_ready_job().await, None); // No ready jobs left
        assert_eq!(tube.peek_delayed_job().await, Some(JobId::from(456)));
        assert_eq!(tube.peek_buried_job().await, Some(reserved_job_id));
    }

    #[tokio::test]
    async fn test_process_delayed_jobs() {
        let tube = Tube::new("test".to_string());

        // Add a job with very short delay
        let job = create_test_job(123, 1024);
        tube.add_job(job, 1).await; // 1 second delay

        let (ready, reserved, delayed, buried, total) = tube.get_job_counts().await;
        assert_eq!(delayed, 1);
        assert_eq!(ready, 0);

        // Wait for delay to pass
        tokio::time::sleep(Duration::from_secs(2)).await;

        // Process delayed jobs
        let moved = tube.process_delayed_jobs().await;
        assert_eq!(moved, 1);

        let (ready, reserved, delayed, buried, total) = tube.get_job_counts().await;
        assert_eq!(delayed, 0);
        assert_eq!(ready, 1);
    }

    #[tokio::test]
    async fn test_reserve_with_timeout() {
        let tube = Tube::new("test".to_string());
        let cancellation_token = CancellationToken::new();

        // Test timeout with no jobs
        let start = Instant::now();
        let result = tube
            .reserve_job_with_timeout(
                create_test_connection_id(),
                Some(Duration::from_millis(100)),
                cancellation_token.clone(),
            )
            .await;
        let _elapsed = start.elapsed();

        assert_eq!(result, None);
    }
}
