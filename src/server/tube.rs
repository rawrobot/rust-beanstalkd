
//! Tube (queue) management for beanstalkd protocol with tokio support.

use super::job::{Job, JobState};
use super::ids::JobId;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Notify};
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;

/// Represents a delayed job with its ready time.
#[derive(Debug, Clone, PartialEq)]
pub struct DelayedJob {
    pub id: JobId,
    pub ready_at: Instant,
}

impl DelayedJob {
    pub fn new(id: JobId, delay_seconds: u32) -> Self {
        Self {
            id,
            ready_at: Instant::now() + Duration::from_secs(delay_seconds as u64),
        }
    }

    pub fn is_ready(&self) -> bool {
        Instant::now() >= self.ready_at
    }
}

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
    /// Number of open connections that have issued a
    /// reserve command while watching this tube but not yet received a response.
    pub current_waiting: u32,
    /// Number of open connections that are currently using this tube.
    pub current_using: u32,
    /// Number of times a job has timed out.
    pub cmd_delete: u64,
    /// Number of delete commands for this tube.
    pub cmd_pause_tube: u64,
    /// Cumulative count of pause-tube commands.
    pub pause: u32,
    /// Number of seconds the tube has been paused for.
    pub pause_time_left: u32,
}


/// Internal tube state that needs to be protected by mutex.
#[derive(Debug)]
struct TubeState {
    /// Queue of ready job IDs (FIFO).
    ready: VecDeque<JobId>,
    /// Queue of delayed job IDs (sorted by ready time).
    delayed: VecDeque<DelayedJob>,
    /// Queue of buried job IDs (FIFO).
    buried: VecDeque<JobId>,
    /// Set of reserved job IDs (for quick lookup).
    reserved: HashSet<JobId>,
    /// All jobs in this tube, indexed by ID.
    jobs: HashMap<JobId, Arc<Mutex<Job>>>,
    /// Statistics for this tube.
    stats: TubeStats,
    /// If paused, the time until which the tube is paused.
    paused_until: Option<Instant>,
}

/// Represents a tube (queue) in the beanstalkd system with tokio support.
#[derive(Debug, Clone)]
pub struct Tube {
    /// Name of the tube.
    pub name: String,
    /// Protected state.
    state: Arc<Mutex<TubeState>>,
    /// Notifier for when new jobs become available.
    pub job_available: Arc<Notify>,
    /// Notifier for when delayed jobs become ready.
    pub delayed_ready: Arc<Notify>,
}

impl Tube {
    /// Creates a new tube with the given name.
    pub fn new(name: String) -> Self {
        Self {
            name,
            state: Arc::new(Mutex::new(TubeState {
                ready: VecDeque::new(),
                delayed: VecDeque::new(),
                buried: VecDeque::new(),
                reserved: HashSet::new(),
                jobs: HashMap::new(),
                stats: TubeStats::default(),
                paused_until: None,
            })),
            job_available: Arc::new(Notify::new()),
            delayed_ready: Arc::new(Notify::new()),
        }
    }

    /// Adds a job to the ready queue.
    pub async fn add_ready_job(&self, job_id: JobId) {
        let mut state = self.state.lock().await;
        state.ready.push_back(job_id);
        state.stats.current_jobs_ready += 1;
        state.stats.total_jobs += 1;
        drop(state);

        // Notify waiting reservers
        self.job_available.notify_one();
    }

    /// Adds a job to the delayed queue.
    pub async fn add_delayed_job(&self, job_id: JobId, delay_seconds: u32) {
        let delayed_job = DelayedJob::new(job_id, delay_seconds);
        let mut state = self.state.lock().await;

        // Insert in sorted order by ready_at time
        let mut inserted = false;
        for (i, existing) in state.delayed.iter().enumerate() {
            if delayed_job.ready_at <= existing.ready_at {
                state.delayed.insert(i, delayed_job.clone());
                inserted = true;
                break;
            }
        }

        if !inserted {
            state.delayed.push_back(delayed_job);
        }

        state.stats.current_jobs_delayed += 1;
        state.stats.total_jobs += 1;
        drop(state);

        // Start background task to move delayed job when ready
        self.schedule_delayed_job_processing().await;
    }

    /// Reserves the next ready job, returning its ID if available.
    pub async fn reserve_job(&self) -> Option<JobId> {
        // Process any ready delayed jobs first
        self.process_delayed_jobs().await;

        let state = self.state.lock().await;

        if self.is_paused_internal(&state).await {
            return None;
        }

        if let Some(job_id) = state.ready.front().copied() {
            drop(state); // Release lock before calling move function
            
            // Use the new movement function
            if self.move_job(job_id, JobState::Reserved, None).await {
                Some(job_id)
            } else {
                None
            }
        } else {
            None
        }
    }

    /// Reserves a job with optional timeout and mandatory cancellation support
    pub async fn reserve_job_with_timeout(
        &self,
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
            if let Some(job_id) = self.reserve_job().await {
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
                        _ = sleep_until(deadline) => return None,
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

    /// Releases a reserved job back to the ready queue.
    pub async fn release_job(&self, job_id: JobId, delay_seconds: u32) -> bool {
        // First check if the job is actually reserved
        if self.get_job_state(job_id).await != Some(JobState::Reserved) {
            return false;
        }

        // Use the universal move function
        if delay_seconds > 0 {
            self.move_job(job_id, JobState::Delayed, Some(delay_seconds)).await
        } else {
            self.move_job(job_id, JobState::Ready, None).await
        }
    }

    /// Deletes a job from any queue it's in.
    pub async fn delete_job(&self, job_id: JobId) -> bool {
        let mut state = self.state.lock().await;

        // Check ready queue
        if let Some(pos) = state.ready.iter().position(|&id| id == job_id) {
            state.ready.remove(pos);
            state.stats.current_jobs_ready -= 1;
            state.stats.cmd_delete += 1;
            return true;
        }

        // Check delayed queue
        if let Some(pos) = state.delayed.iter().position(|job| job.id == job_id) {
            state.delayed.remove(pos);
            state.stats.current_jobs_delayed -= 1;
            state.stats.cmd_delete += 1;
            return true;
        }

        // Check buried queue
        if let Some(pos) = state.buried.iter().position(|&id| id == job_id) {
            state.buried.remove(pos);
            state.stats.current_jobs_buried -= 1;
            state.stats.cmd_delete += 1;
            return true;
        }

        // Check reserved set
        if state.reserved.remove(&job_id) {
            state.stats.current_jobs_reserved -= 1;
            state.stats.cmd_delete += 1;
            return true;
        }

        false
    }

    /// Buries a reserved job.
    pub async fn bury_job(&self, job_id: JobId) -> bool {
        // First check if the job is actually reserved
        if self.get_job_state(job_id).await != Some(JobState::Reserved) {
            return false;
        }

        self.move_job(job_id, JobState::Buried, None).await
    }

    /// Kicks buried jobs back to the ready queue.
    pub async fn kick_jobs(&self, bound: u32) -> u32 {
        let mut state = self.state.lock().await;
        let mut kicked = 0;

        while kicked < bound && !state.buried.is_empty() {
            if let Some(job_id) = state.buried.pop_front() {
                state.ready.push_back(job_id);
                state.stats.current_jobs_buried -= 1;
                state.stats.current_jobs_ready += 1;
                kicked += 1;
            }
        }

        if kicked > 0 {
            drop(state);
            self.job_available.notify_waiters();
        }

        kicked
    }

    /// Pauses the tube for the specified number of seconds.
    pub async fn pause(&self, delay_seconds: u32) {
        let mut state = self.state.lock().await;
        state.paused_until = Some(Instant::now() + Duration::from_secs(delay_seconds as u64));
        state.stats.cmd_pause_tube += 1;
        state.stats.pause = delay_seconds;
    }

    /// Checks if the tube is currently paused.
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

    /// Schedules background processing of delayed jobs.
    async fn schedule_delayed_job_processing(&self) {
        // This would typically spawn a background task to handle delayed job expiration
        // For now, we'll just notify that delayed jobs might be ready
        self.delayed_ready.notify_one();
    }

    /// Processes delayed jobs that are ready to become ready.
    pub async fn process_delayed_jobs(&self) -> u32 {
        let mut state = self.state.lock().await;
        let mut moved = 0;

        while let Some(delayed_job) = state.delayed.front() {
            if delayed_job.is_ready() {
                let job = state.delayed.pop_front().unwrap();
                state.ready.push_back(job.id);
                state.stats.current_jobs_delayed -= 1;
                state.stats.current_jobs_ready += 1;
                moved += 1;
            } else {
                break; // Jobs are sorted by ready time, so we can stop here
            }
        }

        if moved > 0 {
            drop(state);
            self.job_available.notify_waiters();
        }

        moved
    }

    /// Increments the watching count for this tube.
    pub async fn add_watcher(&self) {
        let mut state = self.state.lock().await;
        state.stats.current_watching += 1;
    }

    /// Decrements the watching count for this tube.
    pub async fn remove_watcher(&self) {
        let mut state = self.state.lock().await;
        if state.stats.current_watching > 0 {
            state.stats.current_watching -= 1;
        }
    }

    /// Increments the using count for this tube.
    pub async fn add_user(&self) {
        let mut state = self.state.lock().await;
        state.stats.current_using += 1;
    }

    /// Decrements the using count for this tube.
    pub async fn remove_user(&self) {
        let mut state = self.state.lock().await;
        if state.stats.current_using > 0 {
            state.stats.current_using -= 1;
        }
    }

    /// Returns the total number of jobs currently in this tube.
    pub async fn total_current_jobs(&self) -> u32 {
        let state = self.state.lock().await;
        state.stats.current_jobs_ready
            + state.stats.current_jobs_delayed
            + state.stats.current_jobs_reserved
            + state.stats.current_jobs_buried
    }

    /// Returns individual job counts for ready, reserved, delayed, and buried jobs.
    pub async fn get_job_counts(&self) -> (u32, u32, u32, u32, u64) {
        let state = self.state.lock().await;
        (
            state.stats.current_jobs_ready,
            state.stats.current_jobs_reserved,
            state.stats.current_jobs_delayed,
            state.stats.current_jobs_buried,
            state.stats.total_jobs, // ✅ Add total_jobs
        )
    }

    /// Generates YAML statistics for this tube.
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

    /// Peek at the next ready job without removing it from the queue.
    pub async fn peek_ready_job(&self) -> Option<JobId> {
        let state = self.state.lock().await;
        state.ready.front().copied()
    }

    /// Peek at the next delayed job without removing it from the queue.
    pub async fn peek_delayed_job(&self) -> Option<JobId> {
        let state = self.state.lock().await;
        state.delayed.front().map(|delayed_job| delayed_job.id)
    }

    /// Peek at the next buried job without removing it from the queue.
    pub async fn peek_buried_job(&self) -> Option<JobId> {
        let state = self.state.lock().await;
        state.buried.front().copied()
    }

    // /// Kick delayed jobs (move them to ready queue).
    // pub async fn kick_delayed_jobs(&self, bound: u32) -> u32 {
    //     let mut state = self.state.lock().await;
    //     let mut kicked = 0;

    //     while kicked < bound && !state.delayed.is_empty() {
    //         if let Some(delayed_job) = state.delayed.pop_front() {
    //             state.ready.push_back(delayed_job.id);
    //             state.stats.current_jobs_delayed -= 1;
    //             state.stats.current_jobs_ready += 1;
    //             kicked += 1;
    //         }
    //     }

    //     if kicked > 0 {
    //         self.job_available.notify_waiters();
    //     }

    //     kicked
    // }

    /// Kick a specific job (move from buried to ready).
    pub async fn kick_job(&self, job_id: JobId) -> bool {
        self.move_job(job_id, JobState::Ready, None).await
    }

    /// Adds a job to this tube and puts it in the appropriate queue
    pub async fn add_job(&self, job: Job, delay_seconds: u32) -> JobId {
        let job_id = job.id;
        let job_arc = Arc::new(Mutex::new(job));

        let mut state = self.state.lock().await;
        state.jobs.insert(job_id, job_arc);

        if delay_seconds > 0 {
            let delayed_job = DelayedJob::new(job_id, delay_seconds);
            // Insert in sorted order...
            state.delayed.push_back(delayed_job);
            state.stats.current_jobs_delayed += 1;
        } else {
            state.ready.push_back(job_id);
            state.stats.current_jobs_ready += 1;
        }

        state.stats.total_jobs += 1;
        drop(state);

        if delay_seconds == 0 {
            self.job_available.notify_one();
        }

        job_id
    }

    /// Gets a job by ID from this tube
    pub async fn get_job(&self, job_id: JobId) -> Option<Arc<Mutex<Job>>> {
        let state = self.state.lock().await;
        state.jobs.get(&job_id).cloned()
    }

    /// Checks if pause has expired and notifies waiters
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

    /// Universal job movement function using enum for target state
    pub async fn move_job(&self, job_id: JobId, target_state: JobState, delay_seconds: Option<u32>) -> bool {
        let mut state = self.state.lock().await;
        
        // Only move if job exists in this tube
        if !state.jobs.contains_key(&job_id) {
            return false;
        }

        // Find and remove job from current state
        let mut found = false;
        let mut current_state = None;

        // Check ready queue
        if let Some(pos) = state.ready.iter().position(|&id| id == job_id) {
            if target_state == JobState::Ready {
                return true; // Already in target state
            }
            state.ready.remove(pos);
            state.stats.current_jobs_ready -= 1;
            current_state = Some(JobState::Ready);
            found = true;
        }
        // Check delayed queue
        else if let Some(pos) = state.delayed.iter().position(|job| job.id == job_id) {
            if target_state == JobState::Delayed {
                return true; // Already in target state
            }
            state.delayed.remove(pos);
            state.stats.current_jobs_delayed -= 1;
            current_state = Some(JobState::Delayed);
            found = true;
        }
        // Check reserved set
        else if state.reserved.remove(&job_id) {
            if target_state == JobState::Reserved {
                state.reserved.insert(job_id); // Put it back
                return true; // Already in target state
            }
            state.stats.current_jobs_reserved -= 1;
            current_state = Some(JobState::Reserved);
            found = true;
        }
        // Check buried queue
        else if let Some(pos) = state.buried.iter().position(|&id| id == job_id) {
            if target_state == JobState::Buried {
                return true; // Already in target state
            }
            state.buried.remove(pos);
            state.stats.current_jobs_buried -= 1;
            current_state = Some(JobState::Buried);
            found = true;
        }

        if !found {
            return false;
        }

        // Add job to target state
        match target_state {
            JobState::Ready => {
                state.ready.push_back(job_id);
                state.stats.current_jobs_ready += 1;
            }
            JobState::Delayed => {
                let delay = delay_seconds.unwrap_or(0);
                let delayed_job = DelayedJob::new(job_id, delay);
                
                // Insert in sorted order by ready_at time
                let mut inserted = false;
                for (i, existing) in state.delayed.iter().enumerate() {
                    if delayed_job.ready_at <= existing.ready_at {
                        state.delayed.insert(i, delayed_job.clone());
                        inserted = true;
                        break;
                    }
                }
                
                if !inserted {
                    state.delayed.push_back(delayed_job);
                }
                
                state.stats.current_jobs_delayed += 1;
            }
            JobState::Reserved => {
                // Only allow moving to reserved from ready state
                if current_state != Some(JobState::Ready) {
                    // Put the job back where it came from
                    match current_state {
                        Some(JobState::Delayed) => {
                            let delayed_job = DelayedJob::new(job_id, 0);
                            state.delayed.push_back(delayed_job);
                            state.stats.current_jobs_delayed += 1;
                        }
                        Some(JobState::Buried) => {
                            state.buried.push_back(job_id);
                            state.stats.current_jobs_buried += 1;
                        }
                        _ => {}
                    }
                    return false;
                }
                state.reserved.insert(job_id);
                state.stats.current_jobs_reserved += 1;
            }
            JobState::Buried => {
                state.buried.push_back(job_id);
                state.stats.current_jobs_buried += 1;
            }
        }

        // Handle notifications and background tasks
        let should_notify_available = target_state == JobState::Ready;
        let should_schedule_delayed = target_state == JobState::Delayed;
        
        drop(state);

        if should_notify_available {
            self.job_available.notify_one();
        }
        
        if should_schedule_delayed {
            self.schedule_delayed_job_processing().await;
        }

        true
    }

       /// Get the current state of a job
    pub async fn get_job_state(&self, job_id: JobId) -> Option<JobState> {
        let state = self.state.lock().await;
        
        if !state.jobs.contains_key(&job_id) {
            return None;
        }

        if state.ready.iter().any(|&id| id == job_id) {
            Some(JobState::Ready)
        } else if state.delayed.iter().any(|job| job.id == job_id) {
            Some(JobState::Delayed)
        } else if state.reserved.contains(&job_id) {
            Some(JobState::Reserved)
        } else if state.buried.iter().any(|&id| id == job_id) {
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
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn test_new_tube() {
        let tube = Tube::new("test-tube".to_string());
        assert_eq!(tube.name, "test-tube");
    }

    #[tokio::test]
    async fn test_add_ready_job() {
        let tube = Tube::new("test".to_string());
        let job_id = JobId::from(123);
        tube.add_ready_job(job_id).await;

        assert_eq!(tube.total_current_jobs().await, 1);
    }

    #[tokio::test]
    async fn test_add_delayed_job() {
        let tube = Tube::new("test".to_string());
        let job_id = JobId::from(456);
        tube.add_delayed_job(job_id, 10).await;

        assert_eq!(tube.total_current_jobs().await, 1);
    }

    #[tokio::test]
    async fn test_reserve_job() {
        let tube = Tube::new("test".to_string());
        let job = Job::new(JobId::from(123),  0, 60, 70, b"test data".to_vec());
        
        // Use add_job instead of add_ready_job
        tube.add_job(job, 0).await;

        let reserved_id = tube.reserve_job().await.unwrap();
        assert_eq!(reserved_id, JobId::from(123));
        assert_eq!(tube.total_current_jobs().await, 1); // Reserved jobs still count as current jobs
    }

    #[tokio::test]
    async fn test_reserve_job_with_timeout() {
        let tube = Tube::new("test".to_string());
        let cancellation_token = CancellationToken::new();

        // Test timeout when no jobs are available
        let result = tube
            .reserve_job_with_timeout(Some(Duration::from_millis(50)), cancellation_token.clone())
            .await;
        assert!(result.is_none());

        // Test successful reservation when job is available
        let job = Job::new(JobId::from(123), 1024, 0, 60, b"test data".to_vec());
        tube.add_job(job, 0).await;
        let result = tube
            .reserve_job_with_timeout(Some(Duration::from_millis(50)), cancellation_token)
            .await;
        assert_eq!(result, Some(JobId::from(123)));
    }

    #[tokio::test]
    async fn test_reserve_job_with_cancellation() {
        let tube = Tube::new("test".to_string());
        let cancellation_token = CancellationToken::new();

        // Start a reserve operation in the background
        let tube_clone = tube.clone();
        let token_clone = cancellation_token.clone();
        let reserve_task = tokio::spawn(async move {
            tube_clone
                .reserve_job_with_timeout(Some(Duration::from_secs(10)), token_clone)
                .await
        });

        // Cancel the operation
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancellation_token.cancel();

        // The reserve should return None due to cancellation
        let result = reserve_task.await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_release_job() {
        let tube = Tube::new("test".to_string());
        let job = Job::new(JobId::from(123), 1024, 0, 60, b"test data".to_vec());
        
        tube.add_job(job, 0).await;
        let reserved_job_id = tube.reserve_job().await.unwrap();

        // Release job back to ready queue
        assert!(tube.release_job(reserved_job_id, 0).await);
        assert_eq!(tube.total_current_jobs().await, 1);
    }

    #[tokio::test]
    async fn test_delete_job() {
        let tube = Tube::new("test".to_string());
        let job = Job::new(JobId::from(123), 1024, 0, 60, b"test data".to_vec());
        
        tube.add_job(job, 0).await;
        assert!(tube.delete_job(JobId::from(123)).await);
        assert_eq!(tube.total_current_jobs().await, 0);
    }

    #[tokio::test]
    async fn test_bury_job() {
        let tube = Tube::new("test".to_string());
        let job = Job::new(JobId::from(123), 1024, 0, 60, b"test data".to_vec());
        
        tube.add_job(job, 0).await;
        let reserved_job_id = tube.reserve_job().await.unwrap();

        assert!(tube.bury_job(reserved_job_id).await);
        assert_eq!(tube.total_current_jobs().await, 1); // Buried jobs still count as current jobs
    }

    #[tokio::test]
    async fn test_pause_and_is_paused() {
        let tube = Tube::new("test".to_string());
        assert!(!tube.is_paused().await);

        tube.pause(10).await;
        assert!(tube.is_paused().await);
    }

    #[tokio::test]
    async fn test_process_delayed_jobs() {
        let tube = Tube::new("test".to_string());
        let job_id = JobId::from(123);
        tube.add_delayed_job(job_id, 0).await; // Should be ready immediately

        let moved = tube.process_delayed_jobs().await;
        assert_eq!(moved, 1);
        assert_eq!(tube.total_current_jobs().await, 1);
    }

    #[tokio::test]
    async fn test_stats_yaml() {
        let tube = Tube::new("test".to_string());
        let yaml = tube.stats_yaml().await;
        assert!(yaml.contains("name: test"));
    }

    #[tokio::test]
    async fn test_kick_jobs() {
        let tube = Tube::new("test".to_string());
        let job = Job::new(JobId::from(123), 1024, 0, 60, b"test data".to_vec());
        
        // Add and reserve a job, then bury it
        tube.add_job(job, 0).await;
        let reserved_job_id = tube.reserve_job().await.unwrap();
        tube.bury_job(reserved_job_id).await;

        // Kick the buried job
        let kicked = tube.kick_jobs(1).await;
        assert_eq!(kicked, 1);
        
        // Job should now be ready again
        let (ready, _, _, buried, _) = tube.get_job_counts().await;
        assert_eq!(ready, 1);
        assert_eq!(buried, 0);
    }

    #[tokio::test]
    async fn test_kick_specific_job() {
        let tube = Tube::new("test".to_string());
        let job = Job::new(JobId::from(123), 1024, 0, 60, b"test data".to_vec());
        
        // Add and reserve a job, then bury it
        tube.add_job(job, 0).await;
        let reserved_job_id = tube.reserve_job().await.unwrap();
        tube.bury_job(reserved_job_id).await;

        // Kick the specific job
        assert!(tube.kick_job(reserved_job_id).await);
        
        // Job should now be ready again
        let (ready, _, _, buried, _) = tube.get_job_counts().await;
        assert_eq!(ready, 1);
        assert_eq!(buried, 0);
    }

    #[tokio::test]
    async fn test_peek_operations() {
        let tube = Tube::new("test".to_string());
        let ready_job = Job::new(JobId::from(123), 1024, 0, 60, b"ready data".to_vec());
        let delayed_job = Job::new(JobId::from(456), 1024, 0, 60, b"delayed data".to_vec());
        
        // Add jobs to different queues
        tube.add_job(ready_job, 0).await;
        tube.add_job(delayed_job, 10).await;
        
        // Reserve and bury a job
        let reserved_job_id = tube.reserve_job().await.unwrap();
        tube.bury_job(reserved_job_id).await;

        // Test peek operations
        assert_eq!(tube.peek_ready_job().await, None); // No ready jobs left
        assert_eq!(tube.peek_delayed_job().await, Some(JobId::from(456)));
        assert_eq!(tube.peek_buried_job().await, Some(reserved_job_id));
    }
}
