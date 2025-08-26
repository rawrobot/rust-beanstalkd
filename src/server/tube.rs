//! Tube (queue) management for beanstalkd protocol with tokio support.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Notify};
use tokio::time::{Instant, sleep_until};

/// Represents a delayed job with its ready time.
#[derive(Debug, Clone, PartialEq)]
pub struct DelayedJob {
    pub id: u64,
    pub ready_at: Instant,
}

impl DelayedJob {
    pub fn new(id: u64, delay_seconds: u32) -> Self {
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
    ready: VecDeque<u64>,
    /// Queue of delayed job IDs (sorted by ready time).
    delayed: VecDeque<DelayedJob>,
    /// Queue of buried job IDs (FIFO).
    buried: VecDeque<u64>,
    /// Set of reserved job IDs (for quick lookup).
    reserved: HashSet<u64>,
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
                stats: TubeStats::default(),
                paused_until: None,
            })),
            job_available: Arc::new(Notify::new()),
            delayed_ready: Arc::new(Notify::new()),
        }
    }

    /// Adds a job to the ready queue.
    pub async fn add_ready_job(&self, job_id: u64) {
        let mut state = self.state.lock().await;
        state.ready.push_back(job_id);
        state.stats.current_jobs_ready += 1;
        state.stats.total_jobs += 1;
        drop(state);

        // Notify waiting reservers
        self.job_available.notify_one();
    }

    /// Adds a job to the delayed queue.
    pub async fn add_delayed_job(&self, job_id: u64, delay_seconds: u32) {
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
    pub async fn reserve_job(&self) -> Option<u64> {
        let mut state = self.state.lock().await;

        if self.is_paused_internal(&state).await {
            return None;
        }

        if let Some(job_id) = state.ready.pop_front() {
            state.reserved.insert(job_id);
            state.stats.current_jobs_ready -= 1;
            state.stats.current_jobs_reserved += 1;
            Some(job_id)
        } else {
            None
        }
    }

    /// Waits for a job to become available and reserves it.
    pub async fn reserve_job_with_timeout(&self, timeout: Option<Duration>) -> Option<u64> {
        let timeout_instant = timeout.map(|d| Instant::now() + d);

        loop {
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

            // Wait for notification or timeout
            match timeout_instant {
                Some(deadline) => {
                    tokio::select! {
                        _ = self.job_available.notified() => continue,
                        _ = sleep_until(deadline) => return None,
                    }
                }
                None => {
                    self.job_available.notified().await;
                    continue;
                }
            }
        }
    }

    /// Releases a reserved job back to the ready queue.
    pub async fn release_job(&self, job_id: u64, delay_seconds: u32) -> bool {
        let mut state = self.state.lock().await;

        if !state.reserved.remove(&job_id) {
            return false;
        }

        state.stats.current_jobs_reserved -= 1;

        if delay_seconds > 0 {
            let delayed_job = DelayedJob::new(job_id, delay_seconds);

            // Insert in sorted order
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
            drop(state);

            self.schedule_delayed_job_processing().await;
        } else {
            state.ready.push_back(job_id);
            state.stats.current_jobs_ready += 1;
            drop(state);

            self.job_available.notify_one();
        }

        true
    }

    /// Deletes a job from any queue it's in.
    pub async fn delete_job(&self, job_id: u64) -> bool {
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
    pub async fn bury_job(&self, job_id: u64) -> bool {
        let mut state = self.state.lock().await;

        if !state.reserved.remove(&job_id) {
            return false;
        }

        state.buried.push_back(job_id);
        state.stats.current_jobs_reserved -= 1;
        state.stats.current_jobs_buried += 1;
        true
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

    /// Updates the pause status and statistics.
    pub async fn update_pause_status(&self) {
        let mut state = self.state.lock().await;
        if let Some(paused_until) = state.paused_until {
            if Instant::now() >= paused_until {
                state.paused_until = None;
                state.stats.pause = 0;
                state.stats.pause_time_left = 0;
            } else {
                // Calculate remaining pause time
                let remaining = paused_until.duration_since(Instant::now());
                state.stats.pause_time_left = remaining.as_secs() as u32;
            }
        }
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
    pub async fn peek_ready_job(&self) -> Option<u64> {
        let state = self.state.lock().await;
        state.ready.front().copied()
    }

    /// Peek at the next delayed job without removing it from the queue.
    pub async fn peek_delayed_job(&self) -> Option<u64> {
        let state = self.state.lock().await;
        state.delayed.front().map(|delayed_job| delayed_job.id)
    }

    /// Peek at the next buried job without removing it from the queue.
    pub async fn peek_buried_job(&self) -> Option<u64> {
        let state = self.state.lock().await;
        state.buried.front().copied()
    }

    /// Kick delayed jobs (move them to ready queue).
    pub async fn kick_delayed_jobs(&self, bound: u32) -> u32 {
        let mut state = self.state.lock().await;
        let mut kicked = 0;

        while kicked < bound && !state.delayed.is_empty() {
            if let Some(delayed_job) = state.delayed.pop_front() {
                state.ready.push_back(delayed_job.id);
                state.stats.current_jobs_delayed -= 1;
                state.stats.current_jobs_ready += 1;
                kicked += 1;
            }
        }

        if kicked > 0 {
            self.job_available.notify_waiters();
        }

        kicked
    }

    /// Kick a specific job (move from buried to ready).
    pub async fn kick_job(&self, job_id: u64) -> bool {
        let mut state = self.state.lock().await;

        // Find and remove from buried queue
        if let Some(pos) = state.buried.iter().position(|&id| id == job_id) {
            state.buried.remove(pos);
            state.ready.push_back(job_id);
            state.stats.current_jobs_buried -= 1;
            state.stats.current_jobs_ready += 1;
            drop(state);
            self.job_available.notify_waiters();
            true
        } else {
            false
        }
    }

    /// Get tube statistics.
    pub async fn stats(&self) -> std::collections::HashMap<String, String> {
        let state = self.state.lock().await;
        let mut stats = std::collections::HashMap::new();

        stats.insert("name".to_string(), self.name.clone());
        stats.insert("current-jobs-urgent".to_string(), "0".to_string());
        stats.insert(
            "current-jobs-ready".to_string(),
            state.stats.current_jobs_ready.to_string(),
        );
        stats.insert(
            "current-jobs-reserved".to_string(),
            state.stats.current_jobs_reserved.to_string(),
        );
        stats.insert(
            "current-jobs-delayed".to_string(),
            state.stats.current_jobs_delayed.to_string(),
        );
        stats.insert(
            "current-jobs-buried".to_string(),
            state.stats.current_jobs_buried.to_string(),
        );
        stats.insert("cmd-delete".to_string(), state.stats.cmd_delete.to_string());
        stats.insert(
            "cmd-pause-tube".to_string(),
            state.stats.cmd_pause_tube.to_string(),
        );
        stats.insert(
            "current-using".to_string(),
            state.stats.current_using.to_string(),
        );
        stats.insert(
            "current-waiting".to_string(),
            state.stats.current_waiting.to_string(),
        );
        stats.insert(
            "current-watching".to_string(),
            state.stats.current_watching.to_string(),
        );
        stats.insert("pause".to_string(), "0".to_string());
        stats.insert("total-jobs".to_string(), state.stats.total_jobs.to_string());

        stats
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

    #[tokio::test]
    async fn test_new_tube() {
        let tube = Tube::new("test-tube".to_string());
        assert_eq!(tube.name, "test-tube");
    }

    #[tokio::test]
    async fn test_add_ready_job() {
        let tube = Tube::new("test".to_string());
        tube.add_ready_job(123).await;

        assert_eq!(tube.total_current_jobs().await, 1);
    }

    #[tokio::test]
    async fn test_add_delayed_job() {
        let tube = Tube::new("test".to_string());
        tube.add_delayed_job(456, 10).await;

        assert_eq!(tube.total_current_jobs().await, 1);
    }

    #[tokio::test]
    async fn test_reserve_job() {
        let tube = Tube::new("test".to_string());
        tube.add_ready_job(123).await;

        let reserved_id = tube.reserve_job().await.unwrap();
        assert_eq!(reserved_id, 123);
        assert_eq!(tube.total_current_jobs().await, 1); // Reserved jobs still count as current jobs
    }

    #[tokio::test]
    async fn test_reserve_job_with_timeout() {
        let tube = Tube::new("test".to_string());

        // Test timeout when no jobs are available
        let result = tube
            .reserve_job_with_timeout(Some(Duration::from_millis(50)))
            .await;
        assert!(result.is_none());

        // Test successful reservation when job is available
        tube.add_ready_job(123).await;
        let result = tube
            .reserve_job_with_timeout(Some(Duration::from_millis(50)))
            .await;
        assert_eq!(result, Some(123));
    }

    #[tokio::test]
    async fn test_release_job() {
        let tube = Tube::new("test".to_string());
        tube.add_ready_job(123).await;
        let job_id = tube.reserve_job().await.unwrap();

        // Release job back to ready queue
        assert!(tube.release_job(job_id, 0).await);
        assert_eq!(tube.total_current_jobs().await, 1);
    }

    #[tokio::test]
    async fn test_delete_job() {
        let tube = Tube::new("test".to_string());
        tube.add_ready_job(123).await;
        assert!(tube.delete_job(123).await);
        assert_eq!(tube.total_current_jobs().await, 0);
    }

    #[tokio::test]
    async fn test_bury_job() {
        let tube = Tube::new("test".to_string());
        tube.add_ready_job(123).await;
        let job_id = tube.reserve_job().await.unwrap();

        assert!(tube.bury_job(job_id).await);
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
        tube.add_delayed_job(123, 0).await; // Should be ready immediately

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
}
