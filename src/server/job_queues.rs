use super::ids::JobId;
use super::queues::{BuriedQueue, DelayedJob, DelayedQueue, ReadyQueue};
use std::time::SystemTime;
use tokio::time::Instant;

/// Combined queue management for all job states in a tube
#[derive(Debug)]
pub struct JobQueues {
    pub ready: ReadyQueue,
    pub delayed: DelayedQueue,
    pub buried: BuriedQueue,
}

impl JobQueues {
    pub fn new() -> Self {
        Self {
            ready: ReadyQueue::new(),
            delayed: DelayedQueue::new(),
            buried: BuriedQueue::new(),
        }
    }

    /// Add a job to the ready queue
    pub fn add_ready(&mut self, job_id: JobId, priority: u32) {
        self.ready.push(job_id, priority, SystemTime::now());
    }

    /// Add a job to the delayed queue
    pub fn add_delayed(&mut self, job_id: JobId, ready_at: Instant) {
        self.delayed.push(job_id, ready_at, 0); // Priority doesn't matter for delayed queue ordering
    }

    /// Add a job to the buried queue
    pub fn add_buried(&mut self, job_id: JobId) {
        self.buried.push(job_id);
    }

    /// Remove a job from any queue (used when we don't know which queue it's in)
    pub fn remove_job(&mut self, job_id: JobId) -> bool {
        if self.ready.remove(job_id) {
            return true;
        }
        if self.delayed.remove(job_id) {
            return true;
        }
        if self.buried.remove(job_id) {
            return true;
        }
        false
    }

    /// Pop the next ready job
    pub fn pop_ready(&mut self) -> Option<JobId> {
        self.ready.pop()
    }

    /// Pop the next buried job
    pub fn pop_buried(&mut self) -> Option<JobId> {
        self.buried.pop()
    }

    /// Peek at the next ready job without removing it
    pub fn peek_ready(&self) -> Option<JobId> {
        self.ready.peek()
    }

    /// Peek at the next delayed job without removing it
    pub fn peek_delayed(&self) -> Option<&DelayedJob> {
        self.delayed.peek()
    }

    /// Peek at the next buried job without removing it
    pub fn peek_buried(&self) -> Option<JobId> {
        self.buried.peek()
    }

    /// Check if a job is in the ready queue
    pub fn contains_ready(&self, job_id: JobId) -> bool {
        self.ready.contains(job_id)
    }

    /// Check if a job is in the delayed queue
    pub fn contains_delayed(&self, job_id: JobId) -> bool {
        self.delayed.contains(job_id)
    }

    /// Check if a job is in the buried queue
    pub fn contains_buried(&self, job_id: JobId) -> bool {
        self.buried.contains(job_id)
    }
}

impl Default for JobQueues {
    fn default() -> Self {
        Self::new()
    }
}
