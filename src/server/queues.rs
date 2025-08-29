//! Queue management system for beanstalkd implementation.
//!
//! This module provides different queue types optimized for specific job states
//! and operations in the beanstalkd protocol.

use super::ids::JobId;
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet, VecDeque};
use tokio::time::Instant;

/// Priority-based ordering for jobs in ready queue
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriorityJob {
    pub job_id: JobId,
    pub priority: u32,
    pub created_at: std::time::SystemTime,
}

impl PriorityJob {
    pub fn new(job_id: JobId, priority: u32, created_at: std::time::SystemTime) -> Self {
        Self {
            job_id,
            priority,
            created_at,
        }
    }
}

impl Ord for PriorityJob {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse the comparison for max-heap to behave like min-heap
        // Lower priority values have higher precedence
        // If priorities are equal, older jobs have higher precedence (FIFO)
        other
            .priority
            .cmp(&self.priority)
            .then_with(|| other.created_at.cmp(&self.created_at))
    }
}

impl PartialOrd for PriorityJob {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Time-based ordering for delayed jobs
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DelayedJob {
    pub job_id: JobId,
    pub ready_at: Instant,
    pub priority: u32,
}

impl DelayedJob {
    pub fn new(job_id: JobId, ready_at: Instant, priority: u32) -> Self {
        Self {
            job_id,
            ready_at,
            priority,
        }
    }

    pub fn is_ready(&self) -> bool {
        Instant::now() >= self.ready_at
    }
}

impl Ord for DelayedJob {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse the comparison for max-heap to behave like min-heap
        // Earlier ready times have higher precedence
        // If ready times are equal, lower priority values have higher precedence
        other
            .ready_at
            .cmp(&self.ready_at)
            .then_with(|| other.priority.cmp(&self.priority))
    }
}

impl PartialOrd for DelayedJob {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Ready queue - priority-based min-heap
#[derive(Debug, Clone)]
pub struct ReadyQueue {
    heap: BinaryHeap<PriorityJob>,
}

impl ReadyQueue {
    pub fn new() -> Self {
        Self {
            heap: BinaryHeap::new(),
        }
    }

    /// Add a job to the ready queue
    pub fn push(&mut self, job_id: JobId, priority: u32, created_at: std::time::SystemTime) {
        self.heap
            .push(PriorityJob::new(job_id, priority, created_at));
    }

    /// Remove and return the highest priority job
    pub fn pop(&mut self) -> Option<JobId> {
        self.heap.pop().map(|pj| pj.job_id)
    }

    /// Peek at the highest priority job without removing it
    pub fn peek(&self) -> Option<JobId> {
        self.heap.peek().map(|pj| pj.job_id)
    }

    /// Remove a specific job from the queue
    pub fn remove(&mut self, job_id: JobId) -> bool {
        let original_len = self.heap.len();
        self.heap.retain(|pj| pj.job_id != job_id);
        self.heap.len() != original_len
    }

    /// Check if the queue contains a specific job
    pub fn contains(&self, job_id: JobId) -> bool {
        self.heap.iter().any(|pj| pj.job_id == job_id)
    }

    /// Get the number of jobs in the queue
    #[cfg(test)]
    fn len(&self) -> usize {
        self.heap.len()
    }

    /// Check if the queue is empty
    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    /// Clear all jobs from the queue
    #[cfg(test)]
    fn clear(&mut self) {
        self.heap.clear();
    }

    /// Get all job IDs in the queue (for debugging/stats)
    #[cfg(test)]
    fn job_ids(&self) -> Vec<JobId> {
        self.heap.iter().map(|pj| pj.job_id).collect()
    }
}

impl Default for ReadyQueue {
    fn default() -> Self {
        Self::new()
    }
}

/// Delayed queue - time-based min-heap
#[derive(Debug, Clone)]
pub struct DelayedQueue {
    heap: BinaryHeap<DelayedJob>,
}

impl DelayedQueue {
    pub fn new() -> Self {
        Self {
            heap: BinaryHeap::new(),
        }
    }

    /// Add a delayed job to the queue
    pub fn push(&mut self, job_id: JobId, ready_at: Instant, priority: u32) {
        self.heap.push(DelayedJob::new(job_id, ready_at, priority));
    }

    /// Peek at the next job to become ready without removing it
    pub fn peek(&self) -> Option<&DelayedJob> {
        self.heap.peek()
    }

    /// Remove a specific job from the delayed queue
    pub fn remove(&mut self, job_id: JobId) -> bool {
        let original_len = self.heap.len();
        self.heap.retain(|dj| dj.job_id != job_id);
        self.heap.len() != original_len
    }

    /// Get all jobs that are ready to be moved to the ready queue
    pub fn pop_ready_jobs(&mut self) -> Vec<DelayedJob> {
        let mut ready_jobs = Vec::new();

        while let Some(delayed_job) = self.heap.peek() {
            if delayed_job.is_ready() {
                ready_jobs.push(self.heap.pop().unwrap());
            } else {
                break; // Jobs are ordered by ready time, so we can stop here
            }
        }

        ready_jobs
    }

    /// Check if the queue contains a specific job
    pub fn contains(&self, job_id: JobId) -> bool {
        self.heap.iter().any(|dj| dj.job_id == job_id)
    }

    /// Get the number of jobs in the queue
    #[cfg(test)]
    fn len(&self) -> usize {
        self.heap.len()
    }

    /// Check if the queue is empty
    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    /// Clear all jobs from the queue
    #[cfg(test)]
    fn clear(&mut self) {
        self.heap.clear();
    }

    /// Get all job IDs in the queue (for debugging/stats)
    #[cfg(test)]
    fn job_ids(&self) -> Vec<JobId> {
        self.heap.iter().map(|dj| dj.job_id).collect()
    }

    /// Get the next ready time (for scheduling purposes)
    #[cfg(test)]
    fn next_ready_time(&self) -> Option<Instant> {
        self.heap.peek().map(|dj| dj.ready_at)
    }
}

impl Default for DelayedQueue {
    fn default() -> Self {
        Self::new()
    }
}

/// Buried queue - FIFO queue for buried jobs
#[derive(Debug, Clone)]
pub struct BuriedQueue {
    queue: VecDeque<JobId>,
}

impl BuriedQueue {
    pub fn new() -> Self {
        Self {
            queue: VecDeque::new(),
        }
    }

    /// Add a job to the buried queue
    pub fn push(&mut self, job_id: JobId) {
        self.queue.push_back(job_id);
    }

    /// Remove and return the oldest buried job
    pub fn pop(&mut self) -> Option<JobId> {
        self.queue.pop_front()
    }

    /// Peek at the oldest buried job without removing it
    pub fn peek(&self) -> Option<JobId> {
        self.queue.front().copied()
    }

    /// Remove a specific job from the buried queue
    pub fn remove(&mut self, job_id: JobId) -> bool {
        if let Some(pos) = self.queue.iter().position(|&id| id == job_id) {
            self.queue.remove(pos);
            true
        } else {
            false
        }
    }

    /// Check if the queue contains a specific job
    pub fn contains(&self, job_id: JobId) -> bool {
        self.queue.contains(&job_id)
    }

    /// Get the number of jobs in the queue
    #[cfg(test)]
    fn len(&self) -> usize {
        self.queue.len()
    }

    /// Check if the queue is empty
    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Clear all jobs from the queue
    #[cfg(test)]
    fn clear(&mut self) {
        self.queue.clear();
    }

    /// Get all job IDs in the queue (for debugging/stats)
    #[cfg(test)]
    fn job_ids(&self) -> Vec<JobId> {
        self.queue.iter().copied().collect()
    }
}

impl Default for BuriedQueue {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, SystemTime};
    use tokio::time::{Duration as TokioDuration, sleep};

    // Helper function to create test job IDs
    fn job_id(id: u64) -> JobId {
        JobId::from(id)
    }

    #[test]
    fn test_priority_job_ordering() {
        let now = SystemTime::now();
        let later = now + Duration::from_secs(1);

        let job1 = PriorityJob::new(job_id(1), 100, now);
        let job2 = PriorityJob::new(job_id(2), 50, now); // Higher priority (lower number)
        let job3 = PriorityJob::new(job_id(3), 100, later); // Same priority, but newer

        // Since we reversed the Ord implementation for BinaryHeap,
        // job2 (higher priority) will be "greater" in direct comparison
        assert!(job2 > job1);
        assert!(job2 > job3);

        // For same priority, older job will be "greater" (higher priority)
        assert!(job1 > job3);
    }

    #[test]
    fn test_delayed_job_ordering() {
        let now = Instant::now();
        let later = now + TokioDuration::from_secs(10);
        let much_later = now + TokioDuration::from_secs(20);

        let job1 = DelayedJob::new(job_id(1), later, 100);
        let job2 = DelayedJob::new(job_id(2), now, 100); // Ready sooner
        let job3 = DelayedJob::new(job_id(3), much_later, 50); // Ready later but higher priority

        // Since we reversed the Ord implementation for BinaryHeap,
        // job2 (ready sooner) will be "greater" in direct comparison
        assert!(job2 > job1);
        assert!(job2 > job3);

        // job1 should be ready before job3
        assert!(job1 > job3);
    }

    #[tokio::test]
    async fn test_delayed_job_is_ready() {
        let now = Instant::now();
        let future = now + TokioDuration::from_millis(50);

        let job = DelayedJob::new(job_id(1), future, 100);

        // Should not be ready initially
        assert!(!job.is_ready());

        // Wait for the delay
        sleep(TokioDuration::from_millis(60)).await;

        // Should be ready now
        assert!(job.is_ready());
    }

    #[test]
    fn test_ready_queue_basic_operations() {
        let mut queue = ReadyQueue::new();
        let now = SystemTime::now();

        assert!(queue.is_empty());
        assert_eq!(queue.len(), 0);
        assert_eq!(queue.peek(), None);
        assert_eq!(queue.pop(), None);

        // Add jobs with different priorities
        queue.push(job_id(1), 100, now);
        queue.push(job_id(2), 50, now); // Higher priority
        queue.push(job_id(3), 200, now); // Lower priority

        assert!(!queue.is_empty());
        assert_eq!(queue.len(), 3);

        // Should return highest priority job first (lowest number)
        assert_eq!(queue.peek(), Some(job_id(2)));
        assert_eq!(queue.pop(), Some(job_id(2)));
        assert_eq!(queue.len(), 2);

        // Next should be job 1
        assert_eq!(queue.pop(), Some(job_id(1)));

        // Finally job 3
        assert_eq!(queue.pop(), Some(job_id(3)));

        assert!(queue.is_empty());
    }

    #[test]
    fn test_ready_queue_fifo_for_same_priority() {
        let mut queue = ReadyQueue::new();
        let now = SystemTime::now();
        let later = now + Duration::from_millis(100);

        // Add jobs with same priority but different creation times
        queue.push(job_id(1), 100, now);
        queue.push(job_id(2), 100, later);

        // Older job should come first
        assert_eq!(queue.pop(), Some(job_id(1)));
        assert_eq!(queue.pop(), Some(job_id(2)));
    }

    #[test]
    fn test_ready_queue_remove_and_contains() {
        let mut queue = ReadyQueue::new();
        let now = SystemTime::now();

        queue.push(job_id(1), 100, now);
        queue.push(job_id(2), 50, now);
        queue.push(job_id(3), 200, now);

        assert!(queue.contains(job_id(2)));
        assert!(!queue.contains(job_id(4)));

        // Remove middle priority job
        assert!(queue.remove(job_id(1)));
        assert!(!queue.contains(job_id(1)));
        assert_eq!(queue.len(), 2);

        // Try to remove non-existent job
        assert!(!queue.remove(job_id(4)));
        assert_eq!(queue.len(), 2);

        // Remaining jobs should still be in correct order
        assert_eq!(queue.pop(), Some(job_id(2))); // Highest priority
        assert_eq!(queue.pop(), Some(job_id(3))); // Lowest priority
    }

    #[test]
    fn test_ready_queue_clear_and_job_ids() {
        let mut queue = ReadyQueue::new();
        let now = SystemTime::now();

        queue.push(job_id(1), 100, now);
        queue.push(job_id(2), 50, now);
        queue.push(job_id(3), 200, now);

        let job_ids = queue.job_ids();
        assert_eq!(job_ids.len(), 3);
        assert!(job_ids.contains(&job_id(1)));
        assert!(job_ids.contains(&job_id(2)));
        assert!(job_ids.contains(&job_id(3)));

        queue.clear();
        assert!(queue.is_empty());
        assert_eq!(queue.job_ids().len(), 0);
    }

    #[tokio::test]
    async fn test_delayed_queue_basic_operations() {
        let mut queue = DelayedQueue::new();
        let now = Instant::now();
        let future1 = now + TokioDuration::from_millis(100);
        let future2 = now + TokioDuration::from_millis(50);

        assert!(queue.is_empty());
        assert_eq!(queue.len(), 0);
        assert!(queue.peek().is_none());

        // Add delayed jobs
        queue.push(job_id(1), future1, 100);
        queue.push(job_id(2), future2, 100); // Ready sooner

        assert_eq!(queue.len(), 2);

        // Should peek at job that's ready soonest
        let peeked = queue.peek().unwrap();
        assert_eq!(peeked.job_id, job_id(2));

        // Test contains
        assert!(queue.contains(job_id(1)));
        assert!(queue.contains(job_id(2)));
        assert!(!queue.contains(job_id(3)));

        // Test job_ids
        let job_ids = queue.job_ids();
        assert_eq!(job_ids.len(), 2);
        assert!(job_ids.contains(&job_id(1)));
        assert!(job_ids.contains(&job_id(2)));

        // Test next_ready_time
        assert_eq!(queue.next_ready_time(), Some(future2));

        // Test clear
        queue.clear();
        assert!(queue.is_empty());
        assert_eq!(queue.len(), 0);
    }

    #[tokio::test]
    async fn test_delayed_queue_pop_ready_jobs() {
        let mut queue = DelayedQueue::new();
        let now = Instant::now();
        let past = now - TokioDuration::from_millis(10);
        let future = now + TokioDuration::from_millis(100);

        // Add jobs - some ready, some not
        queue.push(job_id(1), past, 100); // Ready
        queue.push(job_id(2), now, 100); // Ready
        queue.push(job_id(3), future, 100); // Not ready

        let ready_jobs = queue.pop_ready_jobs();

        // Should get the 2 ready jobs
        assert_eq!(ready_jobs.len(), 2);
        assert_eq!(queue.len(), 1); // One job left

        let ready_ids: Vec<JobId> = ready_jobs.iter().map(|dj| dj.job_id).collect();
        assert!(ready_ids.contains(&job_id(1)));
        assert!(ready_ids.contains(&job_id(2)));

        // The future job should still be in the queue
        assert!(queue.contains(job_id(3)));
    }

    #[test]
    fn test_delayed_queue_remove_and_contains() {
        let mut queue = DelayedQueue::new();
        let now = Instant::now();
        let future = now + TokioDuration::from_secs(10);

        queue.push(job_id(1), future, 100);
        queue.push(job_id(2), future, 50);

        assert!(queue.contains(job_id(1)));
        assert!(!queue.contains(job_id(3)));

        assert!(queue.remove(job_id(1)));
        assert!(!queue.contains(job_id(1)));
        assert_eq!(queue.len(), 1);

        assert!(!queue.remove(job_id(3))); // Non-existent
        assert_eq!(queue.len(), 1);
    }

    #[test]
    fn test_delayed_queue_next_ready_time() {
        let mut queue = DelayedQueue::new();
        let now = Instant::now();
        let future1 = now + TokioDuration::from_secs(10);
        let future2 = now + TokioDuration::from_secs(5);

        assert!(queue.next_ready_time().is_none());

        queue.push(job_id(1), future1, 100);
        queue.push(job_id(2), future2, 100); // Ready sooner

        let next_time = queue.next_ready_time().unwrap();
        assert_eq!(next_time, future2); // Should be the sooner time
    }

    #[test]
    fn test_buried_queue_basic_operations() {
        let mut queue = BuriedQueue::new();

        assert!(queue.is_empty());
        assert_eq!(queue.len(), 0);
        assert_eq!(queue.peek(), None);
        assert_eq!(queue.pop(), None);

        // Add jobs (FIFO order)
        queue.push(job_id(1));
        queue.push(job_id(2));
        queue.push(job_id(3));

        assert!(!queue.is_empty());
        assert_eq!(queue.len(), 3);

        // Should return jobs in FIFO order
        assert_eq!(queue.peek(), Some(job_id(1)));
        assert_eq!(queue.pop(), Some(job_id(1)));
        assert_eq!(queue.len(), 2);

        assert_eq!(queue.pop(), Some(job_id(2)));
        assert_eq!(queue.pop(), Some(job_id(3)));

        assert!(queue.is_empty());
    }

    #[test]
    fn test_buried_queue_remove_and_contains() {
        let mut queue = BuriedQueue::new();

        queue.push(job_id(1));
        queue.push(job_id(2));
        queue.push(job_id(3));

        assert!(queue.contains(job_id(2)));
        assert!(!queue.contains(job_id(4)));
        assert!(queue.remove(job_id(2)));
        assert!(!queue.contains(job_id(2)));
        assert_eq!(queue.len(), 2);
        assert!(!queue.remove(job_id(4)));
        assert_eq!(queue.len(), 2);
    }

    #[test]
    fn test_buried_queue_missing_methods() {
        let mut queue = BuriedQueue::new();

        // Test len and is_empty
        assert!(queue.is_empty());
        assert_eq!(queue.len(), 0);

        queue.push(job_id(1));
        queue.push(job_id(2));

        assert!(!queue.is_empty());
        assert_eq!(queue.len(), 2);

        // Test job_ids
        let job_ids = queue.job_ids();
        assert_eq!(job_ids.len(), 2);
        assert!(job_ids.contains(&job_id(1)));
        assert!(job_ids.contains(&job_id(2)));

        // Test clear
        queue.clear();
        assert!(queue.is_empty());
        assert_eq!(queue.len(), 0);
    }
}
