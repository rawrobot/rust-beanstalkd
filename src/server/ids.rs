
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

/// Simple type aliases for different ID types
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct JobId(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConnectionId(u64);

impl JobId {
    pub fn from(id: u64) -> Self {
        Self(id)
    }

    pub fn as_u64(&self) -> u64 {
        self.0
    }
}

impl ConnectionId {
    pub fn from(id: u64) -> Self {
        Self(id)
    }

    pub fn as_u64(&self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for JobId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::fmt::Display for ConnectionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<u64> for JobId {
    fn from(id: u64) -> Self {
        Self(id)
    }
}

impl From<JobId> for u64 {
    fn from(job_id: JobId) -> Self {
        job_id.0
    }
}

impl From<u64> for ConnectionId {
    fn from(id: u64) -> Self {
        Self(id)
    }
}

impl From<ConnectionId> for u64 {
    fn from(conn_id: ConnectionId) -> Self {
        conn_id.0
    }
}

/// Singleton ID generator to ensure unique IDs across all types
#[derive(Debug)]
pub struct GlobalIdGenerator {
    next_id: AtomicU64,
}


impl GlobalIdGenerator {
    fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
        }
    }

    fn next(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Get the singleton instance
    pub fn instance() -> &'static Self {
        static GENERATOR: OnceLock<GlobalIdGenerator> = OnceLock::new();
        GENERATOR.get_or_init(GlobalIdGenerator::new)
    }
}

/// Specific generators that use the singleton
#[derive(Debug)]
pub struct JobIdGenerator;
#[derive(Debug)]
pub struct ConnectionIdGenerator;

impl JobIdGenerator {
    pub fn new() -> Self {
        Self
    }

    pub fn next(&self) -> JobId {
        JobId(GlobalIdGenerator::instance().next())
    }
}

impl ConnectionIdGenerator {
    pub fn new() -> Self {
        Self
    }

    pub fn next(&self) -> ConnectionId {
        ConnectionId(GlobalIdGenerator::instance().next())
    }
}

impl Default for JobIdGenerator {
    fn default() -> Self {
        Self::new()
    }
}

impl Default for ConnectionIdGenerator {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_job_id_creation_and_conversion() {
        let job_id = JobId::from(123);
        assert_eq!(job_id.as_u64(), 123);
        
        // Test conversion to u64
        let as_u64: u64 = job_id.into();
        assert_eq!(as_u64, 123);
        
        // Test creation from u64
        let from_u64: JobId = 456u64.into();
        assert_eq!(from_u64.as_u64(), 456);
    }

    #[test]
    fn test_connection_id_creation_and_conversion() {
        let conn_id = ConnectionId::from(789);
        assert_eq!(conn_id.as_u64(), 789);
        
        // Test conversion to u64
        let as_u64: u64 = conn_id.into();
        assert_eq!(as_u64, 789);
        
        // Test creation from u64
        let from_u64: ConnectionId = 101112u64.into();
        assert_eq!(from_u64.as_u64(), 101112);
    }

    #[test]
    fn test_singleton_generator_uniqueness() {
        let job_gen = JobIdGenerator::new();
        let conn_gen = ConnectionIdGenerator::new();
        
        let job1 = job_gen.next();
        let job2 = job_gen.next();
        let conn1 = conn_gen.next();
        let conn2 = conn_gen.next();
        
        // All IDs should be unique since they come from the same singleton generator
        let ids = vec![job1.as_u64(), job2.as_u64(), conn1.as_u64(), conn2.as_u64()];
        let mut sorted_ids = ids.clone();
        sorted_ids.sort();
        sorted_ids.dedup();
        
        assert_eq!(ids.len(), sorted_ids.len(), "All IDs should be unique");
    }

    #[test]
    fn test_display() {
        let job_id = JobId::from(123);
        let conn_id = ConnectionId::from(456);
        
        assert_eq!(format!("{}", job_id), "123");
        assert_eq!(format!("{}", conn_id), "456");
    }

    #[test]
    fn test_equality_and_ordering() {
        let job1 = JobId::from(1);
        let job2 = JobId::from(2);
        let job1_copy = JobId::from(1);
        
        assert_eq!(job1, job1_copy);
        assert_ne!(job1, job2);
        assert!(job1 < job2);
    }
}
