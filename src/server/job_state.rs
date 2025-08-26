/// Represents the lifecycle state of a job in the beanstalkd queue.
///
/// A job can be in one of the following states:
/// - Ready:    Available to be reserved by a worker.
/// - Reserved: Reserved by a worker and being processed.
/// - Delayed:  Waiting for a delay to expire before becoming ready.
/// - Buried:   Not available for processing until explicitly kicked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JobState {
    Ready,
    Reserved,
    Delayed,
    Buried,
}

impl std::fmt::Display for JobState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state_str = match self {
            JobState::Ready => "ready",
            JobState::Reserved => "reserved",
            JobState::Delayed => "delayed",
            JobState::Buried => "buried",
        };
        write!(f, "{state_str}")
    }
}
