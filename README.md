
# Rust Beanstalkd

A Rust implementation of the beanstalkd work queue protocol.

## Features

- Full beanstalkd protocol implementation
- Async/await support with Tokio
- High-performance job queue operations
- Multiple tube support
- Job states: ready, delayed, reserved, buried
- Connection management

## Dependencies

- **tokio** - Async runtime
- **bytes** - Efficient byte buffer management
- **parking_lot** - High-performance synchronization
- **thiserror** - Error handling

# Project Structure

``` bash
src/
├── server/
│   ├── command_handler.rs  # Business logic for commands
│   ├── connection.rs       # Network connection handling
│   ├── job.rs             # Job data structures
│   ├── job_state.rs       # Job state management
│   ├── tube.rs            # Tube (queue) operations
│   └── mod.rs             # Module declarations
├── protocol/              # Protocol implementation
└── lib.rs                # Library root
```