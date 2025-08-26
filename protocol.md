# Beanstalk Protocol Specification


## Overview

The beanstalk protocol is a simple, fast work queue protocol that runs over TCP using ASCII encoding. It's designed for distributed job processing where producers add jobs to queues (called "tubes") and workers consume and process those jobs.

### Key Characteristics

- **ASCII-based**: All commands and responses use ASCII text
- **TCP connection**: Persistent connections for better performance
- **Serial processing**: Commands are processed in order per connection
- **Decimal integers**: All numbers are formatted in decimal and non-negative
- **Simple and fast**: Minimal overhead for high-performance job processing

## Connection Lifecycle

1. **Connect**: Client establishes TCP connection to server
2. **Send commands**: Client sends ASCII commands with optional data
3. **Receive responses**: Server responds in the same order commands were received
4. **Close**: Client can send "quit" command or close connection

> **Performance Tip**: Keep connections open and reuse them. Beanstalkd handles many concurrent connections efficiently.

## Data Types and Naming

### Names
ASCII strings that may contain:
- Letters: `A-Z`, `a-z`
- Numbers: `0-9`
- Special characters: `-`, `+`, `/`, `;`, `.`, `$`, `_`, `(`, `)`

**Restrictions**:
- Cannot begin with hyphen (`-`)
- Must be at least 1 character long
- Maximum 200 bytes for tube names
- Terminated by whitespace

### Data Types
- **Text lines**: Commands and responses
- **Data chunks**: Job bodies and statistics (opaque byte sequences)

## Job Lifecycle

Jobs progress through four possible states during their lifetime:

### States

| State | Description |
|-------|-------------|
| **READY** | Available for workers to reserve |
| **RESERVED** | Currently being processed by a worker |
| **DELAYED** | Waiting for delay period to expire |
| **BURIED** | Temporarily removed from processing |

### State Transitions

```
Simple lifecycle:
   put            reserve               delete
  -----> [READY] ---------> [RESERVED] --------> *deleted*

Complete lifecycle:
   put with delay               release with delay
  ----------------> [DELAYED] <------------.
                        |                   |
                        | (time passes)     |
                        |                   |
   put                  v     reserve       |       delete
  -----------------> [READY] ---------> [RESERVED] --------> *deleted*
                       ^  ^                |  |
                       |   \  release      |  |
                       |    `-------------'   |
                       |                      |
                       | kick                 |
                       |                      |
                       |       bury           |
                    [BURIED] <---------------'
                       |
                       |  delete
                        `--------> *deleted*
```

## Tubes (Queues)

- **Tubes** are named queues that contain jobs
- Each job belongs to exactly one tube for its entire lifecycle
- Tubes are created automatically when first referenced
- Empty tubes with no references are automatically deleted
- Default tube is named `"default"`

### Producer Tube Usage
- Use `use <tube>` command to select which tube to put jobs into
- Jobs go into the currently selected tube (default: "default")

### Consumer Tube Usage
- Use `watch <tube>` to add tubes to watch list
- Use `ignore <tube>` to remove tubes from watch list
- `reserve` commands pull jobs from any watched tube
- Default watch list contains only "default" tube

## Error Responses

All commands may return these error responses:

| Error | Description |
|-------|-------------|
| `OUT_OF_MEMORY` | Server cannot allocate memory for the job |
| `INTERNAL_ERROR` | Server bug (should never happen) |
| `BAD_FORMAT` | Malformed command (wrong syntax, too long, etc.) |
| `UNKNOWN_COMMAND` | Command not recognized by server |

**Error Conditions for BAD_FORMAT**:
- Command line exceeds 224 bytes (including `\r\n`)
- Tube name exceeds 200 bytes
- Non-numeric characters where integers expected
- Wrong number of arguments
- Any other malformed syntax

---

## Producer Commands

### `put` - Add Job to Queue

Inserts a job into the currently used tube.

**Syntax:**
```
put <pri> <delay> <ttr> <bytes>\r\n
<data>\r\n
```

**Parameters:**
- `<pri>`: Priority (0-4,294,967,295, lower = higher priority)
- `<delay>`: Seconds to wait before job becomes ready (0-2³²-1)
- `<ttr>`: Time to run - seconds worker has to process job (min: 1, max: 2³²-1)
- `<bytes>`: Size of job body in bytes (max: 65,536 by default)
- `<data>`: Job body (exactly `<bytes>` bytes)

**Responses:**
- `INSERTED <id>` - Success, job created with given ID
- `BURIED <id>` - Job created but buried due to memory pressure
- `EXPECTED_CRLF` - Job body must end with `\r\n`
- `JOB_TOO_BIG` - Job body exceeds maximum size
- `DRAINING` - Server not accepting new jobs

### `use` - Select Tube for Production

Sets the tube for subsequent `put` commands.

**Syntax:**
```
use <tube>\r\n
```

**Parameters:**
- `<tube>`: Tube name (max 200 bytes, created if doesn't exist)

**Response:**
- `USING <tube>` - Now using specified tube

---

## Worker Commands

### `reserve` - Get Job from Queue

Reserves a job from any watched tube for processing.

**Syntax:**
```
reserve\r\n
reserve-with-timeout <seconds>\r\n
```

**Parameters:**
- `<seconds>`: Maximum time to wait for job (0 = don't wait)

**Responses:**
- `RESERVED <id> <bytes>\r\n<data>\r\n` - Job reserved successfully
- `DEADLINE_SOON` - Current job's TTR is about to expire
- `TIMED_OUT` - No job available within timeout period

**Job Selection Priority:**
1. Lowest priority value first
2. Within same priority: first-in-first-out (FIFO)

### `reserve-job` - Reserve Specific Job

Reserves a specific job by ID.

**Syntax:**
```
reserve-job <id>\r\n
```

**Parameters:**
- `<id>`: Job ID to reserve

**Responses:**
- `RESERVED <id> <bytes>\r\n<data>\r\n` - Job reserved successfully
- `NOT_FOUND` - Job doesn't exist or not available for reservation

### `delete` - Remove Job Permanently

Removes a job from the server completely.

**Syntax:**
```
delete <id>\r\n
```

**Parameters:**
- `<id>`: Job ID to delete

**Responses:**
- `DELETED` - Job successfully deleted
- `NOT_FOUND` - Job doesn't exist or cannot be deleted

### `release` - Return Job to Queue

Returns a reserved job to the ready queue, optionally with new priority and delay.

**Syntax:**
```
release <id> <pri> <delay>\r\n
```

**Parameters:**
- `<id>`: Job ID to release
- `<pri>`: New priority for the job
- `<delay>`: Seconds to wait before job becomes ready

**Responses:**
- `RELEASED` - Job successfully released
- `BURIED` - Job buried due to memory pressure
- `NOT_FOUND` - Job doesn't exist or not reserved by this client

### `bury` - Remove Job from Active Processing

Puts a job into buried state (inactive until kicked).

**Syntax:**
```
bury <id> <pri>\r\n
```

**Parameters:**
- `<id>`: Job ID to bury
- `<pri>`: New priority for the job

**Responses:**
- `BURIED` - Job successfully buried
- `NOT_FOUND` - Job doesn't exist or not reserved by this client

### `touch` - Extend Job TTR

Resets the TTR timer for a reserved job, giving more processing time.

**Syntax:**
```
touch <id>\r\n
```

**Parameters:**
- `<id>`: Job ID to touch (must be reserved by this client)

**Responses:**
- `TOUCHED` - TTR successfully reset
- `NOT_FOUND` - Job doesn't exist or not reserved by this client

### `watch` - Add Tube to Watch List

Adds a tube to the list of tubes this client will reserve jobs from.

**Syntax:**
```
watch <tube>\r\n
```

**Parameters:**
- `<tube>`: Tube name to watch (created if doesn't exist)

**Response:**
- `WATCHING <count>` - Now watching `<count>` tubes total

### `ignore` - Remove Tube from Watch List

Removes a tube from the watch list.

**Syntax:**
```
ignore <tube>\r\n
```

**Parameters:**
- `<tube>`: Tube name to stop watching

**Responses:**
- `WATCHING <count>` - Now watching `<count>` tubes total
- `NOT_IGNORED` - Cannot ignore the only tube in watch list

---

## Inspection Commands

### `peek` Commands - Examine Jobs

Inspect jobs without reserving them.

**Syntax:**
```
peek <id>\r\n              # Peek at specific job
peek-ready\r\n             # Peek at next ready job in current tube
peek-delayed\r\n           # Peek at delayed job with shortest delay
peek-buried\r\n            # Peek at next buried job in current tube
```

**Responses:**
- `FOUND <id> <bytes>\r\n<data>\r\n` - Job found and returned
- `NOT_FOUND` - No job found matching criteria

### `kick` - Move Jobs to Ready State

Moves buried or delayed jobs to ready state.

**Syntax:**
```
kick <bound>\r\n           # Kick up to <bound> jobs
kick-job <id>\r\n          # Kick specific job
```

**Parameters:**
- `<bound>`: Maximum number of jobs to kick
- `<id>`: Specific job ID to kick

**Responses:**
- `KICKED <count>` - Successfully kicked `<count>` jobs
- `KICKED` - Successfully kicked specific job (kick-job)
- `NOT_FOUND` - Job doesn't exist or not kickable (kick-job only)

**Kick Priority:**
1. Buried jobs first
2. Then delayed jobs
3. Only from currently used tube

---

## Statistics Commands

### `stats-job` - Job Statistics

Get detailed statistics about a specific job.

**Syntax:**
```
stats-job <id>\r\n
```

**Response:**
- `OK <bytes>\r\n<data>\r\n` - YAML data with job statistics
- `NOT_FOUND` - Job doesn't exist

**Statistics Include:**
- `id`, `tube`, `state`, `pri`, `age`, `delay`, `ttr`
- `time-left`, `reserves`, `timeouts`, `releases`
- `buries`, `kicks`, `file`

### `stats-tube` - Tube Statistics

Get statistics about a specific tube.

**Syntax:**
```
stats-tube <tube>\r\n
```

**Response:**
- `OK <bytes>\r\n<data>\r\n` - YAML data with tube statistics
- `NOT_FOUND` - Tube doesn't exist

**Statistics Include:**
- Job counts by state (`current-jobs-*`)
- Connection counts (`current-using`, `current-waiting`, `current-watching`)
- Command counts (`cmd-*`)
- Pause information (`pause`, `pause-time-left`)

### `stats` - Server Statistics

Get overall server statistics.

**Syntax:**
```
stats\r\n
```

**Response:**
- `OK <bytes>\r\n<data>\r\n` - YAML data with server statistics

**Statistics Include:**
- Global job counts, command counts, connection counts
- Server info (`pid`, `version`, `uptime`, `hostname`)
- Resource usage (`rusage-utime`, `rusage-stime`)
- Binlog information (if enabled)

---

## Listing Commands

### `list-tubes` - All Tubes

Lists all existing tubes.

**Syntax:**
```
list-tubes\r\n
```

**Response:**
- `OK <bytes>\r\n<data>\r\n` - YAML list of all tube names

### `list-tube-used` - Current Tube

Shows the tube currently being used for `put` commands.

**Syntax:**
```
list-tube-used\r\n
```

**Response:**
- `USING <tube>` - Currently used tube name

### `list-tubes-watched` - Watched Tubes

Lists all tubes in the current watch list.

**Syntax:**
```
list-tubes-watched\r\n
```

**Response:**
- `OK <bytes>\r\n<data>\r\n` - YAML list of watched tube names

---

## Administrative Commands

### `pause-tube` - Pause Job Processing

Temporarily prevents new jobs from being reserved from a tube.

**Syntax:**
```
pause-tube <tube> <delay>\r\n
```

**Parameters:**
- `<tube>`: Tube name to pause
- `<delay>`: Seconds to pause (max: 2³²-1)

**Responses:**
- `PAUSED` - Tube successfully paused
- `NOT_FOUND` - Tube doesn't exist

### `quit` - Close Connection

Cleanly closes the connection.

**Syntax:**
```
quit\r\n
```

**Response:** Connection is closed (no response sent)

---

## Best Practices

### For Producers
- Keep connections open for better performance
- Use appropriate priorities (0 = highest priority)
- Set reasonable TTR values based on expected processing time
- Use delays for jobs that shouldn't run immediately

### For Workers
- Handle `DEADLINE_SOON` by finishing quickly or touching the job
- Always `delete` successfully processed jobs
- Use `release` for temporary failures, `bury` for permanent failures
- Watch multiple tubes if you can process different job types

### For Operations
- Monitor tube statistics to identify bottlenecks
- Use `pause-tube` for maintenance windows
- Kick buried jobs periodically if appropriate
- Monitor server statistics for performance insights

---

## Protocol Examples

### Basic Producer Workflow
```
# Select tube
use my-tube\r\n
USING my-tube\r\n

# Add job
put 1024 0 60 11\r\n
hello world\r\n
INSERTED 1\r\n
```

### Basic Worker Workflow
```
# Watch tube
watch my-tube\r\n
WATCHING 2\r\n

# Get job
reserve\r\n
RESERVED 1 11\r\n
hello world\r\n

# Process job (your application logic here)

# Delete completed job
delete 1\r\n
DELETED\r\n
```

### Error Handling Example
```
# Try to reserve with timeout
reserve-with-timeout 5\r\n
TIMED_OUT\r\n

# Handle the timeout in your application
