use super::ids::{ConnectionId, JobId};
use super::job::JobState;
use super::protocol::{Command, Response};
use super::server_state::ServerState;
use log::{debug, info, warn};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Handles the business logic for beanstalkd commands
pub struct CommandHandler {
    state: Arc<ServerState>,
    connection_id: ConnectionId,
    cancellation_token: CancellationToken,
}

impl CommandHandler {
    pub fn new(
        state: Arc<ServerState>,
        connection_id: ConnectionId,
        cancellation_token: CancellationToken,
    ) -> Self {
        Self {
            state,
            connection_id,
            cancellation_token,
        }
    }

    /// Process a command and return a response
    pub async fn handle_command(&self, command: Command) -> Response {
        debug!(
            "Handling command: {:?} for connection {:?}",
            command, self.connection_id
        );

        let response = match command {
            Command::Put {
                pri,
                delay,
                ttr,
                bytes,
                data,
            } => {
                info!(
                    "PUT command: pri={}, delay={}, ttr={}, bytes={}",
                    pri, delay, ttr, bytes
                );
                self.handle_put(pri, delay, ttr, bytes, data).await
            }
            Command::Use { tube } => {
                info!("USE command: switching to tube '{}'", tube);
                self.handle_use(tube).await
            }
            Command::Reserve => {
                debug!("RESERVE command");
                self.handle_reserve().await
            }
            Command::ReserveWithTimeout { timeout } => {
                info!("RESERVE WITH TIMEOUT command: timeout={}s", timeout);
                self.handle_reserve_with_timeout(timeout).await
            }
            Command::ReserveJob { id } => {
                info!("RESERVE JOB command: id={}", id);
                self.handle_reserve_job(JobId::from(id)).await
            }
            Command::Delete { id } => {
                info!("DELETE command: id={}", id);
                self.handle_delete(JobId::from(id)).await
            }
            Command::Release { id, pri, delay } => {
                info!("RELEASE command: id={}, pri={}, delay={}", id, pri, delay);
                self.handle_release(JobId::from(id), pri, delay).await
            }
            Command::Bury { id, pri } => {
                info!("BURRY command: id={}, pri={}", id, pri);
                self.handle_bury(JobId::from(id), pri).await
            }
            Command::Touch { id } => {
                info!("TOUCH command: id={}", id);
                self.handle_touch(JobId::from(id)).await
            }
            Command::Watch { tube } => {
                info!("WATCH command: tube='{}'", tube);
                self.handle_watch(tube).await
            }
            Command::Ignore { tube } => {
                info!("IGNORE command: tube='{}'", tube);
                self.handle_ignore(tube).await
            }
            Command::Peek { id } => {
                info!("PEEK command: id={}", id);
                self.handle_peek(JobId::from(id)).await
            }
            Command::PeekReady => {
                debug!("PEEK READY command");
                self.handle_peek_ready().await
            }
            Command::PeekDelayed => {
                debug!("PEEK DELAYED command");
                self.handle_peek_delayed().await
            }
            Command::PeekBuried => {
                debug!("PEEK BURIED command");
                self.handle_peek_buried().await
            }
            Command::Kick { bound } => {
                info!("KICK command: bound={}", bound);
                self.handle_kick(bound).await
            }
            Command::KickJob { id } => {
                info!("KICK JOB command: id={}", id);
                self.handle_kick_job(JobId::from(id)).await
            }
            Command::StatsJob { id } => {
                info!("STATS JOB command: id={}", id);
                self.handle_stats_job(JobId::from(id)).await
            }
            Command::StatsTube { tube } => {
                info!("STATS TUBE command: tube='{}'", tube);
                self.handle_stats_tube(tube).await
            }
            Command::Stats => {
                debug!("STATS command");
                self.handle_stats().await
            }
            Command::ListTubes => {
                debug!("LIST TUBES command");
                self.handle_list_tubes().await
            }
            Command::ListTubeUsed => {
                debug!("LIST TUBE USED command");
                self.handle_list_tube_used().await
            }
            Command::ListTubesWatched => {
                debug!("LIST TUBES WATCHED command");
                self.handle_list_tubes_watched().await
            }
            Command::PauseTube { tube, delay } => {
                info!("PAUSE TUBE command: tube='{}', delay={}", tube, delay);
                self.handle_pause_tube(tube, delay).await
            }
            Command::Quit => {
                debug!("QUIT command");
                Response::Quit
            }
        };

        debug!("Command response: {:?}", response);
        response
    }

    async fn handle_put(
        &self,
        pri: u32,
        delay: u32,
        ttr: u32,
        _bytes: usize,
        data: Vec<u8>,
    ) -> Response {
        let tube_name = self
            .state
            .get_connection_used_tube(self.connection_id)
            .await
            .unwrap_or_else(|| "default".to_string());

        let tube = self.state.get_or_create_tube(&tube_name).await;
        let job_id = self.state.next_job_id();

        let job = crate::server::job::Job::new(job_id, pri, delay, ttr, data);
        let job_id = tube.add_job(job, delay).await;

        Response::Inserted(job_id.as_u64())
    }

    async fn handle_use(&self, tube: String) -> Response {
        // Get old tube and remove user
        if let Some(old_tube_name) = self
            .state
            .get_connection_used_tube(self.connection_id)
            .await
        {
            if let Some(old_tube) = self.state.get_tube(&old_tube_name).await {
                old_tube.remove_user().await;
            }
        }

        // Set new tube and add user
        let new_tube = self.state.get_or_create_tube(&tube).await;
        new_tube.add_user().await;

        self.state
            .set_connection_used_tube(self.connection_id, tube.clone())
            .await;
        Response::Using(tube)
    }

async fn handle_reserve(&self) -> Response {
    let watch_list = self
        .state
        .get_connection_watch_list(self.connection_id)
        .await
        .unwrap_or_else(|| {
            warn!("No watch list found for connection {}, using default", self.connection_id);
            let mut set = HashSet::new();
            set.insert("default".to_string());
            set
        });

    for tube_name in &watch_list {
        if let Some(tube) = self.state.get_tube(tube_name).await {
            debug!("Tube stats before reserve:\n{}", tube.stats_yaml().await);

            if let Some(job_id) = tube.reserve_job(self.connection_id).await {
                debug!("Reserved job {} from tube {}", job_id, tube_name);
                if let Some((_, job_arc)) = self.state.get_job(job_id).await {
                    let job = job_arc.lock().await;
                    debug!("Reserved job {} from tube {}", job_id, tube_name);

                    self.state.add_reserved_job(self.connection_id, job_id).await;

                    return Response::Reserved {
                        id: job_id.as_u64(),
                        bytes: job.body.len(),
                        data: job.body.clone(), // consider Arc<[u8]>
                    };
                } else {
                    warn!("Reserved job {} not found in global state", job_id);
                }
            }
        }
    }

    Response::TimedOut
}

    async fn handle_reserve_with_timeout(&self, timeout_secs: u32) -> Response {
        let watch_list = self
            .state
            .get_connection_watch_list(self.connection_id)
            .await
            .unwrap_or_else(|| {
                let mut set = HashSet::new();
                set.insert("default".to_string());
                set
            });

        // Try to reserve immediately
        if let Some(response) = self.try_reserve_from_tubes(&watch_list).await {
            return response;
        }

        // Wait with specified timeout
        self.wait_for_job(&watch_list, Duration::from_secs(timeout_secs as u64))
            .await
    }

    async fn handle_reserve_job(&self, id: JobId) -> Response {
        if let Some((tube, job_arc)) = self.state.get_job(id).await {
            if let Some(tube) = self.state.get_tube(&tube.name).await {
                // Let move_job handle the state validation - it will only succeed
                // if the job can be moved to reserved state (i.e., it's currently ready)
                if tube.move_job(id, JobState::Reserved, None).await {
                    let job = job_arc.lock().await;
                    self.state.add_reserved_job(self.connection_id, id).await;
                    Response::Reserved {
                        id: id.as_u64(),
                        bytes: job.body.len(),
                        data: job.body.clone(),
                    }
                } else {
                    Response::NotFound
                }
            } else {
                Response::NotFound
            }
        } else {
            Response::NotFound
        }
    }

    /// Checks if a job is reserved by the current connection
    async fn is_job_reserved_by_connection(&self, job_id: JobId) -> bool {
        if let Some(reserved_jobs) = self.state.get_reserved_jobs(self.connection_id).await {
            reserved_jobs.contains(&job_id)
        } else {
            false
        }
    }

    async fn handle_delete(&self, id: JobId) -> Response {
        // Check if the job is reserved by this connection
        if !self.is_job_reserved_by_connection(id).await {
            return Response::NotFound;
        }

        // Get the job to find which tube it belongs to
        if let Some((tube, _)) = self.state.get_job(id).await {
            // Remove from connection's reserved jobs
            self.state.remove_reserved_job(self.connection_id, id).await;

            // Remove the job from its tube using the tube's delete method
            if let Some(tube) = self.state.get_tube(&tube.name).await {
                if tube.delete_job(id).await {
                    Response::Deleted
                } else {
                    Response::NotFound
                }
            } else {
                Response::NotFound
            }
        } else {
            Response::NotFound
        }
    }

    async fn handle_release(&self, id: JobId, pri: u32, delay: u32) -> Response {
        // Check if the job is reserved by this connection
        if !self.is_job_reserved_by_connection(id).await {
            return Response::NotFound;
        }

        if let Some((tube, job_arc)) = self.state.get_job(id).await {
            // Update job priority and delay
            {
                let mut job = job_arc.lock().await;
                job.priority = pri;
                job.delay = delay;
            }

            // Remove from connection's reserved jobs
            self.state.remove_reserved_job(self.connection_id, id).await;

            // Use the tube's release_job method - much simpler!
            if let Some(tube) = self.state.get_tube(&tube.name).await {
                if tube.release_job(id, delay).await {
                    Response::Released
                } else {
                    Response::NotFound
                }
            } else {
                Response::NotFound
            }
        } else {
            Response::NotFound
        }
    }

    async fn handle_bury(&self, id: JobId, pri: u32) -> Response {
        // Check if the job is reserved by this connection
        if !self.is_job_reserved_by_connection(id).await {
            return Response::NotFound;
        }

        if let Some((tube, job_arc)) = self.state.get_job(id).await {
            // Update job priority
            {
                let mut job = job_arc.lock().await;
                job.priority = pri;
            }

            // Remove from connection's reserved jobs
            self.state.remove_reserved_job(self.connection_id, id).await;

            // Use the tube's move_job method
            if let Some(tube) = self.state.get_tube(&tube.name).await {
                if tube.move_job(id, JobState::Buried, None).await {
                    Response::Buried(id.as_u64())
                } else {
                    Response::NotFound
                }
            } else {
                Response::NotFound
            }
        } else {
            Response::NotFound
        }
    }

    async fn handle_touch(&self, id: JobId) -> Response {
        // Check if the job is reserved by this connection
        if !self.is_job_reserved_by_connection(id).await {
            return Response::NotFound;
        }

        if let Some((tube, _)) = self.state.get_job(id).await {
            if let Some(tube) = self.state.get_tube(&tube.name).await {
                // We still need to check the state here because touch only works on reserved jobs
                // and we need to verify ownership, but we don't need to move the job
                if tube.get_job_state(id).await == Some(JobState::Reserved) {
                    // Touch operation just extends the TTR - for now we'll just return success
                    // In a full implementation, you'd update the job's reserved timestamp
                    Response::Touched
                } else {
                    Response::NotFound
                }
            } else {
                Response::NotFound
            }
        } else {
            Response::NotFound
        }
    }

    async fn handle_watch(&self, tube: String) -> Response {
        let tube_arc = self.state.get_or_create_tube(&tube).await;
        tube_arc.add_watcher().await;

        let count = self
            .state
            .add_connection_watch_tube(self.connection_id, tube)
            .await;
        Response::Watching(count as u64)
    }

    async fn handle_ignore(&self, tube: String) -> Response {
        if let Some(tube_arc) = self.state.get_tube(&tube).await {
            tube_arc.remove_watcher().await;
        }

        match self
            .state
            .remove_connection_watch_tube(self.connection_id, &tube)
            .await
        {
            Some(count) => Response::Watching(count as u64),
            None => Response::NotIgnored,
        }
    }

    async fn handle_peek(&self, id: JobId) -> Response {
        if let Some((_, job_arc)) = self.state.get_job(id).await {
            let job = job_arc.lock().await;
            Response::Found {
                id: id.as_u64(),
                bytes: job.body.len(),
                data: job.body.clone(),
            }
        } else {
            Response::NotFound
        }
    }

    async fn handle_peek_ready(&self) -> Response {
        let watch_list = self
            .state
            .get_connection_watch_list(self.connection_id)
            .await
            .unwrap_or_else(|| {
                let mut set = HashSet::new();
                set.insert("default".to_string());
                set
            });

        for tube_name in &watch_list {
            if let Some(tube) = self.state.get_tube(tube_name).await
                && let Some(job_id) = tube.peek_ready_job().await
                && let Some((_, job_arc)) = self.state.get_job(job_id).await
            {
                let job = job_arc.lock().await;
                return Response::Found {
                    id: job_id.as_u64(),
                    bytes: job.body.len(),
                    data: job.body.clone(),
                };
            }
        }
        Response::NotFound
    }

    async fn handle_peek_delayed(&self) -> Response {
        let watch_list = self
            .state
            .get_connection_watch_list(self.connection_id)
            .await
            .unwrap_or_else(|| {
                let mut set = HashSet::new();
                set.insert("default".to_string());
                set
            });

        for tube_name in &watch_list {
            if let Some(tube) = self.state.get_tube(tube_name).await
                && let Some(job_id) = tube.peek_delayed_job().await
            {
                if let Some((_, job_arc)) = self.state.get_job(job_id).await {
                    let job = job_arc.lock().await;
                    return Response::Found {
                        id: job_id.as_u64(),
                        bytes: job.body.len(),
                        data: job.body.clone(),
                    };
                }
            }
        }
        Response::NotFound
    }

    async fn handle_peek_buried(&self) -> Response {
        let watch_list = self
            .state
            .get_connection_watch_list(self.connection_id)
            .await
            .unwrap_or_else(|| {
                let mut set = HashSet::new();
                set.insert("default".to_string());
                set
            });

        for tube_name in &watch_list {
            if let Some(tube) = self.state.get_tube(tube_name).await
                && let Some(job_id) = tube.peek_buried_job().await
                && let Some((_, job_arc)) = self.state.get_job(job_id).await
            {
                let job = job_arc.lock().await;
                return Response::Found {
                    id: job_id.as_u64(),
                    bytes: job.body.len(),
                    data: job.body.clone(),
                };
            }
        }
        Response::NotFound
    }

    async fn handle_kick(&self, bound: u32) -> Response {
        let tube_name = self
            .state
            .get_connection_used_tube(self.connection_id)
            .await
            .unwrap_or_else(|| "default".to_string());

        if let Some(tube) = self.state.get_tube(&tube_name).await {
            let count = tube.kick_jobs(bound).await;
            Response::Kicked(count as u64)
        } else {
            Response::NotFound
        }
    }

    async fn handle_kick_job(&self, id: JobId) -> Response {
        if let Some((tube, _)) = self.state.get_job(id).await {
            if let Some(tube) = self.state.get_tube(&tube.name).await {
                // Let move_job handle the state validation - it will only succeed
                // if the job is in a kickable state (buried or delayed)
                if tube.move_job(id, JobState::Ready, None).await {
                    Response::Kicked(id.as_u64())
                } else {
                    Response::NotFound
                }
            } else {
                Response::NotFound
            }
        } else {
            Response::NotFound
        }
    }

    async fn handle_stats_job(&self, id: JobId) -> Response {
        if let Some((tube, job_arc)) = self.state.get_job(id).await {
            let job = job_arc.lock().await;

            // Get the actual job state from the tube
            let state_str = if let Some(tube) = self.state.get_tube(&tube.name).await {
                match tube.get_job_state(id).await {
                    Some(JobState::Ready) => "ready",
                    Some(JobState::Delayed) => "delayed",
                    Some(JobState::Reserved) => "reserved",
                    Some(JobState::Buried) => "buried",
                    None => "unknown",
                }
            } else {
                "unknown"
            };

            let stats = HashMap::from([
                ("id".to_string(), id.as_u64().to_string()),
                ("tube".to_string(), tube.name.clone()),
                ("state".to_string(), state_str.to_string()),
                ("pri".to_string(), job.priority.to_string()),
                ("delay".to_string(), job.delay.to_string()),
                ("ttr".to_string(), job.ttr.to_string()),
                ("age".to_string(), "0".to_string()), // Simplified
                ("timeouts".to_string(), "0".to_string()), // Simplified
                ("releases".to_string(), "0".to_string()), // Simplified
                ("buries".to_string(), "0".to_string()), // Simplified
                ("kicks".to_string(), "0".to_string()), // Simplified
            ]);
            Self::hash_map_to_yaml_response(&stats)
        } else {
            Response::NotFound
        }
    }

    async fn handle_stats_tube(&self, tube: String) -> Response {
        if let Some(tube) = self.state.get_tube(&tube).await {
            let yaml = tube.stats_yaml().await;
            Response::Ok {
                bytes: yaml.len(),
                data: yaml.into_bytes(),
            }
        } else {
            Response::NotFound
        }
    }

    async fn handle_stats(&self) -> Response {
        let stats = self.state.get_server_stats().await;
        Self::hash_map_to_yaml_response(&stats)
    }

    async fn handle_list_tubes(&self) -> Response {
        let tubes = self.state.get_all_tubes().await;
        Self::vec_to_yaml_response(&tubes)
    }

    async fn handle_list_tube_used(&self) -> Response {
        let tube = self
            .state
            .get_connection_used_tube(self.connection_id)
            .await
            .unwrap_or_else(|| "default".to_string());
        Response::Using(tube)
    }

    async fn handle_list_tubes_watched(&self) -> Response {
        let watch_list = self
            .state
            .get_connection_watch_list(self.connection_id)
            .await
            .unwrap_or_else(|| {
                let mut set = HashSet::new();
                set.insert("default".to_string());
                set
            });
        Self::hash_set_to_yaml_response(&watch_list)
    }

    async fn handle_pause_tube(&self, tube: String, delay: u32) -> Response {
        if let Some(tube) = self.state.get_tube(&tube).await {
            tube.pause(delay).await;
            Response::Paused
        } else {
            Response::NotFound
        }
    }

    // Helper methods
    async fn try_reserve_from_tubes(&self, watch_list: &HashSet<String>) -> Option<Response> {
        for tube_name in watch_list {
            if let Some(tube) = self.state.get_tube(tube_name).await
                && let Some(job_id) = tube.reserve_job(self.connection_id).await
            {
                if let Some((_, job_arc)) = self.state.get_job(job_id).await {
                    let job = job_arc.lock().await;
                    self.state
                        .add_reserved_job(self.connection_id, job_id)
                        .await;
                    return Some(Response::Reserved {
                        id: job_id.as_u64(),
                        bytes: job.body.len(),
                        data: job.body.clone(),
                    });
                }
            }
        }
        None
    }

    async fn wait_for_job(&self, watch_list: &HashSet<String>, timeout: Duration) -> Response {
        use tokio::time::Instant;

        let deadline = Instant::now() + timeout;

        loop {
            // Check timeout first
            if Instant::now() >= deadline {
                return Response::TimedOut;
            }

            // Try to reserve from watched tubes
            for tube_name in watch_list {
                if let Some(tube) = self.state.get_tube(tube_name).await {
                    // Calculate remaining timeout
                    let remaining = deadline.saturating_duration_since(Instant::now());

                    if let Some(job_id) = tube
                        .reserve_job_with_timeout(
                            self.connection_id,
                            Some(remaining),
                            self.cancellation_token.clone(),
                        )
                        .await
                    {
                        if let Some((_, job_arc)) = self.state.get_job(job_id).await {
                            let job = job_arc.lock().await;
                            self.state
                                .add_reserved_job(self.connection_id, job_id)
                                .await;
                            return Response::Reserved {
                                id: job_id.as_u64(),
                                bytes: job.body.len(),
                                data: job.body.clone(),
                            };
                        }
                    }
                }
            }

            // If we get here, no job was available and we should timeout
            return Response::TimedOut;
        }
    }

    fn hash_map_to_yaml_response(stats: &HashMap<String, String>) -> Response {
        match serde_yaml::to_string(&stats) {
            Err(_) => Response::InternalError,
            Ok(yaml) => Response::Ok {
                bytes: yaml.len(),
                data: yaml.into_bytes(),
            },
        }
    }

    fn hash_set_to_yaml_response(stats: &HashSet<String>) -> Response {
        match serde_yaml::to_string(&stats) {
            Err(_) => Response::InternalError,
            Ok(yaml) => Response::Ok {
                bytes: yaml.len(),
                data: yaml.into_bytes(),
            },
        }
    }
    fn vec_to_yaml_response(stats: &Vec<String>) -> Response {
        match serde_yaml::to_string(&stats) {
            Err(_) => Response::InternalError,
            Ok(yaml) => Response::Ok {
                bytes: yaml.len(),
                data: yaml.into_bytes(),
            },
        }
    }
}
