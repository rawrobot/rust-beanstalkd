use super::protocol::{Command, Response};
use crate::server::server_state::ServerState;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

/// Handles the business logic for beanstalkd commands
pub struct CommandHandler {
    state: Arc<ServerState>,
    connection_id: u64,
}

impl CommandHandler {
    pub fn new(state: Arc<ServerState>, connection_id: u64) -> Self {
        Self {
            state,
            connection_id,
        }
    }

    /// Process a command and return a response
    pub async fn handle_command(&self, command: Command) -> Response {
        match command {
            Command::Put {
                pri,
                delay,
                ttr,
                bytes,
                data,
            } => self.handle_put(pri, delay, ttr, bytes, data).await,
            Command::Use { tube } => self.handle_use(tube).await,
            Command::Reserve => self.handle_reserve().await,
            Command::ReserveWithTimeout { timeout } => {
                self.handle_reserve_with_timeout(timeout).await
            }
            Command::ReserveJob { id } => self.handle_reserve_job(id).await,
            Command::Delete { id } => self.handle_delete(id).await,
            Command::Release { id, pri, delay } => self.handle_release(id, pri, delay).await,
            Command::Bury { id, pri } => self.handle_bury(id, pri).await,
            Command::Touch { id } => self.handle_touch(id).await,
            Command::Watch { tube } => self.handle_watch(tube).await,
            Command::Ignore { tube } => self.handle_ignore(tube).await,
            Command::Peek { id } => self.handle_peek(id).await,
            Command::PeekReady => self.handle_peek_ready().await,
            Command::PeekDelayed => self.handle_peek_delayed().await,
            Command::PeekBuried => self.handle_peek_buried().await,
            Command::Kick { bound } => self.handle_kick(bound).await,
            Command::KickJob { id } => self.handle_kick_job(id).await,
            Command::StatsJob { id } => self.handle_stats_job(id).await,
            Command::StatsTube { tube } => self.handle_stats_tube(tube).await,
            Command::Stats => self.handle_stats().await,
            Command::ListTubes => self.handle_list_tubes().await,
            Command::ListTubeUsed => self.handle_list_tube_used().await,
            Command::ListTubesWatched => self.handle_list_tubes_watched().await,
            Command::PauseTube { tube, delay } => self.handle_pause_tube(tube, delay).await,
            Command::Quit => Response::Quit,
        }
    }

    async fn handle_put(
        &self,
        pri: u32,
        delay: u32,
        ttr: u32,
        _bytes: usize,
        data: Vec<u8>,
    ) -> Response {
        let job_id = self.state.next_job_id().await;
        let tube_name = self
            .state
            .get_connection_used_tube(self.connection_id)
            .await
            .unwrap_or_else(|| "default".to_string());

        let tube = self.state.get_or_create_tube(&tube_name).await;
        let job = crate::server::job::Job::new(job_id, tube_name, pri, delay, ttr, data);

        self.state.add_job(job).await;

        if delay > 0 {
            tube.add_delayed_job(job_id, delay).await;
        } else {
            tube.add_ready_job(job_id).await;
        }

        Response::Inserted(job_id)
    }

    async fn handle_use(&self, tube: String) -> Response {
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
                let mut set = HashSet::new();
                set.insert("default".to_string());
                set
            });

        // Try to reserve from watched tubes
        for tube_name in &watch_list {
            if let Some(tube) = self.state.get_tube(tube_name).await
                && let Some(job_id) = tube.reserve_job().await
                && let Some(job_arc) = self.state.get_job(job_id).await
            {
                let job = job_arc.lock().await;
                self.state
                    .add_reserved_job(self.connection_id, job_id)
                    .await;
                return Response::Reserved {
                    id: job_id,
                    bytes: job.body.len(),
                    data: job.body.clone(),
                };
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

    async fn handle_reserve_job(&self, id: u64) -> Response {
        if let Some(job_arc) = self.state.get_job(id).await {
            let job = job_arc.lock().await;
            self.state.add_reserved_job(self.connection_id, id).await;
            Response::Reserved {
                id,
                bytes: job.body.len(),
                data: job.body.clone(),
            }
        } else {
            Response::NotFound
        }
    }

    async fn handle_delete(&self, id: u64) -> Response {
        // Check if the job is reserved by this connection
        if let Some(reserved_jobs) = self.state.get_reserved_jobs(self.connection_id).await {
            if !reserved_jobs.contains(&id) {
                return Response::NotFound;
            }
        } else {
            return Response::NotFound;
        }

        // Remove from connection's reserved jobs
        self.state.remove_reserved_job(self.connection_id, id).await;

        // Remove the job from the system
        if self.state.remove_job(id).await {
            Response::Deleted
        } else {
            Response::NotFound
        }
    }

    async fn handle_release(&self, id: u64, pri: u32, delay: u32) -> Response {
        if let Some(job_arc) = self.state.get_job(id).await {
            let mut job = job_arc.lock().await;
            job.priority = pri;
            job.delay = delay;
            let tube_name = job.tube.clone();
            drop(job);

            let tube = self.state.get_or_create_tube(&tube_name).await;

            if delay > 0 {
                tube.add_delayed_job(id, delay).await;
            } else {
                tube.add_ready_job(id).await;
            }

            Response::Released
        } else {
            Response::NotFound
        }
    }

    async fn handle_bury(&self, id: u64, pri: u32) -> Response {
        if let Some(job_arc) = self.state.get_job(id).await {
            let mut job = job_arc.lock().await;
            job.priority = pri;
            let tube_name = job.tube.clone();
            drop(job);

            let tube = self.state.get_or_create_tube(&tube_name).await;
            tube.bury_job(id).await;

            Response::Buried(id)
        } else {
            Response::NotFound
        }
    }

    async fn handle_touch(&self, id: u64) -> Response {
        if let Some(job_arc) = self.state.get_job(id).await {
            let job = job_arc.lock().await;
            if job.delay > 0 {
                Response::Touched
            } else {
                Response::NotFound
            }
        } else {
            Response::NotFound
        }
    }

    async fn handle_watch(&self, tube: String) -> Response {
        let count = self
            .state
            .add_connection_watch_tube(self.connection_id, tube)
            .await;
        Response::Watching(count)
    }

    async fn handle_ignore(&self, tube: String) -> Response {
        match self
            .state
            .remove_connection_watch_tube(self.connection_id, &tube)
            .await
        {
            Some(count) => Response::Watching(count),
            None => Response::NotIgnored,
        }
    }

    async fn handle_peek(&self, id: u64) -> Response {
        if let Some(job_arc) = self.state.get_job(id).await {
            let job = job_arc.lock().await;
            Response::Found {
                id,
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
                && let Some(job_arc) = self.state.get_job(job_id).await
            {
                let job = job_arc.lock().await;
                return Response::Found {
                    id: job_id,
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
                if let Some(job_arc) = self.state.get_job(job_id).await {
                    let job = job_arc.lock().await;
                    return Response::Found {
                        id: job_id,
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
                && let Some(job_arc) = self.state.get_job(job_id).await
            {
                let job = job_arc.lock().await;
                return Response::Found {
                    id: job_id,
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
            Response::Kicked(count)
        } else {
            Response::NotFound
        }
    }

    async fn handle_kick_job(&self, id: u64) -> Response {
        if let Some(job_arc) = self.state.get_job(id).await {
            let job = job_arc.lock().await;
            let tube_name = job.tube.clone();
            drop(job);

            if let Some(tube) = self.state.get_tube(&tube_name).await {
                if tube.kick_job(id).await {
                    Response::Kicked(1)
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

    async fn handle_stats_job(&self, id: u64) -> Response {
        if let Some(job_arc) = self.state.get_job(id).await {
            let job = job_arc.lock().await;
            let stats = HashMap::from([
                ("id".to_string(), id.to_string()),
                ("tube".to_string(), job.tube.clone()),
                ("state".to_string(), "ready".to_string()), // Simplified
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
            let stats = tube.stats().await;
            Self::hash_map_to_yaml_response(&stats)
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
                && let Some(job_id) = tube.reserve_job().await
            {
                if let Some(job_arc) = self.state.get_job(job_id).await {
                    let job = job_arc.lock().await;
                    self.state
                        .add_reserved_job(self.connection_id, job_id)
                        .await;
                    return Some(Response::Reserved {
                        id: job_id,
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

                    if let Some(job_id) = tube.reserve_job_with_timeout(Some(remaining)).await
                        && let Some(job_arc) = self.state.get_job(job_id).await
                    {
                        let job = job_arc.lock().await;
                        self.state
                            .add_reserved_job(self.connection_id, job_id)
                            .await;
                        return Response::Reserved {
                            id: job_id,
                            bytes: job.body.len(),
                            data: job.body.clone(),
                        };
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
