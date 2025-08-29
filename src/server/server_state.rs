//! Represents the global server state.

use super::ids::{ConnectionId, ConnectionIdGenerator, JobId, JobIdGenerator};
use super::job::Job;
use super::tube::Tube;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock};
use tokio_util::sync::CancellationToken;

/// Metadata about a client connection
#[derive(Debug, Clone)]
pub struct ConnectionMetadata {
    pub id: ConnectionId,
    pub used_tube: String,
    pub watch_list: HashSet<String>,
    pub reserved_jobs: HashSet<JobId>,
}

impl ConnectionMetadata {
    pub fn new(id: ConnectionId) -> Self {
        let mut watch_list = HashSet::new();
        watch_list.insert("default".to_string());

        Self {
            id,
            used_tube: "default".to_string(),
            watch_list,
            reserved_jobs: HashSet::new(),
        }
    }

    pub fn watch_tube(&mut self, tube: String) {
        self.watch_list.insert(tube);
    }

    pub fn ignore_tube(&mut self, tube: &str) -> u32 {
        if self.watch_list.len() > 1 {
            self.watch_list.remove(tube);
        }
        self.watch_list.len() as u32
    }
}

/// Global server state shared across all connections.
#[derive(Debug)]
pub struct ServerState {
    /// All tubes in the system, indexed by name.
    tubes: RwLock<HashMap<String, Arc<Tube>>>,
    /// Job ID generator.
    job_id_generator: JobIdGenerator,
    /// Connection metadata, indexed by connection ID.
    connections: RwLock<HashMap<ConnectionId, Arc<Mutex<ConnectionMetadata>>>>,
    /// Connection ID generator.
    connection_id_generator: ConnectionIdGenerator,
}

impl ServerState {
    pub fn new() -> Self {
        let mut tubes = HashMap::new();
        let default_tube = Arc::new(Tube::new("default".to_string()));
        tubes.insert("default".to_string(), default_tube);

        Self {
            tubes: RwLock::new(tubes),
            job_id_generator: JobIdGenerator::new(),
            connections: RwLock::new(HashMap::new()),
            connection_id_generator: ConnectionIdGenerator::new(),
        }
    }

    /// Gets or creates a tube with the given name.
    pub async fn get_or_create_tube(&self, name: &str) -> Arc<Tube> {
        {
            let tubes = self.tubes.read().await;
            if let Some(tube) = tubes.get(name) {
                return tube.clone();
            }
        }

        let mut tubes = self.tubes.write().await;
        // Double-check in case another task created it
        if let Some(tube) = tubes.get(name) {
            tube.clone()
        } else {
            let tube = Arc::new(Tube::new(name.to_string()));
            tubes.insert(name.to_string(), tube.clone());
            tube
        }
    }

    /// Gets a tube by name.
    pub async fn get_tube(&self, name: &str) -> Option<Arc<Tube>> {
        let tubes = self.tubes.read().await;
        tubes.get(name).cloned()
    }

    /// Lists all tube names.
    pub async fn list_tubes(&self) -> Vec<String> {
        let tubes = self.tubes.read().await;
        tubes.keys().cloned().collect()
    }

    /// Generates the next job ID.
    pub fn next_job_id(&self) -> JobId {
        self.job_id_generator.next()
    }

    /// Gets a job by ID.
    pub async fn get_job(&self, job_id: JobId) -> Option<(Arc<Tube>, Arc<Mutex<Job>>)> {
        let tubes = self.tubes.read().await;
        for tube in tubes.values() {
            if let Some(job) = tube.get_job(job_id).await {
                return Some((tube.clone(), job));
            }
        }
        None
    }

    /// Generates the next connection ID.
    pub fn next_connection_id(&self) -> ConnectionId {
        self.connection_id_generator.next()
    }

    /// Adds a connection to the system.
    pub async fn add_connection(&self, connection_id: ConnectionId) {
        let metadata = ConnectionMetadata::new(connection_id);
        let connections = &mut *self.connections.write().await;
        connections.insert(connection_id, Arc::new(Mutex::new(metadata)));
    }

    /// Removes a connection from the system.
    pub async fn remove_connection(&self, conn_id: ConnectionId) -> bool {
        let mut connections = self.connections.write().await;
        connections.remove(&conn_id).is_some()
    }

    /// Gets the tube currently being used by a connection.
    pub async fn get_connection_used_tube(&self, conn_id: ConnectionId) -> Option<String> {
        let connections = self.connections.read().await;
        if let Some(con) = connections.get(&conn_id) {
            let metadata = con.lock().await;
            Some(metadata.used_tube.clone())
        } else {
            None
        }
    }

    /// Sets the tube currently being used by a connection.
    pub async fn set_connection_used_tube(&self, conn_id: ConnectionId, tube: String) {
        let mut connections = self.connections.write().await;
        if let Some(connection) = connections.get_mut(&conn_id) {
            let mut connection = connection.lock().await;
            connection.used_tube = tube;
        }
    }
    /// Gets the list of tubes being watched by a connection.
    pub async fn get_connection_watch_list(
        &self,
        connection_id: ConnectionId,
    ) -> Option<HashSet<String>> {
        let connections = self.connections.read().await;
        if let Some(conn_arc) = connections.get(&connection_id) {
            let conn = conn_arc.lock().await;
            Some(conn.watch_list.clone())
        } else {
            None
        }
    }

    /// Adds a tube to a connection's watch list.
    pub async fn watch_tube(&self, connection_id: ConnectionId, tube: String) -> u32 {
        let connections = self.connections.read().await;
        if let Some(conn_arc) = connections.get(&connection_id) {
            let mut conn = conn_arc.lock().await;
            conn.watch_tube(tube);
            conn.watch_list.len() as u32
        } else {
            0
        }
    }

    /// Removes a tube from a connection's watch list.
    pub async fn ignore_tube(&self, connection_id: ConnectionId, tube: &str) -> u32 {
        let connections = self.connections.read().await;
        if let Some(conn_arc) = connections.get(&connection_id) {
            let mut conn = conn_arc.lock().await;
            conn.ignore_tube(tube)
        } else {
            0
        }
    }

    /// Adds a job to a connection's reserved jobs list.
    pub async fn add_reserved_job(&self, connection_id: ConnectionId, job_id: JobId) {
        let connections = self.connections.read().await;
        if let Some(conn_arc) = connections.get(&connection_id) {
            let mut conn = conn_arc.lock().await;
            conn.reserved_jobs.insert(job_id);
        }
    }

    /// Removes a job from a connection's reserved jobs list.
    pub async fn remove_reserved_job(&self, connection_id: ConnectionId, job_id: JobId) -> bool {
        let connections = self.connections.read().await;
        if let Some(conn_arc) = connections.get(&connection_id) {
            let mut conn = conn_arc.lock().await;
            conn.reserved_jobs.remove(&job_id)
        } else {
            false
        }
    }

    /// Gets the list of jobs reserved by a connection.
    pub async fn get_reserved_jobs(&self, connection_id: ConnectionId) -> Option<HashSet<JobId>> {
        let connections = self.connections.read().await;
        if let Some(conn_arc) = connections.get(&connection_id) {
            let conn = conn_arc.lock().await;
            Some(conn.reserved_jobs.clone())
        } else {
            None
        }
    }

    /// Gets server-wide statistics.
    pub async fn get_server_stats(&self) -> HashMap<String, String> {
        let mut stats = HashMap::new();
        let tubes = self.tubes.read().await;
        let connections = self.connections.read().await;

        stats.insert("current-tubes".to_string(), tubes.len().to_string());
        stats.insert(
            "current-connections".to_string(),
            connections.len().to_string(),
        );

        // ✅ Use actual aggregated statistics
        let mut total_ready = 0u32;
        let mut total_reserved = 0u32;
        let mut total_delayed = 0u32;
        let mut total_buried = 0u32;
        let mut total_jobs = 0u64;

        for tube in tubes.values() {
            let (ready, reserved, delayed, buried, tube_total) = tube.get_job_counts().await;
            total_ready += ready;
            total_reserved += reserved;
            total_delayed += delayed;
            total_buried += buried;
            total_jobs += tube_total;
        }

        stats.insert("current-jobs-ready".to_string(), total_ready.to_string());
        stats.insert(
            "current-jobs-reserved".to_string(),
            total_reserved.to_string(),
        );
        stats.insert(
            "current-jobs-delayed".to_string(),
            total_delayed.to_string(),
        );
        stats.insert("current-jobs-buried".to_string(), total_buried.to_string());
        stats.insert("total-jobs".to_string(), total_jobs.to_string());

        // Alternative: Use total_current_jobs() for validation
        // let computed_total: u32 = tubes.values()
        //     .map(|tube| tube.total_current_jobs().await)
        //     .sum();
        // stats.insert("current-jobs-total".to_string(), computed_total.to_string());

        stats
    }

    /// Adds a tube to a connection's watch list and returns the new count.
    pub async fn add_connection_watch_tube(
        &self,
        connection_id: ConnectionId,
        tube: String,
    ) -> u32 {
        let connections = self.connections.read().await;
        if let Some(conn_arc) = connections.get(&connection_id) {
            let mut conn = conn_arc.lock().await;
            conn.watch_tube(tube);
            conn.watch_list.len() as u32
        } else {
            0
        }
    }

    /// Removes a tube from a connection's watch list and returns the new count.
    /// Returns None if the connection doesn't exist or if the tube couldn't be removed.
    pub async fn remove_connection_watch_tube(
        &self,
        connection_id: ConnectionId,
        tube: &str,
    ) -> Option<u32> {
        let connections = self.connections.read().await;
        if let Some(conn_arc) = connections.get(&connection_id) {
            let mut conn = conn_arc.lock().await;
            let count = conn.ignore_tube(tube);
            Some(count)
        } else {
            None
        }
    }

    /// Gets all tube names in the system.
    pub async fn get_all_tubes(&self) -> Vec<String> {
        let tubes = self.tubes.read().await;
        tubes.keys().cloned().collect()
    }

    /// Generates the next connection ID and adds the connection to the system.
    pub async fn add_new_connection(&self) -> ConnectionId {
        let connection_id = self.next_connection_id();
        self.add_connection(connection_id).await;
        connection_id
    }

    pub fn start_background_processor(
        self: Arc<Self>,
        cancellation_token: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));

            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        // Process all tubes
                        let tubes = self.tubes.read().await;
                        for tube in tubes.values() {
                            tube.process_delayed_jobs().await;
                            tube.check_pause_expiration().await;
                        }
                    }
                    _ = cancellation_token.cancelled() => {
                        println!("Background processor received cancellation signal");
                        break;
                    }
                }
            }

            println!("Background processor shutting down gracefully");
        })
    }
}

impl Default for ServerState {
    fn default() -> Self {
        Self::new()
    }
}
