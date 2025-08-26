//! Represents the global server state.

use super::job::Job;
use super::tube::Tube;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};

/// Metadata about a client connection
#[derive(Debug, Clone)]
pub struct ConnectionMetadata {
    pub id: u64,
    pub used_tube: String,
    pub watch_list: HashSet<String>,
    pub reserved_jobs: HashSet<u64>,
}

impl ConnectionMetadata {
    pub fn new(id: u64) -> Self {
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
    /// All jobs in the system, indexed by ID.
    jobs: RwLock<HashMap<u64, Arc<Mutex<Job>>>>,
    /// Next job ID to assign.
    next_job_id: Mutex<u64>,
    /// Connection metadata, indexed by connection ID.
    connections: RwLock<HashMap<u64, Arc<Mutex<ConnectionMetadata>>>>,
    /// Next connection ID to assign.
    next_connection_id: Mutex<u64>,
}

impl ServerState {
    pub fn new() -> Self {
        let mut tubes = HashMap::new();
        let default_tube = Arc::new(Tube::new("default".to_string()));
        tubes.insert("default".to_string(), default_tube);

        Self {
            tubes: RwLock::new(tubes),
            jobs: RwLock::new(HashMap::new()),
            next_job_id: Mutex::new(1),
            connections: RwLock::new(HashMap::new()),
            next_connection_id: Mutex::new(1),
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
    pub async fn next_job_id(&self) -> u64 {
        let mut id = self.next_job_id.lock().await;
        let current = *id;
        *id += 1;
        current
    }

    /// Adds a job to the system.
    pub async fn add_job(&self, job: Job) -> u64 {
        let job_id = job.id;
        let jobs = &mut *self.jobs.write().await;
        jobs.insert(job_id, Arc::new(Mutex::new(job)));
        job_id
    }

    /// Gets a job by ID.
    pub async fn get_job(&self, job_id: u64) -> Option<Arc<Mutex<Job>>> {
        let jobs = self.jobs.read().await;
        jobs.get(&job_id).cloned()
    }

    /// Removes a job from the system.
    pub async fn remove_job(&self, job_id: u64) -> bool {
        let mut jobs = self.jobs.write().await;
        jobs.remove(&job_id).is_some()
    }

    /// Generates the next connection ID.
    pub async fn next_connection_id(&self) -> u64 {
        let mut id = self.next_connection_id.lock().await;
        let current = *id;
        *id += 1;
        current
    }

    /// Adds a connection to the system.
    pub async fn add_connection(&self, connection_id: u64) {
        let metadata = ConnectionMetadata::new(connection_id);
        let connections = &mut *self.connections.write().await;
        connections.insert(connection_id, Arc::new(Mutex::new(metadata)));
    }

    /// Removes a connection from the system.
    pub async fn remove_connection(&self, conn_id: u64) -> bool {
        let mut connections = self.connections.write().await;
        connections.remove(&conn_id).is_some()
    }

    /// Gets the tube currently being used by a connection.
    pub async fn get_connection_used_tube(&self, conn_id: u64) -> Option<String> {
        let connections = self.connections.read().await;
        if let Some(con) = connections.get(&conn_id) {
            let metadata = con.lock().await;
            Some(metadata.used_tube.clone())
        } else {
            None
        }
    }

    /// Sets the tube currently being used by a connection.
    pub async fn set_connection_used_tube(&self, conn_id: u64, tube: String) {
        let mut connections = self.connections.write().await;
        if let Some(connection) = connections.get_mut(&conn_id) {
            let mut connection = connection.lock().await;
            connection.used_tube = tube;
        }
    }
    /// Gets the list of tubes being watched by a connection.
    pub async fn get_connection_watch_list(&self, connection_id: u64) -> Option<HashSet<String>> {
        let connections = self.connections.read().await;
        if let Some(conn_arc) = connections.get(&connection_id) {
            let conn = conn_arc.lock().await;
            Some(conn.watch_list.clone())
        } else {
            None
        }
    }

    /// Adds a tube to a connection's watch list.
    pub async fn watch_tube(&self, connection_id: u64, tube: String) -> u32 {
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
    pub async fn ignore_tube(&self, connection_id: u64, tube: &str) -> u32 {
        let connections = self.connections.read().await;
        if let Some(conn_arc) = connections.get(&connection_id) {
            let mut conn = conn_arc.lock().await;
            conn.ignore_tube(tube)
        } else {
            0
        }
    }

    /// Adds a job to a connection's reserved jobs list.
    pub async fn add_reserved_job(&self, connection_id: u64, job_id: u64) {
        let connections = self.connections.read().await;
        if let Some(conn_arc) = connections.get(&connection_id) {
            let mut conn = conn_arc.lock().await;
            conn.reserved_jobs.insert(job_id);
        }
    }

    /// Removes a job from a connection's reserved jobs list.
    pub async fn remove_reserved_job(&self, connection_id: u64, job_id: u64) -> bool {
        let connections = self.connections.read().await;
        if let Some(conn_arc) = connections.get(&connection_id) {
            let mut conn = conn_arc.lock().await;
            conn.reserved_jobs.remove(&job_id)
        } else {
            false
        }
    }

    /// Gets the list of jobs reserved by a connection.
    pub async fn get_reserved_jobs(&self, connection_id: u64) -> Option<HashSet<u64>> {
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
        let jobs = self.jobs.read().await;
        let connections = self.connections.read().await;

        stats.insert("current-tubes".to_string(), tubes.len().to_string());
        stats.insert("total-jobs".to_string(), jobs.len().to_string());
        stats.insert(
            "current-connections".to_string(),
            connections.len().to_string(),
        );

        // TODO: Add more detailed statistics by aggregating from tubes and jobs
        stats.insert("current-jobs-ready".to_string(), "0".to_string());
        stats.insert("current-jobs-reserved".to_string(), "0".to_string());
        stats.insert("current-jobs-delayed".to_string(), "0".to_string());
        stats.insert("current-jobs-buried".to_string(), "0".to_string());

        stats
    }

    /// Adds a tube to a connection's watch list and returns the new count.
    pub async fn add_connection_watch_tube(&self, connection_id: u64, tube: String) -> u32 {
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
        connection_id: u64,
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
}

impl Default for ServerState {
    fn default() -> Self {
        Self::new()
    }
}
