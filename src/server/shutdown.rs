use std::collections::HashMap;
use tokio_util::sync::CancellationToken;

pub struct ShutdownManager {
    cancellation_token: CancellationToken,
    tasks: HashMap<String, tokio::task::JoinHandle<()>>,
}

impl ShutdownManager {
    pub fn new() -> Self {
        Self {
            cancellation_token: CancellationToken::new(),
            tasks: HashMap::new(),
        }
    }

    pub fn token(&self) -> CancellationToken {
        self.cancellation_token.clone()
    }

    pub fn add_task(&mut self, name: String, handle: tokio::task::JoinHandle<()>) {
        self.tasks.insert(name, handle);
    }

    pub fn cancel(&self) {
        println!("Initiating graceful shutdown...");
        self.cancellation_token.cancel();
    }

    pub async fn wait_for_shutdown(&mut self) {
        // Wait for all tasks to complete with timeout
        let mut remaining_tasks = std::mem::take(&mut self.tasks);

        for (name, handle) in remaining_tasks.drain() {
            println!("Waiting for task '{}' to shutdown...", name);

            match tokio::time::timeout(std::time::Duration::from_secs(5), handle).await {
                Ok(Ok(())) => {
                    println!("Task '{}' shutdown successfully", name);
                }
                Ok(Err(e)) => {
                    eprintln!("Task '{}' failed during shutdown: {}", name, e);
                }
                Err(_) => {
                    eprintln!("Task '{}' shutdown timed out", name);
                }
            }
        }

        println!("Graceful shutdown completed");
    }

    pub async fn shutdown(&mut self) {
        self.cancel();
        self.wait_for_shutdown().await;
    }
}

impl Drop for ShutdownManager {
    fn drop(&mut self) {
        // Ensure cancellation is triggered even if shutdown wasn't called
        self.cancellation_token.cancel();
    }
}
