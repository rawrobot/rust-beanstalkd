use std::env;

mod server;
use server::BeanstalkdServer;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();

    // Default address
    let addr = if args.len() > 1 {
        &args[1]
    } else {
        "127.0.0.1:11300"
    };

    println!("Starting Rust Beanstalkd server...");

    let server = BeanstalkdServer::new();

    // Handle Ctrl+C gracefully
    tokio::select! {
        result = server.run(addr) => {
            if let Err(e) = result {
                eprintln!("Server error: {}", e);
                std::process::exit(1);
            }
        }
        _ = tokio::signal::ctrl_c() => {
            println!("\nShutting down server...");
        }
    }

    Ok(())
}
