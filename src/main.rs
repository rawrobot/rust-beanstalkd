mod server;

use server::BeanstalkdServer;
use std::env;
use log::{info, error};

fn print_help() {
    println!("Rust Beanstalkd Server");
    println!();
    println!("USAGE:");
    println!("    rust-beanstalkd [OPTIONS] [ADDRESS]");
    println!();
    println!("ARGS:");
    println!("    <ADDRESS>    Address to bind to [default: 127.0.0.1:11300]");
    println!();
    println!("OPTIONS:");
    println!("    -h, --help    Print help information");
    println!();
    println!("ENVIRONMENT VARIABLES:");
    println!("    RUST_LOG      Set logging level (error, warn, info, debug, trace)");
    println!();
    println!("EXAMPLES:");
    println!("    rust-beanstalkd");
    println!("    rust-beanstalkd 0.0.0.0:11300");
    println!("    RUST_LOG=debug rust-beanstalkd");
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();

    // Check for help flag
    if args.len() > 1 && (args[1] == "-h" || args[1] == "--help") {
        print_help();
        return Ok(());
    }

    // Initialize the logger
    env_logger::init();

    // Default address
    let addr = if args.len() > 1 {
        &args[1]
    } else {
        "127.0.0.1:11300"
    };

    info!("Starting Rust Beanstalkd server on {}", addr);

    let mut server = BeanstalkdServer::new();

    // Handle Ctrl+C gracefully
    tokio::select! {
        result = server.run(addr) => {
            if let Err(e) = result {
                error!("Server error: {}", e);
                return Err(Box::new(e));
            }
        }
        _ = tokio::signal::ctrl_c() => {
            info!("Received Ctrl+C, shutting down server...");
        }
    }

    info!("Server shutdown complete");
    Ok(())
}

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        error!("Application error: {}", e);
        std::process::exit(1);
    }
}
