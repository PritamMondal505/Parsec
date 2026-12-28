
use std::env;
use std::fs;
use tokio::net::TcpListener;
use std::process;

use parsec::manifest::Manifest;
use parsec::server::run_server;

fn print_usage(program: &str) {
    eprintln!("Usage: {program} <port_or_addr> <file_path> <manifest_path>");
    eprintln!("  e.g. {program} 8001 original.txt manifest.txt");
    eprintln!("  or   {program} 127.0.0.1:8001 original.txt manifest.txt");
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"))
        )
        .init();

    let mut args = env::args();
    let program = args.next().unwrap_or_else(|| "peer".to_string());
    let rest: Vec<String> = args.collect();

    if rest.iter().any(|a| a == "-h" || a == "--help") {
        print_usage(&program);
        return;
    }

    if rest.len() != 3 {
        print_usage(&program);
        process::exit(1);
    }

    let address = if rest[0].contains(':') {
        rest[0].clone()
    } else {
        format!("0.0.0.0:{}", rest[0])
    };

    let file_path = &rest[1];
    let manifest_path = &rest[2];

    let file = match fs::read(file_path) {
        Ok(data) => data,
        Err(error) => {
            tracing::error!("Failed to read file '{}': {}", file_path, error);
            process::exit(1);
        }
    };

    let manifest_text = match fs::read_to_string(manifest_path) {
        Ok(text) => text,
        Err(error) => {
            tracing::error!("Failed to read manifest '{}': {}", manifest_path, error);
            process::exit(1);
        }
    };

    let manifest = match Manifest::parse(&manifest_text) {
        Ok(m) => m,
        Err(error) => {
            tracing::error!("Failed to parse manifest '{}': {:?}", manifest_path, error);
            process::exit(1);
        }
    };

    let listener = match TcpListener::bind(&address).await {
        Ok(l) => l,
        Err(error) => {
            tracing::error!("Failed to bind to '{}': {}", address, error);
            process::exit(1);
        }
    };

    if let Ok(local_addr) = listener.local_addr() {
        tracing::info!("Peer listening on {}", local_addr);
    }

    if let Err(error) = run_server(listener, file, manifest).await {
        tracing::error!("Server error: {:?}", error);
        process::exit(1);
    }
}
