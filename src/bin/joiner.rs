use std::env;
use std::fs;
use std::process;

use parsec::client::{fetch_file_with_config, FetchConfig};
use parsec::manifest::Manifest;

fn print_usage(program: &str) {
    eprintln!("Usage: {program} <manifest_path> <output_path> <peer1> [peer2 ...]");
    eprintln!("  Peers may also be comma-separated (e.g. 127.0.0.1:8001,127.0.0.1:8002).");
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
    let program = args.next().unwrap_or_else(|| "joiner".to_string());
    let rest: Vec<String> = args.collect();

    if rest.iter().any(|a| a == "-h" || a == "--help") {
        print_usage(&program);
        return;
    }

    let mut config = FetchConfig::default();
    let mut positional = Vec::new();
    let mut i = 0;

    while i < rest.len() {
        match rest[i].as_str() {
            "--concurrency" => {
                i += 1;
                config.max_concurrency = rest.get(i)
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_else(|| {
                        tracing::error!("Invalid --concurrency value");
                        process::exit(1);
                    });
            }
            "--retries" => {
                i += 1;
                config.max_retries = rest.get(i)
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_else(|| {
                        tracing::error!("Invalid --retries value");
                        process::exit(1);
                    });
            }
            "--timeout" => {
                i += 1;
                config.timeout_secs = rest.get(i)
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_else(|| {
                        tracing::error!("Invalid --timeout value");
                        process::exit(1);
                    });
            }
            _ => positional.push(rest[i].clone()),
        }
        i += 1;
    }

    if positional.len() < 3 {
        print_usage(&program);
        process::exit(1);
    }

    let manifest_path = &positional[0];
    let output_path = &positional[1];

    let peers: Vec<String> = positional[2..]
        .iter()
        .flat_map(|arg| arg.split(','))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    if peers.is_empty() {
        tracing::error!("At least one peer address is required");
        print_usage(&program);
        process::exit(1);
    }

    tracing::info!(
        peers = peers.len(),
        concurrency = config.max_concurrency,
        retries = config.max_retries,
        timeout_secs = config.timeout_secs,
        "Joiner initialized"
    );

    let manifest_text = match fs::read_to_string(manifest_path) {
        Ok(text) => text,
        Err(error) => {
            tracing::error!(
                path = %manifest_path,
                error = %error,
                "Failed to read manifest"
            );
            process::exit(1);
        }
    };

    let manifest = match Manifest::parse(&manifest_text) {
        Ok(m) => m,
        Err(error) => {
            tracing::error!(
                path = %manifest_path,
                error = ?error,
                "Failed to parse manifest"
            );
            process::exit(1);
        }
    };

    tracing::info!(
        chunks = manifest.chunk_count,
        file_size = manifest.file_size,
        "Manifest loaded"
    );

    tracing::info!(
        output = %output_path,
        "Starting file download"
    );

    match fetch_file_with_config(&peers, &manifest, output_path, &config).await {
        Ok(()) => {
            tracing::info!(
                output = %output_path,
                "File downloaded successfully"
            );
        }
        Err(error) => {
            tracing::error!(
                error = ?error,
                "Download failed"
            );
            process::exit(1);
        }
    }
}