use std::env;
use std::fs;
use std::process;
use std::time::Duration;

use parsec::client::fetch_file;
use parsec::manifest::Manifest;
use tokio::time::timeout;

fn print_usage(program: &str) {
    eprintln!("Usage: {program} <manifest_path> <output_path> <peer1> [peer2 ...]");
    eprintln!("  Peers may also be comma-separated (e.g. 127.0.0.1:8001,127.0.0.1:8002).");
}

#[tokio::main]
async fn main() {
    let mut args = env::args();
    let program = args.next().unwrap_or_else(|| "joiner".to_string());
    let rest: Vec<String> = args.collect();

    if rest.iter().any(|a| a == "-h" || a == "--help") {
        print_usage(&program);
        return;
    }

    if rest.len() < 3 {
        print_usage(&program);
        process::exit(1);
    }

    let manifest_path = &rest[0];
    let output_path = &rest[1];
    let peers: Vec<String> = rest[2..]
        .iter()
        .flat_map(|arg| arg.split(','))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    if peers.is_empty() {
        eprintln!("Error: at least one peer address is required.");
        print_usage(&program);
        process::exit(1);
    }

    let manifest_text = match fs::read_to_string(manifest_path) {
        Ok(text) => text,
        Err(error) => {
            eprintln!("Failed to read manifest '{manifest_path}': {error}");
            process::exit(1);
        }
    };

    let manifest = match Manifest::parse(&manifest_text) {
        Ok(m) => m,
        Err(error) => {
            eprintln!("Failed to parse manifest '{manifest_path}': {error:?}");
            process::exit(1);
        }
    };

    let dur:u64=5;

    match timeout(Duration::from_secs(dur), fetch_file(&peers, &manifest, output_path)).await{
        Ok(val)=>{
            match val {
                Ok(())=>println!("File downloaded successfully to '{output_path}'!"),
                Err(error) => {
                    eprintln!("Download failed: {error:?}");
                    process::exit(1);
                }
            }
        }
        Err(_)=>{
            eprintln!("Download failed, TimeOut");
            process::exit(1);
        }
    }

}
