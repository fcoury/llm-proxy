use clap::Parser;
use std::io::Write;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(long, default_value_t = 8080)]
    listen_port: u16,

    #[arg(long, short, default_value_t = 3)]
    num_backends: usize,

    #[arg(long)]
    primary_backend_index: Option<usize>,
}

#[derive(Clone, Debug)]
struct Backend {
    id: usize,
    address: SocketAddr,
}

struct AppState {
    backends: Arc<Vec<Backend>>,
    primary_index: Option<usize>,
    next_round_robin: AtomicUsize,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    println!("🚀 Starting Rust TCP Proxy System...");

    // Spawn backend servers synchronously on random ports
    let backends = spawn_backend_servers(args.num_backends)?;

    println!("\n✅ {} Backends spawned successfully:", backends.len());
    for b in &backends {
        println!("   [Backend #{}] Listening on {}", b.id, b.address);
    }

    let state = Arc::new(AppState {
        backends: Arc::new(backends),
        primary_index: args.primary_backend_index,
        next_round_robin: AtomicUsize::new(0),
    });

    // Start the proxy listener on tokio async TCP
    let proxy_addr = SocketAddr::from(([127, 0, 0, 1], args.listen_port));
    let listener = TcpListener::bind(proxy_addr).await?;

    println!("\n🛡️  Proxy Server listening on {}", proxy_addr);
    println!("   Press Ctrl+C to stop.");

    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    if let Err(e) = handle_client_connection(stream, &state).await {
                        eprintln!("Error handling client {}: {}", addr, e);
                    }
                });
            }
            Err(e) => {
                eprintln!("Failed to accept connection: {:?}", e);
            }
        }
    }
}

/// Spawn backend servers synchronously on random ports. Each handles one request per startup.
fn spawn_backend_servers(count: usize) -> anyhow::Result<Vec<Backend>> {
    let mut backends = Vec::new();

    for i in 0..count {
        // Use std TcpListener to bind port 0 (random available port)
        let listener = StdTcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;

        backends.push(Backend {
            id: i,
            address: addr,
        });

        // Spawn backend task that accepts one connection and responds
        let backend_id = i;
        std::thread::spawn(move || {
            println!("  [Backend #{}] started on {}", backend_id, addr);
            if let Ok((mut stream, _)) = listener.accept() {
                let response_body = format!("Response from Backend #{} (ID: {})", backend_id, addr);
                let http_response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response_body.len(),
                    response_body
                );

                if let Err(e) = stream.write_all(http_response.as_bytes()) {
                    eprintln!("Backend #{} failed to write response: {}", backend_id, e);
                }
            }
        });
    }

    Ok(backends)
}

async fn handle_client_connection(mut stream: TcpStream, state: &AppState) -> anyhow::Result<()> {
    let remote_addr = stream.peer_addr()?;
    println!("[Proxy] New connection from {}", remote_addr);

    // Select backend
    let selected_backend = select_backend(state)?;

    match TcpStream::connect(selected_backend.address).await {
        Ok(backend_stream) => {
            println!(
                "[Proxy] Connected to {} via {}",
                remote_addr, selected_backend.address
            );

            let (mut rx_client, mut tx_client) = stream.into_split();
            let (mut rx_backend, mut tx_backend) = backend_stream.into_split();

            tokio::select! {
                result = tokio::io::copy(&mut rx_client, &mut tx_backend) => {
                    println!("Client -> Backend closed. Bytes: {}", result?);
                }
                result = tokio::io::copy(&mut rx_backend, &mut tx_client) => {
                    println!("Backend -> Client closed. Bytes: {}", result?);
                }
            }
        }
        Err(e) => {
            eprintln!(
                "[Proxy] Failed to connect backend {}: {}",
                selected_backend.address, e
            );
            let _ = stream
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\n")
                .await;
        }
    }

    Ok(())
}

fn select_backend(state: &AppState) -> anyhow::Result<Backend> {
    if let Some(idx) = state.primary_index {
        if idx < state.backends.len() {
            return Ok(state.backends[idx].clone());
        } else {
            return Err(anyhow::anyhow!(
                "Primary backend index {} out of range",
                idx
            ));
        }
    }

    let current = state.next_round_robin.fetch_add(1, Ordering::SeqCst);
    let selected_idx = current % state.backends.len();
    Ok(state.backends[selected_idx].clone())
}
