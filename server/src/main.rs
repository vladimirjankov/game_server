mod frame_buffer;
mod state;
mod tcp_handler;
mod udp_handler;

use std::sync::Arc;

use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::RwLock;

use state::ServerState;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let tcp_addr = "0.0.0.0:7777";
    let udp_addr = "0.0.0.0:7778";

    let state = Arc::new(RwLock::new(ServerState::new()));

    let tcp_listener = TcpListener::bind(tcp_addr).await?;
    let udp_socket = Arc::new(UdpSocket::bind(udp_addr).await?);

    println!("[server] TCP listening on {tcp_addr}");
    println!("[server] UDP listening on {udp_addr}");

    // Drive the UDP relay loop on a background task.
    tokio::spawn(udp_handler::run_udp_handler(udp_socket, state.clone()));

    // Accept TCP connections.
    loop {
        let (stream, peer) = tcp_listener.accept().await?;
        println!("[tcp] connection from {peer}");
        tokio::spawn(tcp_handler::handle_tcp_connection(stream, state.clone()));
    }
}
