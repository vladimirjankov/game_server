use std::net::SocketAddr;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::{mpsc, Mutex};

use protocol::{
    encode_framed, encode_hello, CreateGameResult, FindGamesResult, JoinGameResult, PacketType,
    RetransmitRequest, RetransmitResponse, StateUpdateHeader, Welcome,
};

use crate::gap_detector::GapDetector;

/// A queued packet received from another player (raw UDP bytes) or a server
/// notification (PlayerJoined, PlayerLeft, GameStarted).
pub type IncomingPacket = Vec<u8>;

/// Internal client state owned by the background async runtime.
pub struct Client {
    pub player_id: u32,
    /// Runtime must be kept alive for background tasks to run.
    _runtime: tokio::runtime::Runtime,
    /// Send serialised UDP packets to the network task.
    pub outgoing_tx: mpsc::Sender<Vec<u8>>,
    /// Send framed TCP command packets (game management) to the network task.
    pub tcp_cmd_tx: mpsc::Sender<Vec<u8>>,
    /// Receive incoming packets (UDP state updates + server notifications).
    pub incoming_rx: Mutex<mpsc::Receiver<IncomingPacket>>,
    /// Receive CreateGame responses from server.
    pub create_game_result_rx: Mutex<mpsc::Receiver<CreateGameResult>>,
    /// Receive FindGames responses from server.
    pub find_games_result_rx: Mutex<mpsc::Receiver<FindGamesResult>>,
    /// Receive JoinGame responses from server.
    pub join_game_result_rx: Mutex<mpsc::Receiver<JoinGameResult>>,
}

impl Client {
    /// Connect to the server synchronously. Returns `Err` on failure.
    pub fn connect(server_host: &str, tcp_port: u16, udp_port: u16) -> Result<Self, String> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;

        let channels = rt.block_on(connect_async(server_host, tcp_port, udp_port))?;

        Ok(Self {
            player_id: channels.player_id,
            _runtime: rt,
            outgoing_tx: channels.outgoing_tx,
            tcp_cmd_tx: channels.tcp_cmd_tx,
            incoming_rx: Mutex::new(channels.incoming_rx),
            create_game_result_rx: Mutex::new(channels.create_game_result_rx),
            find_games_result_rx: Mutex::new(channels.find_games_result_rx),
            join_game_result_rx: Mutex::new(channels.join_game_result_rx),
        })
    }

    /// Try to receive the next incoming packet without blocking.
    /// Returns `None` if the queue is empty.
    pub fn try_recv(&self) -> Option<IncomingPacket> {
        self.incoming_rx.blocking_lock().try_recv().ok()
    }

    /// Block until a CreateGameResult response is received.
    pub fn recv_create_game_result(&self) -> Option<CreateGameResult> {
        self.create_game_result_rx.blocking_lock().blocking_recv()
    }

    /// Block until a FindGamesResult response is received.
    pub fn recv_find_games_result(&self) -> Option<FindGamesResult> {
        self.find_games_result_rx.blocking_lock().blocking_recv()
    }

    /// Block until a JoinGameResult response is received.
    pub fn recv_join_game_result(&self) -> Option<JoinGameResult> {
        self.join_game_result_rx.blocking_lock().blocking_recv()
    }

    /// Send a framed TCP command to the server.
    pub fn send_tcp_cmd(&self, framed: Vec<u8>) -> bool {
        self.tcp_cmd_tx.blocking_send(framed).is_ok()
    }
}

// ---------------------------------------------------------------------------
// Channels bundle returned from the async connect
// ---------------------------------------------------------------------------

struct ConnectChannels {
    player_id: u32,
    outgoing_tx: mpsc::Sender<Vec<u8>>,
    tcp_cmd_tx: mpsc::Sender<Vec<u8>>,
    incoming_rx: mpsc::Receiver<IncomingPacket>,
    create_game_result_rx: mpsc::Receiver<CreateGameResult>,
    find_games_result_rx: mpsc::Receiver<FindGamesResult>,
    join_game_result_rx: mpsc::Receiver<JoinGameResult>,
}

// ---------------------------------------------------------------------------
// Async connect + background network loop
// ---------------------------------------------------------------------------

async fn connect_async(
    server_host: &str,
    tcp_port: u16,
    udp_port: u16,
) -> Result<ConnectChannels, String> {
    // TCP handshake.
    let tcp_addr = format!("{server_host}:{tcp_port}");
    let mut tcp_stream = TcpStream::connect(&tcp_addr)
        .await
        .map_err(|e| format!("TCP connect failed: {e}"))?;

    // Send Hello.
    let hello = encode_framed(&encode_hello());
    tcp_stream.write_all(&hello).await.map_err(|e| e.to_string())?;

    // Read Welcome to get our player_id.
    let welcome_msg = read_tcp_message(&mut tcp_stream).await.map_err(|e| e.to_string())?;
    let welcome = Welcome::from_bytes(&welcome_msg).ok_or("invalid Welcome")?;
    let player_id = welcome.player_id;

    // Bind local UDP socket.
    let udp_socket = UdpSocket::bind("0.0.0.0:0")
        .await
        .map_err(|e| format!("UDP bind failed: {e}"))?;
    let server_udp_addr: SocketAddr =
        format!("{server_host}:{udp_port}").parse().map_err(|e: std::net::AddrParseError| e.to_string())?;

    let (outgoing_tx, outgoing_rx) = mpsc::channel::<Vec<u8>>(256);
    let (tcp_cmd_tx, tcp_cmd_rx) = mpsc::channel::<Vec<u8>>(64);
    let (incoming_tx, incoming_rx) = mpsc::channel::<IncomingPacket>(1024);
    let (create_tx, create_game_result_rx) = mpsc::channel::<CreateGameResult>(4);
    let (find_tx, find_games_result_rx) = mpsc::channel::<FindGamesResult>(4);
    let (join_tx, join_game_result_rx) = mpsc::channel::<JoinGameResult>(4);

    tokio::spawn(network_loop(
        player_id,
        Arc::new(udp_socket),
        server_udp_addr,
        tcp_stream,
        outgoing_rx,
        tcp_cmd_rx,
        incoming_tx,
        create_tx,
        find_tx,
        join_tx,
    ));

    Ok(ConnectChannels {
        player_id,
        outgoing_tx,
        tcp_cmd_tx,
        incoming_rx,
        create_game_result_rx,
        find_games_result_rx,
        join_game_result_rx,
    })
}

// ---------------------------------------------------------------------------
// Background network loop (runs inside the tokio runtime)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn network_loop(
    player_id: u32,
    udp_socket: Arc<UdpSocket>,
    server_udp_addr: SocketAddr,
    tcp_stream: TcpStream,
    mut outgoing_rx: mpsc::Receiver<Vec<u8>>,
    mut tcp_cmd_rx: mpsc::Receiver<Vec<u8>>,
    incoming_tx: mpsc::Sender<IncomingPacket>,
    create_tx: mpsc::Sender<CreateGameResult>,
    find_tx: mpsc::Sender<FindGamesResult>,
    join_tx: mpsc::Sender<JoinGameResult>,
) {
    let (mut tcp_reader, tcp_writer) = tcp_stream.into_split();
    let tcp_writer = Arc::new(Mutex::new(tcp_writer));

    let mut gap_detector = GapDetector::new();
    let mut udp_buf = vec![0u8; protocol::MAX_UDP_SIZE];

    loop {
        tokio::select! {
            // ---- Outgoing UDP ----
            msg = outgoing_rx.recv() => {
                match msg {
                    Some(data) => {
                        let _ = udp_socket.send_to(&data, server_udp_addr).await;
                    }
                    None => break, // client dropped
                }
            }

            // ---- Outgoing TCP commands (game management) ----
            cmd = tcp_cmd_rx.recv() => {
                match cmd {
                    Some(data) => {
                        let mut w = tcp_writer.lock().await;
                        let _ = w.write_all(&data).await;
                    }
                    None => break,
                }
            }

            // ---- Incoming UDP (state updates from other players) ----
            result = udp_socket.recv_from(&mut udp_buf) => {
                if let Ok((len, _)) = result {
                    let packet = udp_buf[..len].to_vec();

                    if let Some(header) = StateUpdateHeader::from_bytes(&packet) {
                        let missing = gap_detector.on_frame_received(header.sender_id, header.frame_id);
                        if !missing.is_empty() {
                            send_retransmit_request(
                                player_id,
                                header.sender_id,
                                missing,
                                &tcp_writer,
                            ).await;
                        }
                    }

                    let _ = incoming_tx.send(packet).await;
                }
            }

            // ---- Incoming TCP (retransmit responses + notifications) ----
            result = read_tcp_message(&mut tcp_reader) => {
                match result {
                    Ok(data) => {
                        if data.len() < 2 {
                            continue;
                        }
                        match PacketType::try_from(data[1]) {
                            Ok(PacketType::RetransmitResponse) => {
                                if let Some(resp) = RetransmitResponse::from_bytes(&data) {
                                    for frame in resp.frames {
                                        if let Some(header) = StateUpdateHeader::from_bytes(&frame) {
                                            gap_detector.on_frame_received(
                                                header.sender_id,
                                                header.frame_id,
                                            );
                                        }
                                        let _ = incoming_tx.send(frame).await;
                                    }
                                }
                            }
                            Ok(PacketType::PlayerJoined) => {
                                let _ = incoming_tx.send(data).await;
                            }
                            Ok(PacketType::PlayerLeft) => {
                                if data.len() >= 6 {
                                    if let Ok(id_bytes) = data[2..6].try_into() {
                                        gap_detector.remove_sender(u32::from_le_bytes(id_bytes));
                                    }
                                }
                                let _ = incoming_tx.send(data).await;
                            }
                            Ok(PacketType::CreateGameResult) => {
                                if let Some(r) = CreateGameResult::from_bytes(&data) {
                                    let _ = create_tx.send(r).await;
                                }
                            }
                            Ok(PacketType::FindGamesResult) => {
                                if let Some(r) = FindGamesResult::from_bytes(&data) {
                                    let _ = find_tx.send(r).await;
                                }
                            }
                            Ok(PacketType::JoinGameResult) => {
                                if let Some(r) = JoinGameResult::from_bytes(&data) {
                                    let _ = join_tx.send(r).await;
                                }
                            }
                            Ok(PacketType::GameStarted) => {
                                // Forward as a notification packet so the C API can detect it.
                                let _ = incoming_tx.send(data).await;
                            }
                            Ok(PacketType::Pong) => {} // ignore keepalive responses
                            _ => {}
                        }
                    }
                    Err(_) => break, // server disconnected
                }
            }
        }
    }
}

async fn send_retransmit_request(
    requester_id: u32,
    source_player_id: u32,
    frame_ids: Vec<u64>,
    tcp_writer: &Arc<Mutex<tokio::net::tcp::OwnedWriteHalf>>,
) {
    let req = RetransmitRequest { requester_id, source_player_id, frame_ids }.to_bytes();
    let framed = encode_framed(&req);
    let mut w = tcp_writer.lock().await;
    let _ = w.write_all(&framed).await;
}

// ---------------------------------------------------------------------------
// TCP framing helper (client side)
// ---------------------------------------------------------------------------

async fn read_tcp_message<R: AsyncReadExt + Unpin>(
    reader: &mut R,
) -> Result<Vec<u8>, std::io::Error> {
    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf).await?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > protocol::MAX_TCP_MESSAGE_SIZE {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "TCP message too large",
        ));
    }
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await?;
    Ok(buf)
}
