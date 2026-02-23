use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, RwLock};

use protocol::{
    encode_framed, encode_game_started, encode_player_joined, encode_player_left, encode_pong,
    CreateGame, CreateGameResult, FindGames, FindGamesResult, GameEntry, JoinGame, JoinGameResult,
    PacketType, RetransmitRequest, RetransmitResponse, Welcome, PROTOCOL_VERSION,
};

use crate::state::{GameId, GameVisibility, PlayerId, ServerState};

/// Accepts and drives one TCP client connection for its entire lifetime.
pub async fn handle_tcp_connection(stream: TcpStream, state: Arc<RwLock<ServerState>>) {
    let (mut reader, mut writer) = stream.into_split();

    // --- Handshake: expect Hello ---
    let msg = match read_message(&mut reader).await {
        Ok(m) => m,
        Err(_) => return,
    };
    if msg.len() < 2 || msg[0] != PROTOCOL_VERSION || msg[1] != 0x20 {
        return; // not Hello
    }

    // Register player, create a per-connection mpsc for the writer task.
    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(64);
    let player_id: PlayerId = {
        let mut s = state.write().await;
        s.add_player(tx.clone())
    };

    println!("[tcp] player {player_id} connected");

    // Send Welcome
    let welcome = encode_framed(&Welcome { player_id }.to_bytes());
    if writer.write_all(&welcome).await.is_err() {
        state.write().await.remove_player(player_id);
        return;
    }

    // Spawn a dedicated writer task — all outbound TCP data flows through here.
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if writer.write_all(&msg).await.is_err() {
                break;
            }
        }
    });

    // --- Main read loop ---
    loop {
        let msg = match read_message(&mut reader).await {
            Ok(m) => m,
            Err(_) => break,
        };
        if msg.len() < 2 {
            continue;
        }
        match PacketType::try_from(msg[1]) {
            Ok(PacketType::RetransmitRequest) => {
                if let Some(req) = RetransmitRequest::from_bytes(&msg) {
                    println!(
                        "[tcp] player {} requests retransmit of {} frame(s) from player {}",
                        player_id,
                        req.frame_ids.len(),
                        req.source_player_id,
                    );
                }
                handle_retransmit(&msg, &state, &tx).await;
            }
            Ok(PacketType::Ping) => {
                println!("[tcp] ping from player {player_id}");
                let _ = tx.send(encode_framed(&encode_pong())).await;
            }
            Ok(PacketType::CreateGame) => {
                handle_create_game(&msg, player_id, &state, &tx).await;
            }
            Ok(PacketType::FindGames) => {
                handle_find_games(&msg, &state, &tx).await;
            }
            Ok(PacketType::JoinGame) => {
                handle_join_game(&msg, player_id, &state, &tx).await;
            }
            Ok(PacketType::StartGame) => {
                handle_start_game(player_id, &state, &tx).await;
            }
            _ => {}
        }
    }

    // --- Disconnect ---
    println!("[tcp] player {player_id} disconnected");

    let game_info = {
        let mut s = state.write().await;
        let result = s.leave_or_disconnect(player_id);
        s.remove_player(player_id);
        result
    };

    if let Some((game_id, remaining, _new_host)) = game_info {
        broadcast_to_game_ids(&state, &remaining, encode_framed(&encode_player_left(player_id))).await;
        let _ = game_id; // logged if needed
    }
}

// ---------------------------------------------------------------------------
// Game message handlers
// ---------------------------------------------------------------------------

async fn handle_create_game(
    msg: &[u8],
    player_id: PlayerId,
    state: &Arc<RwLock<ServerState>>,
    tx: &mpsc::Sender<Vec<u8>>,
) {
    let req = match CreateGame::from_bytes(msg) {
        Some(r) => r,
        None => {
            let _ = tx.send(encode_framed(&CreateGameResult::Err { error_code: 2 }.to_bytes())).await;
            return;
        }
    };

    let visibility = match req.visibility {
        protocol::GameVisibilityWire::Public => GameVisibility::Public,
        protocol::GameVisibilityWire::Private { email } => GameVisibility::Private { email },
    };

    let result = {
        let mut s = state.write().await;
        s.create_game(player_id, req.name.clone(), visibility, req.max_players)
    };

    match result {
        Ok(game_id) => {
            println!("[tcp] player {player_id} created game {game_id} '{}'", req.name);
            let _ = tx.send(encode_framed(&CreateGameResult::Ok { game_id }.to_bytes())).await;
        }
        Err(code) => {
            let _ = tx.send(encode_framed(&CreateGameResult::Err { error_code: code }.to_bytes())).await;
        }
    }
}

async fn handle_find_games(
    msg: &[u8],
    state: &Arc<RwLock<ServerState>>,
    tx: &mpsc::Sender<Vec<u8>>,
) {
    let req = match FindGames::from_bytes(msg) {
        Some(r) => r,
        None => return,
    };

    let games: Vec<GameEntry> = {
        let s = state.read().await;
        match req.search_type {
            // 0 = list all public, 1 = public by name substring
            0 | 1 => {
                let query = if req.search_type == 0 { "" } else { &req.query };
                s.list_public_games(query)
                    .into_iter()
                    .map(|g| GameEntry {
                        game_id: g.game_id,
                        name: g.display_name,
                        player_count: g.player_count,
                        max_players: g.max_players,
                    })
                    .collect()
            }
            // 2 = private by email
            2 => s
                .find_private_game(&req.query)
                .map(|g| vec![GameEntry {
                    game_id: g.game_id,
                    name: g.display_name,
                    player_count: g.player_count,
                    max_players: g.max_players,
                }])
                .unwrap_or_default(),
            _ => vec![],
        }
    };

    let _ = tx.send(encode_framed(&FindGamesResult { games }.to_bytes())).await;
}

async fn handle_join_game(
    msg: &[u8],
    player_id: PlayerId,
    state: &Arc<RwLock<ServerState>>,
    tx: &mpsc::Sender<Vec<u8>>,
) {
    let req = match JoinGame::from_bytes(msg) {
        Some(r) => r,
        None => return,
    };

    let (result, existing_members) = {
        let mut s = state.write().await;
        // Collect existing members before joining (to notify them).
        let existing: Vec<PlayerId> = s
            .games
            .get(&req.game_id)
            .map(|g| g.players.clone())
            .unwrap_or_default();
        let r = s.join_game(player_id, req.game_id);
        (r, existing)
    };

    match result {
        Ok(()) => {
            println!("[tcp] player {player_id} joined game {}", req.game_id);
            let _ = tx.send(encode_framed(&JoinGameResult::Ok.to_bytes())).await;
            // Notify existing lobby members that someone joined.
            broadcast_to_game_ids(
                state,
                &existing_members,
                encode_framed(&encode_player_joined(player_id)),
            )
            .await;
        }
        Err(code) => {
            let _ = tx.send(encode_framed(&JoinGameResult::Err { error_code: code }.to_bytes())).await;
        }
    }
}

async fn handle_start_game(
    player_id: PlayerId,
    state: &Arc<RwLock<ServerState>>,
    tx: &mpsc::Sender<Vec<u8>>,
) {
    let result = {
        let mut s = state.write().await;
        s.start_game(player_id)
    };

    match result {
        Some((game_id, players)) => {
            println!("[tcp] player {player_id} started game {game_id}");
            broadcast_to_game_ids(state, &players, encode_framed(&encode_game_started())).await;
        }
        None => {
            // Not the host, or game not in lobby — silently ignore.
            let _ = tx;
        }
    }
}

// ---------------------------------------------------------------------------
// Retransmission
// ---------------------------------------------------------------------------

async fn handle_retransmit(
    msg: &[u8],
    state: &Arc<RwLock<ServerState>>,
    tx: &mpsc::Sender<Vec<u8>>,
) {
    let req = match RetransmitRequest::from_bytes(msg) {
        Some(r) => r,
        None => return,
    };

    let frames: Vec<Vec<u8>> = {
        let s = state.read().await;
        match s.frame_buffers.get(&req.source_player_id) {
            Some(buf) => req.frame_ids.iter().filter_map(|&id| buf.get(id).cloned()).collect(),
            None => return,
        }
    };

    if !frames.is_empty() {
        let _ = tx.send(encode_framed(&RetransmitResponse { frames }.to_bytes())).await;
    }
}

// ---------------------------------------------------------------------------
// Broadcast helpers
// ---------------------------------------------------------------------------

/// Send a pre-framed message to all players in the given id list.
async fn broadcast_to_game_ids(
    state: &Arc<RwLock<ServerState>>,
    player_ids: &[PlayerId],
    framed_msg: Vec<u8>,
) {
    let senders: Vec<_> = {
        let s = state.read().await;
        player_ids
            .iter()
            .filter_map(|pid| s.sessions.get(pid).map(|s| s.tcp_tx.clone()))
            .collect()
    };
    for sender in senders {
        let _ = sender.try_send(framed_msg.clone());
    }
}

/// Send a pre-framed message to all players in a game, optionally excluding one.
#[allow(dead_code)]
pub async fn broadcast_to_game(
    state: &Arc<RwLock<ServerState>>,
    game_id: GameId,
    exclude: Option<PlayerId>,
    framed_msg: Vec<u8>,
) {
    let senders = state.read().await.game_tcp_senders(game_id, exclude);
    for sender in senders {
        let _ = sender.try_send(framed_msg.clone());
    }
}

// ---------------------------------------------------------------------------
// TCP framing helpers
// ---------------------------------------------------------------------------

/// Read one length-prefixed TCP message (4-byte LE length header).
pub async fn read_message<R: AsyncReadExt + Unpin>(reader: &mut R) -> Result<Vec<u8>, ()> {
    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf).await.map_err(|_| ())?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > protocol::MAX_TCP_MESSAGE_SIZE {
        return Err(());
    }
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).await.map_err(|_| ())?;
    Ok(buf)
}
