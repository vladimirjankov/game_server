use std::sync::Arc;

use tokio::net::UdpSocket;
use tokio::sync::RwLock;

use protocol::{parse_objects, StateUpdateHeader, MAX_UDP_SIZE};

use crate::state::{GameState, ServerState};

/// Runs the UDP receive-and-relay loop for the lifetime of the server.
pub async fn run_udp_handler(socket: Arc<UdpSocket>, state: Arc<RwLock<ServerState>>) {
    let mut buf = vec![0u8; MAX_UDP_SIZE];

    loop {
        let (len, src_addr) = match socket.recv_from(&mut buf).await {
            Ok(r) => r,
            Err(e) => {
                eprintln!("[udp] recv error: {e}");
                continue;
            }
        };

        let packet = buf[..len].to_vec();

        // Only relay valid StateUpdate packets from registered players.
        let header = match StateUpdateHeader::from_bytes(&packet) {
            Some(h) => h,
            None => continue,
        };

        let relay_targets = {
            let mut s = state.write().await;

            // Skip packets from unregistered senders.
            if !s.frame_buffers.contains_key(&header.sender_id) {
                continue;
            }

            // Record (or update) this player's UDP source address.
            s.set_udp_addr(header.sender_id, src_addr);

            // Store the packet for potential retransmission.
            if let Some(fb) = s.frame_buffers.get_mut(&header.sender_id) {
                fb.insert(header.frame_id, packet.clone());
            }

            // Only relay when the sender is in a started game.
            let game_id = match s.player_game.get(&header.sender_id).copied() {
                Some(id) => id,
                None => continue, // not in any game
            };
            let game = match s.games.get(&game_id) {
                Some(g) if g.state == GameState::Started => g,
                _ => continue, // game not started yet
            };

            // Collect UDP addresses of the other players in this game.
            game.players
                .iter()
                .filter(|&&pid| pid != header.sender_id)
                .filter_map(|pid| s.sessions.get(pid)?.udp_addr)
                .collect::<Vec<_>>()
        };

        println!(
            "[udp] player {} frame {} ({} objects, {} bytes) from {}  →  {} target(s)",
            header.sender_id,
            header.frame_id,
            header.object_count,
            len,
            src_addr,
            relay_targets.len(),
        );
        if let Some(objects) = parse_objects(&packet) {
            for (i, obj) in objects.iter().enumerate() {
                let hex: String = obj.payload.iter().map(|b| format!("{b:02x}")).collect::<Vec<_>>().join(" ");
                println!(
                    "  [{i}] type={} instance={} payload({} B): {}",
                    obj.object_type_id,
                    obj.object_instance_id,
                    obj.payload.len(),
                    if hex.is_empty() { "(empty)".to_string() } else { hex },
                );
            }
        }

        // Relay to the other players in the same game.
        for target in relay_targets {
            if let Err(e) = socket.send_to(&packet, target).await {
                eprintln!("[udp] send error to {target}: {e}");
            }
        }
    }
}
