use std::collections::HashMap;
use std::net::SocketAddr;
use tokio::sync::mpsc;

use crate::frame_buffer::FrameBuffer;

pub type PlayerId = u32;
pub type GameId = u64;

/// Handle to a connected player's TCP write channel.
pub struct SessionHandle {
    pub player_id: PlayerId,
    /// UDP address populated after the first UDP packet from this player.
    pub udp_addr: Option<SocketAddr>,
    /// Send a raw TCP message to this player's write task.
    pub tcp_tx: mpsc::Sender<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum GameVisibility {
    Public,
    Private { email: String },
}

#[derive(Debug, Clone, PartialEq)]
pub enum GameState {
    Lobby,
    Started,
}

pub struct Game {
    pub game_id: GameId,
    /// Original casing, for display.
    pub display_name: String,
    /// Lowercase, for case-insensitive matching.
    pub name_lower: String,
    pub visibility: GameVisibility,
    pub state: GameState,
    pub host_id: PlayerId,
    pub max_players: u8,
    /// Ordered list of players; used for host-transfer (first element becomes host).
    pub players: Vec<PlayerId>,
}

/// Lightweight summary returned by search/list operations.
pub struct GameInfo {
    pub game_id: GameId,
    pub display_name: String,
    pub player_count: u8,
    pub max_players: u8,
}

pub struct ServerState {
    pub sessions: HashMap<PlayerId, SessionHandle>,
    /// Per-player ring buffer of recent frames for retransmission.
    pub frame_buffers: HashMap<PlayerId, FrameBuffer>,
    pub games: HashMap<GameId, Game>,
    /// Maps each player to the game they are currently in.
    pub player_game: HashMap<PlayerId, GameId>,
    next_player_id: PlayerId,
    next_game_id: GameId,
}

impl ServerState {
    pub fn new() -> Self {
        Self {
            sessions: HashMap::new(),
            frame_buffers: HashMap::new(),
            games: HashMap::new(),
            player_game: HashMap::new(),
            next_player_id: 1,
            next_game_id: 1,
        }
    }

    /// Register a new player and return their assigned id.
    pub fn add_player(&mut self, tcp_tx: mpsc::Sender<Vec<u8>>) -> PlayerId {
        let id = self.next_player_id;
        self.next_player_id += 1;
        self.sessions.insert(id, SessionHandle { player_id: id, udp_addr: None, tcp_tx });
        self.frame_buffers.insert(id, FrameBuffer::new());
        id
    }

    /// Remove a player entirely (sessions + frame buffers).
    /// Does NOT handle game membership — call `leave_or_disconnect` first.
    pub fn remove_player(&mut self, player_id: PlayerId) {
        self.sessions.remove(&player_id);
        self.frame_buffers.remove(&player_id);
    }

    pub fn set_udp_addr(&mut self, player_id: PlayerId, addr: SocketAddr) {
        if let Some(session) = self.sessions.get_mut(&player_id) {
            session.udp_addr = Some(addr);
        }
    }

    // -----------------------------------------------------------------------
    // Game management
    // -----------------------------------------------------------------------

    /// Create a new game lobby and auto-join the host.
    ///
    /// Returns `Err(1)` if a lobby game with the same name (case-insensitive)
    /// already exists, or `Err(2)` for invalid parameters.
    pub fn create_game(
        &mut self,
        host_id: PlayerId,
        display_name: String,
        visibility: GameVisibility,
        max_players: u8,
    ) -> Result<GameId, u8> {
        if display_name.is_empty() || max_players == 0 {
            return Err(2);
        }
        let name_lower = display_name.to_lowercase();
        // Reject duplicate lobby game names.
        let duplicate = self.games.values().any(|g| {
            g.state == GameState::Lobby && g.name_lower == name_lower
        });
        if duplicate {
            return Err(1);
        }
        let game_id = self.next_game_id;
        self.next_game_id += 1;
        self.games.insert(game_id, Game {
            game_id,
            display_name,
            name_lower,
            visibility,
            state: GameState::Lobby,
            host_id,
            max_players,
            players: vec![host_id],
        });
        self.player_game.insert(host_id, game_id);
        Ok(game_id)
    }

    /// Add a player to an existing lobby game.
    ///
    /// Error codes: 1=not found, 2=full, 3=already started.
    pub fn join_game(&mut self, player_id: PlayerId, game_id: GameId) -> Result<(), u8> {
        let game = self.games.get_mut(&game_id).ok_or(1u8)?;
        if game.state == GameState::Started {
            return Err(3);
        }
        if game.players.len() as u8 >= game.max_players {
            return Err(2);
        }
        game.players.push(player_id);
        self.player_game.insert(player_id, game_id);
        Ok(())
    }

    /// Start a game.  Only succeeds if `player_id` is the host and the game is
    /// in Lobby state.
    ///
    /// Returns `Some((game_id, all_player_ids))` on success.
    pub fn start_game(&mut self, player_id: PlayerId) -> Option<(GameId, Vec<PlayerId>)> {
        let game_id = *self.player_game.get(&player_id)?;
        let game = self.games.get_mut(&game_id)?;
        if game.host_id != player_id || game.state != GameState::Lobby {
            return None;
        }
        game.state = GameState::Started;
        Some((game_id, game.players.clone()))
    }

    /// Remove a player from their current game (on disconnect or leave).
    ///
    /// Returns `Some((game_id, remaining_player_ids, new_host))` where
    /// `new_host` is `Some(id)` when ownership transferred, or `None` if no
    /// transfer occurred or the game was deleted.  Returns `None` if the player
    /// was not in any game.
    pub fn leave_or_disconnect(
        &mut self,
        player_id: PlayerId,
    ) -> Option<(GameId, Vec<PlayerId>, Option<PlayerId>)> {
        let game_id = self.player_game.remove(&player_id)?;
        let game = self.games.get_mut(&game_id)?;
        game.players.retain(|&p| p != player_id);

        if game.players.is_empty() {
            self.games.remove(&game_id);
            return Some((game_id, vec![], None));
        }

        let mut new_host: Option<PlayerId> = None;
        // Transfer host if the departing player was the host and game is still lobby.
        if game.host_id == player_id && game.state == GameState::Lobby {
            let next = game.players[0];
            game.host_id = next;
            new_host = Some(next);
        }

        let remaining = game.players.clone();
        Some((game_id, remaining, new_host))
    }

    /// List public lobby games.  If `name_query` is non-empty, only games
    /// whose names contain it (case-insensitive) are returned.
    pub fn list_public_games(&self, name_query: &str) -> Vec<GameInfo> {
        let query_lower = name_query.to_lowercase();
        self.games
            .values()
            .filter(|g| g.visibility == GameVisibility::Public && g.state == GameState::Lobby)
            .filter(|g| query_lower.is_empty() || g.name_lower.contains(query_lower.as_str()))
            .map(|g| GameInfo {
                game_id: g.game_id,
                display_name: g.display_name.clone(),
                player_count: g.players.len() as u8,
                max_players: g.max_players,
            })
            .collect()
    }

    /// Find a private lobby game by host email (case-insensitive).
    pub fn find_private_game(&self, email: &str) -> Option<GameInfo> {
        let email_lower = email.to_lowercase();
        self.games.values().find(|g| {
            g.state == GameState::Lobby
                && matches!(&g.visibility, GameVisibility::Private { email: e }
                    if e.to_lowercase() == email_lower)
        }).map(|g| GameInfo {
            game_id: g.game_id,
            display_name: g.display_name.clone(),
            player_count: g.players.len() as u8,
            max_players: g.max_players,
        })
    }

    /// Return TCP senders for all players in a game, optionally excluding one.
    pub fn game_tcp_senders(
        &self,
        game_id: GameId,
        exclude: Option<PlayerId>,
    ) -> Vec<mpsc::Sender<Vec<u8>>> {
        let Some(game) = self.games.get(&game_id) else { return vec![] };
        game.players
            .iter()
            .filter(|&&pid| Some(pid) != exclude)
            .filter_map(|pid| self.sessions.get(pid).map(|s| s.tcp_tx.clone()))
            .collect()
    }
}
