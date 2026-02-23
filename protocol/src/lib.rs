/// Wire protocol definitions shared between the server and client library.
///
/// All multi-byte values are little-endian.
/// Every message starts with: [protocol_version: u8][packet_type: u8]

pub const PROTOCOL_VERSION: u8 = 1;

/// Maximum size for a single TCP message body (1 MiB).
pub const MAX_TCP_MESSAGE_SIZE: usize = 1024 * 1024;

/// Maximum UDP datagram size.
pub const MAX_UDP_SIZE: usize = 65507;

// ---------------------------------------------------------------------------
// Packet types
// ---------------------------------------------------------------------------

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PacketType {
    /// UDP: game state update (client → server → other clients)
    StateUpdate = 0x01,
    /// TCP: request retransmission of specific frames (client → server)
    RetransmitRequest = 0x10,
    /// TCP: retransmit response containing stored frames (server → client)
    RetransmitResponse = 0x11,
    /// TCP: initial client handshake (client → server)
    Hello = 0x20,
    /// TCP: server assigns a player_id (server → client)
    Welcome = 0x21,
    /// TCP: notification that a new player joined (server → client)
    PlayerJoined = 0x40,
    /// TCP: notification that a player disconnected (server → client)
    PlayerLeft = 0x41,
    /// TCP: keepalive ping (client → server)
    Ping = 0x30,
    /// TCP: keepalive pong (server → client)
    Pong = 0x31,
    /// TCP: create a new game lobby (client → server)
    CreateGame = 0x50,
    /// TCP: result of CreateGame (server → client)
    CreateGameResult = 0x51,
    /// TCP: find/list games (client → server)
    FindGames = 0x52,
    /// TCP: result of FindGames (server → client)
    FindGamesResult = 0x53,
    /// TCP: join a game lobby (client → server)
    JoinGame = 0x54,
    /// TCP: result of JoinGame (server → client)
    JoinGameResult = 0x55,
    /// TCP: start the game — host only (client → server)
    StartGame = 0x56,
    /// TCP: game has started — broadcast to all in game (server → client)
    GameStarted = 0x57,
}

impl TryFrom<u8> for PacketType {
    type Error = u8;

    fn try_from(v: u8) -> Result<Self, u8> {
        match v {
            0x01 => Ok(Self::StateUpdate),
            0x10 => Ok(Self::RetransmitRequest),
            0x11 => Ok(Self::RetransmitResponse),
            0x20 => Ok(Self::Hello),
            0x21 => Ok(Self::Welcome),
            0x40 => Ok(Self::PlayerJoined),
            0x41 => Ok(Self::PlayerLeft),
            0x30 => Ok(Self::Ping),
            0x31 => Ok(Self::Pong),
            0x50 => Ok(Self::CreateGame),
            0x51 => Ok(Self::CreateGameResult),
            0x52 => Ok(Self::FindGames),
            0x53 => Ok(Self::FindGamesResult),
            0x54 => Ok(Self::JoinGame),
            0x55 => Ok(Self::JoinGameResult),
            0x56 => Ok(Self::StartGame),
            0x57 => Ok(Self::GameStarted),
            other => Err(other),
        }
    }
}

// ---------------------------------------------------------------------------
// UDP: StateUpdate
//
// Layout:
//   [protocol_version: u8]
//   [packet_type: u8]        = 0x01
//   [sender_id: u32 LE]
//   [frame_id: u64 LE]
//   [object_count: u16 LE]
//   For each object:
//     [object_type_id: u16 LE]
//     [object_instance_id: u64 LE]
//     [payload_size: u16 LE]
//     [payload: bytes]
// ---------------------------------------------------------------------------

pub const STATE_UPDATE_HEADER_SIZE: usize = 1 + 1 + 4 + 8 + 2; // 16 bytes

#[derive(Debug, Clone)]
pub struct StateUpdateHeader {
    pub sender_id: u32,
    pub frame_id: u64,
    pub object_count: u16,
}

impl StateUpdateHeader {
    pub fn from_bytes(buf: &[u8]) -> Option<Self> {
        if buf.len() < STATE_UPDATE_HEADER_SIZE {
            return None;
        }
        if buf[0] != PROTOCOL_VERSION || buf[1] != PacketType::StateUpdate as u8 {
            return None;
        }
        Some(Self {
            sender_id: u32::from_le_bytes(buf[2..6].try_into().ok()?),
            frame_id: u64::from_le_bytes(buf[6..14].try_into().ok()?),
            object_count: u16::from_le_bytes(buf[14..16].try_into().ok()?),
        })
    }

    pub fn write_to(&self, buf: &mut Vec<u8>) {
        buf.push(PROTOCOL_VERSION);
        buf.push(PacketType::StateUpdate as u8);
        buf.extend_from_slice(&self.sender_id.to_le_bytes());
        buf.extend_from_slice(&self.frame_id.to_le_bytes());
        buf.extend_from_slice(&self.object_count.to_le_bytes());
    }
}

/// A single object entry parsed from a `StateUpdate` packet body.
#[derive(Debug)]
pub struct ObjectEntry {
    pub object_type_id: u16,
    pub object_instance_id: u64,
    pub payload: Vec<u8>,
}

/// Parse all object entries from a full `StateUpdate` packet (header + body).
///
/// Returns `None` if the packet is malformed.
pub fn parse_objects(packet: &[u8]) -> Option<Vec<ObjectEntry>> {
    let header = StateUpdateHeader::from_bytes(packet)?;
    let mut off = STATE_UPDATE_HEADER_SIZE;
    let mut objects = Vec::with_capacity(header.object_count as usize);
    for _ in 0..header.object_count {
        if off + 12 > packet.len() {
            return None;
        }
        let type_id = u16::from_le_bytes(packet[off..off + 2].try_into().ok()?);
        off += 2;
        let instance_id = u64::from_le_bytes(packet[off..off + 8].try_into().ok()?);
        off += 8;
        let payload_size = u16::from_le_bytes(packet[off..off + 2].try_into().ok()?) as usize;
        off += 2;
        if off + payload_size > packet.len() {
            return None;
        }
        let payload = packet[off..off + payload_size].to_vec();
        off += payload_size;
        objects.push(ObjectEntry { object_type_id: type_id, object_instance_id: instance_id, payload });
    }
    Some(objects)
}

// ---------------------------------------------------------------------------
// TCP: Hello
// Layout: [protocol_version: u8][packet_type: u8]
// ---------------------------------------------------------------------------

pub fn encode_hello() -> Vec<u8> {
    vec![PROTOCOL_VERSION, PacketType::Hello as u8]
}

// ---------------------------------------------------------------------------
// TCP: Welcome
// Layout: [protocol_version: u8][packet_type: u8][player_id: u32 LE]
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct Welcome {
    pub player_id: u32,
}

impl Welcome {
    pub fn from_bytes(buf: &[u8]) -> Option<Self> {
        if buf.len() < 6 {
            return None;
        }
        Some(Self {
            player_id: u32::from_le_bytes(buf[2..6].try_into().ok()?),
        })
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = vec![PROTOCOL_VERSION, PacketType::Welcome as u8];
        buf.extend_from_slice(&self.player_id.to_le_bytes());
        buf
    }
}

// ---------------------------------------------------------------------------
// TCP: RetransmitRequest
// Layout:
//   [protocol_version: u8]
//   [packet_type: u8]          = 0x10
//   [requester_id: u32 LE]
//   [source_player_id: u32 LE]
//   [frame_count: u16 LE]
//   [frame_ids: u64 LE * frame_count]
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct RetransmitRequest {
    pub requester_id: u32,
    pub source_player_id: u32,
    pub frame_ids: Vec<u64>,
}

impl RetransmitRequest {
    pub fn from_bytes(buf: &[u8]) -> Option<Self> {
        if buf.len() < 12 {
            return None;
        }
        let requester_id = u32::from_le_bytes(buf[2..6].try_into().ok()?);
        let source_player_id = u32::from_le_bytes(buf[6..10].try_into().ok()?);
        let frame_count = u16::from_le_bytes(buf[10..12].try_into().ok()?) as usize;
        if buf.len() < 12 + frame_count * 8 {
            return None;
        }
        let mut frame_ids = Vec::with_capacity(frame_count);
        for i in 0..frame_count {
            let off = 12 + i * 8;
            frame_ids.push(u64::from_le_bytes(buf[off..off + 8].try_into().ok()?));
        }
        Some(Self { requester_id, source_player_id, frame_ids })
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = vec![PROTOCOL_VERSION, PacketType::RetransmitRequest as u8];
        buf.extend_from_slice(&self.requester_id.to_le_bytes());
        buf.extend_from_slice(&self.source_player_id.to_le_bytes());
        buf.extend_from_slice(&(self.frame_ids.len() as u16).to_le_bytes());
        for id in &self.frame_ids {
            buf.extend_from_slice(&id.to_le_bytes());
        }
        buf
    }
}

// ---------------------------------------------------------------------------
// TCP: RetransmitResponse
// Layout:
//   [protocol_version: u8]
//   [packet_type: u8]       = 0x11
//   [frame_count: u16 LE]
//   For each frame:
//     [frame_size: u32 LE]
//     [frame_data: bytes]
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct RetransmitResponse {
    pub frames: Vec<Vec<u8>>,
}

impl RetransmitResponse {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = vec![PROTOCOL_VERSION, PacketType::RetransmitResponse as u8];
        buf.extend_from_slice(&(self.frames.len() as u16).to_le_bytes());
        for frame in &self.frames {
            buf.extend_from_slice(&(frame.len() as u32).to_le_bytes());
            buf.extend_from_slice(frame);
        }
        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Option<Self> {
        if buf.len() < 4 {
            return None;
        }
        let frame_count = u16::from_le_bytes(buf[2..4].try_into().ok()?) as usize;
        let mut frames = Vec::with_capacity(frame_count);
        let mut off = 4;
        for _ in 0..frame_count {
            if off + 4 > buf.len() {
                return None;
            }
            let size = u32::from_le_bytes(buf[off..off + 4].try_into().ok()?) as usize;
            off += 4;
            if off + size > buf.len() {
                return None;
            }
            frames.push(buf[off..off + size].to_vec());
            off += size;
        }
        Some(Self { frames })
    }
}

// ---------------------------------------------------------------------------
// TCP: PlayerJoined / PlayerLeft
// Layout: [protocol_version: u8][packet_type: u8][player_id: u32 LE]
// ---------------------------------------------------------------------------

pub fn encode_player_joined(player_id: u32) -> Vec<u8> {
    let mut buf = vec![PROTOCOL_VERSION, PacketType::PlayerJoined as u8];
    buf.extend_from_slice(&player_id.to_le_bytes());
    buf
}

pub fn encode_player_left(player_id: u32) -> Vec<u8> {
    let mut buf = vec![PROTOCOL_VERSION, PacketType::PlayerLeft as u8];
    buf.extend_from_slice(&player_id.to_le_bytes());
    buf
}

pub fn encode_pong() -> Vec<u8> {
    vec![PROTOCOL_VERSION, PacketType::Pong as u8]
}

// ---------------------------------------------------------------------------
// TCP framing helpers (synchronous — callers handle async I/O)
//
// Each TCP message is prefixed with a 4-byte LE length.
// ---------------------------------------------------------------------------

/// Wrap `payload` in a 4-byte LE length prefix for TCP framing.
pub fn encode_framed(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + payload.len());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(payload);
    out
}

// ---------------------------------------------------------------------------
// TCP: CreateGame (0x50)  client → server
//
// Layout:
//   [version][0x50]
//   [name_len: u16 LE][name: UTF-8]
//   [visibility: u8]   0=public  1=private
//   if private: [email_len: u16 LE][email: UTF-8]
//   [max_players: u8]
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum GameVisibilityWire {
    Public,
    Private { email: String },
}

#[derive(Debug, Clone)]
pub struct CreateGame {
    pub name: String,
    pub visibility: GameVisibilityWire,
    pub max_players: u8,
}

impl CreateGame {
    pub fn from_bytes(buf: &[u8]) -> Option<Self> {
        if buf.len() < 2 { return None; }
        let mut off = 2usize; // skip version + type
        let name_len = u16::from_le_bytes(buf.get(off..off + 2)?.try_into().ok()?) as usize;
        off += 2;
        let name = String::from_utf8(buf.get(off..off + name_len)?.to_vec()).ok()?;
        off += name_len;
        let vis_byte = *buf.get(off)?;
        off += 1;
        let visibility = match vis_byte {
            0 => GameVisibilityWire::Public,
            1 => {
                let email_len = u16::from_le_bytes(buf.get(off..off + 2)?.try_into().ok()?) as usize;
                off += 2;
                let email = String::from_utf8(buf.get(off..off + email_len)?.to_vec()).ok()?;
                off += email_len;
                GameVisibilityWire::Private { email }
            }
            _ => return None,
        };
        let max_players = *buf.get(off)?;
        Some(Self { name, visibility, max_players })
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = vec![PROTOCOL_VERSION, PacketType::CreateGame as u8];
        let name_bytes = self.name.as_bytes();
        buf.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
        buf.extend_from_slice(name_bytes);
        match &self.visibility {
            GameVisibilityWire::Public => buf.push(0),
            GameVisibilityWire::Private { email } => {
                buf.push(1);
                let email_bytes = email.as_bytes();
                buf.extend_from_slice(&(email_bytes.len() as u16).to_le_bytes());
                buf.extend_from_slice(email_bytes);
            }
        }
        buf.push(self.max_players);
        buf
    }
}

// ---------------------------------------------------------------------------
// TCP: CreateGameResult (0x51)  server → client
//
// Layout:
//   [version][0x51]
//   [success: u8]
//   if success=1: [game_id: u64 LE]
//   if success=0: [error_code: u8]   1=name taken  2=invalid params
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum CreateGameResult {
    Ok { game_id: u64 },
    Err { error_code: u8 },
}

impl CreateGameResult {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = vec![PROTOCOL_VERSION, PacketType::CreateGameResult as u8];
        match self {
            Self::Ok { game_id } => {
                buf.push(1);
                buf.extend_from_slice(&game_id.to_le_bytes());
            }
            Self::Err { error_code } => {
                buf.push(0);
                buf.push(*error_code);
            }
        }
        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Option<Self> {
        if buf.len() < 3 { return None; }
        match buf[2] {
            1 => {
                let game_id = u64::from_le_bytes(buf.get(3..11)?.try_into().ok()?);
                Some(Self::Ok { game_id })
            }
            0 => {
                let error_code = *buf.get(3)?;
                Some(Self::Err { error_code })
            }
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// TCP: FindGames (0x52)  client → server
//
// Layout:
//   [version][0x52]
//   [search_type: u8]   0=list all public  1=public by name  2=private by email
//   [query_len: u16 LE][query: UTF-8]
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct FindGames {
    pub search_type: u8,
    pub query: String,
}

impl FindGames {
    pub fn from_bytes(buf: &[u8]) -> Option<Self> {
        if buf.len() < 5 { return None; }
        let search_type = buf[2];
        let query_len = u16::from_le_bytes(buf[3..5].try_into().ok()?) as usize;
        let query = String::from_utf8(buf.get(5..5 + query_len)?.to_vec()).ok()?;
        Some(Self { search_type, query })
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = vec![PROTOCOL_VERSION, PacketType::FindGames as u8, self.search_type];
        let q = self.query.as_bytes();
        buf.extend_from_slice(&(q.len() as u16).to_le_bytes());
        buf.extend_from_slice(q);
        buf
    }
}

// ---------------------------------------------------------------------------
// TCP: FindGamesResult (0x53)  server → client
//
// Layout:
//   [version][0x53]
//   [game_count: u16 LE]
//   for each game:
//     [game_id: u64 LE]
//     [name_len: u16 LE][name: bytes]
//     [player_count: u8]
//     [max_players: u8]
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct GameEntry {
    pub game_id: u64,
    pub name: String,
    pub player_count: u8,
    pub max_players: u8,
}

#[derive(Debug, Clone)]
pub struct FindGamesResult {
    pub games: Vec<GameEntry>,
}

impl FindGamesResult {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = vec![PROTOCOL_VERSION, PacketType::FindGamesResult as u8];
        buf.extend_from_slice(&(self.games.len() as u16).to_le_bytes());
        for g in &self.games {
            buf.extend_from_slice(&g.game_id.to_le_bytes());
            let name_bytes = g.name.as_bytes();
            buf.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
            buf.extend_from_slice(name_bytes);
            buf.push(g.player_count);
            buf.push(g.max_players);
        }
        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Option<Self> {
        if buf.len() < 4 { return None; }
        let game_count = u16::from_le_bytes(buf[2..4].try_into().ok()?) as usize;
        let mut games = Vec::with_capacity(game_count);
        let mut off = 4usize;
        for _ in 0..game_count {
            let game_id = u64::from_le_bytes(buf.get(off..off + 8)?.try_into().ok()?);
            off += 8;
            let name_len = u16::from_le_bytes(buf.get(off..off + 2)?.try_into().ok()?) as usize;
            off += 2;
            let name = String::from_utf8(buf.get(off..off + name_len)?.to_vec()).ok()?;
            off += name_len;
            let player_count = *buf.get(off)?;
            off += 1;
            let max_players = *buf.get(off)?;
            off += 1;
            games.push(GameEntry { game_id, name, player_count, max_players });
        }
        Some(Self { games })
    }
}

// ---------------------------------------------------------------------------
// TCP: JoinGame (0x54)  client → server
// Layout: [version][0x54][game_id: u64 LE]
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct JoinGame {
    pub game_id: u64,
}

impl JoinGame {
    pub fn from_bytes(buf: &[u8]) -> Option<Self> {
        if buf.len() < 10 { return None; }
        Some(Self { game_id: u64::from_le_bytes(buf[2..10].try_into().ok()?) })
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = vec![PROTOCOL_VERSION, PacketType::JoinGame as u8];
        buf.extend_from_slice(&self.game_id.to_le_bytes());
        buf
    }
}

// ---------------------------------------------------------------------------
// TCP: JoinGameResult (0x55)  server → client
//
// Layout:
//   [version][0x55]
//   [success: u8]
//   if success=0: [error_code: u8]  1=not found  2=full  3=already started
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum JoinGameResult {
    Ok,
    Err { error_code: u8 },
}

impl JoinGameResult {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = vec![PROTOCOL_VERSION, PacketType::JoinGameResult as u8];
        match self {
            Self::Ok => buf.push(1),
            Self::Err { error_code } => {
                buf.push(0);
                buf.push(*error_code);
            }
        }
        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Option<Self> {
        if buf.len() < 3 { return None; }
        match buf[2] {
            1 => Some(Self::Ok),
            0 => {
                let error_code = *buf.get(3)?;
                Some(Self::Err { error_code })
            }
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// TCP: StartGame (0x56)  client → server
// Layout: [version][0x56]  (no payload)
// ---------------------------------------------------------------------------

pub fn encode_start_game() -> Vec<u8> {
    vec![PROTOCOL_VERSION, PacketType::StartGame as u8]
}

// ---------------------------------------------------------------------------
// TCP: GameStarted (0x57)  server → client  (broadcast)
// Layout: [version][0x57]  (no payload)
// ---------------------------------------------------------------------------

pub fn encode_game_started() -> Vec<u8> {
    vec![PROTOCOL_VERSION, PacketType::GameStarted as u8]
}
