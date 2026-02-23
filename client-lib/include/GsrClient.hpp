/**
 * GsrClient.hpp  —  C++ wrapper for the Game State Relay client library
 *
 * Drop this header alongside the auto-generated gsr_client.h and link against
 * the compiled gsr_client shared library (libgsr_client.so / gsr_client.dll).
 *
 * Requires C++17 or later.
 *
 * Quick-start:
 *
 *   Gsr::Client client;
 *   client.Connect("127.0.0.1");
 *
 *   // Host creates a lobby
 *   uint64_t game_id = client.CreatePublicGame("Five Dudes", 5);
 *   client.StartGame();
 *
 *   // Guest finds and joins
 *   for (auto& g : client.ListPublicGames())
 *       if (g.name == "Five Dudes") client.JoinGame(g.game_id);
 *
 *   // Game tick
 *   Gsr::Object objs[] = {{ .type_id=1, .instance_id=42, .payload=data, .payload_size=len }};
 *   client.SendStateUpdate(frame_id++, objs, 1);
 *
 *   std::vector<uint8_t> pkt;
 *   while (client.PollNextPacket(pkt)) { ... }
 */

#pragma once

#include "gsr_client.h"

#include <cstdint>
#include <cstring>
#include <optional>
#include <string>
#include <vector>

namespace Gsr {

// ---------------------------------------------------------------------------
// Packet type constants  (buf[1] from PollNextPacket)
// ---------------------------------------------------------------------------

constexpr uint8_t PACKET_STATE_UPDATE  = 0x01; ///< State update from another player (UDP relay)
constexpr uint8_t PACKET_PLAYER_JOINED = 0x40; ///< Another player joined the lobby/game
constexpr uint8_t PACKET_PLAYER_LEFT   = 0x41; ///< A player disconnected
constexpr uint8_t PACKET_GAME_STARTED  = 0x57; ///< Host started the game — begin transmitting state

// ---------------------------------------------------------------------------
// Object  —  a single game object state entry
// ---------------------------------------------------------------------------

/**
 * One object whose state changed this frame.
 * Memory layout is identical to GsrObject so the two can be reinterpret_cast'd.
 *
 * `payload` must remain valid for the duration of SendStateUpdate().
 */
struct Object {
    uint16_t       type_id;       ///< App-defined category (e.g. 1=player, 2=projectile)
    uint64_t       instance_id;   ///< Unique instance ID in the game world
    const uint8_t* payload;       ///< Pointer to serialised object state
    uint16_t       payload_size;  ///< Byte length of payload
};

static_assert(sizeof(Object) == sizeof(GsrObject),
    "Gsr::Object and GsrObject must have identical layout");

// ---------------------------------------------------------------------------
// GameInfo  —  lobby summary returned by list/find operations
// ---------------------------------------------------------------------------

struct GameInfo {
    uint64_t    game_id;
    std::string name;
    uint8_t     player_count;
    uint8_t     max_players;
};

// ---------------------------------------------------------------------------
// Helpers for parsing received packets
// ---------------------------------------------------------------------------

/** Extract the 4-byte LE player_id from a PlayerJoined (0x40) or PlayerLeft (0x41) packet. */
inline uint32_t ParsePlayerId(const std::vector<uint8_t>& pkt) {
    if (pkt.size() < 6) return 0;
    uint32_t id = 0;
    std::memcpy(&id, pkt.data() + 2, 4);
    return id;
}

/** Parse the sender_id from a StateUpdate (0x01) packet header. */
inline uint32_t ParseStateUpdateSenderId(const std::vector<uint8_t>& pkt) {
    if (pkt.size() < 6) return 0;
    uint32_t id = 0;
    std::memcpy(&id, pkt.data() + 2, 4);
    return id;
}

/** Parse the frame_id from a StateUpdate (0x01) packet header. */
inline uint64_t ParseStateUpdateFrameId(const std::vector<uint8_t>& pkt) {
    if (pkt.size() < 14) return 0;
    uint64_t id = 0;
    std::memcpy(&id, pkt.data() + 6, 8);
    return id;
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

/**
 * Thread-safety: Connect/Disconnect and the lobby functions are blocking and
 * must not be called concurrently.  SendStateUpdate and PollNextPacket are
 * safe to call from different threads once a game has started.
 */
class Client {
public:
    Client()  : handle_(nullptr), player_id_(0) {}
    ~Client() { Disconnect(); }

    // Non-copyable, movable
    Client(const Client&)            = delete;
    Client& operator=(const Client&) = delete;

    Client(Client&& other) noexcept
        : handle_(other.handle_), player_id_(other.player_id_)
    {
        other.handle_    = nullptr;
        other.player_id_ = 0;
    }

    Client& operator=(Client&& other) noexcept {
        if (this != &other) {
            Disconnect();
            handle_          = other.handle_;
            player_id_       = other.player_id_;
            other.handle_    = nullptr;
            other.player_id_ = 0;
        }
        return *this;
    }

    // -----------------------------------------------------------------------
    // Connection
    // -----------------------------------------------------------------------

    /**
     * Connect to the relay server.
     *
     * Performs the TCP Hello/Welcome handshake synchronously.
     * Returns true on success.
     *
     * @param host      Server hostname or IP address.
     * @param tcp_port  Server TCP port  (default 7777).
     * @param udp_port  Server UDP port  (default 7778).
     */
    bool Connect(const std::string& host,
                 uint16_t tcp_port = 7777,
                 uint16_t udp_port = 7778)
    {
        Disconnect();
        handle_ = gsr_connect(host.c_str(), tcp_port, udp_port);
        if (!handle_) return false;
        player_id_ = gsr_player_id(handle_);
        return true;
    }

    /** Disconnect from the server and release all resources. */
    void Disconnect() {
        if (handle_) {
            gsr_disconnect(handle_);
            handle_    = nullptr;
            player_id_ = 0;
        }
    }

    bool     IsConnected() const { return handle_ != nullptr; }
    uint32_t GetPlayerId()  const { return player_id_; }

    // -----------------------------------------------------------------------
    // Game lobby — creation
    // -----------------------------------------------------------------------

    /**
     * Create a public game lobby visible to everyone.
     *
     * The creator is automatically joined as the host.
     * Other players can discover it via ListPublicGames().
     *
     * @param name        Display name (case-insensitive for search, max 255 bytes).
     * @param max_players Maximum number of players allowed (1–255).
     * @return            Assigned game_id on success, 0 on failure.
     *                    Failure reasons: name already taken, invalid params.
     */
    uint64_t CreatePublicGame(const std::string& name, uint8_t max_players) {
        if (!handle_) return 0;
        return gsr_create_game(handle_, name.c_str(), 0, nullptr, max_players);
    }

    /**
     * Create a private game lobby discoverable only by the host email.
     *
     * The creator is automatically joined as the host.
     * Other players must call FindPrivateGame(email) to discover it.
     *
     * @param name        Display name.
     * @param host_email  Email address used as a lookup key (case-insensitive).
     * @param max_players Maximum number of players allowed (1–255).
     * @return            Assigned game_id on success, 0 on failure.
     */
    uint64_t CreatePrivateGame(const std::string& name,
                               const std::string& host_email,
                               uint8_t            max_players)
    {
        if (!handle_) return 0;
        return gsr_create_game(handle_, name.c_str(), 1, host_email.c_str(), max_players);
    }

    // -----------------------------------------------------------------------
    // Game lobby — discovery
    // -----------------------------------------------------------------------

    /**
     * List all public game lobbies that have not yet started.
     *
     * @param name_filter  Optional substring filter (case-insensitive).
     *                     Pass an empty string to list all public games.
     * @return             Vector of matching GameInfo entries.
     */
    std::vector<GameInfo> ListPublicGames(const std::string& name_filter = "") {
        uint8_t search_type = name_filter.empty() ? 0 : 1;
        return FindGamesRaw(search_type, name_filter);
    }

    /**
     * Find a private game lobby by the host's email address.
     *
     * Only lobby-phase (not yet started) games are returned.
     *
     * @param host_email  Email to search for (case-insensitive).
     * @return            GameInfo if found, std::nullopt otherwise.
     */
    std::optional<GameInfo> FindPrivateGame(const std::string& host_email) {
        auto results = FindGamesRaw(2, host_email);
        if (results.empty()) return std::nullopt;
        return results.front();
    }

    // -----------------------------------------------------------------------
    // Game lobby — joining and starting
    // -----------------------------------------------------------------------

    /**
     * Join an existing game lobby.
     *
     * Blocks until the server responds.
     *
     * @param game_id  ID obtained from ListPublicGames / FindPrivateGame / CreatePublicGame.
     * @return         true on success.
     *                 Failure reasons: game not found, game full, game already started.
     */
    bool JoinGame(uint64_t game_id) {
        if (!handle_) return false;
        return gsr_join_game(handle_, game_id) != 0;
    }

    /**
     * Start the game (host only).
     *
     * Once started:
     *   - The game is hidden from search results.
     *   - All players in the game receive a PACKET_GAME_STARTED (0x57) via PollNextPacket.
     *   - UDP state relaying becomes active.
     *
     * This call does not block. Poll for PACKET_GAME_STARTED to confirm the server
     * accepted the start request.
     *
     * If called by a non-host or when the game is not in the lobby phase,
     * the request is silently ignored by the server.
     */
    void StartGame() {
        if (handle_) gsr_start_game(handle_);
    }

    // -----------------------------------------------------------------------
    // State relay (active game)
    // -----------------------------------------------------------------------

    /**
     * Send a state update for the current frame.
     *
     * Only relayed by the server after the game has started.
     * `frame_id` must be monotonically increasing per sender.
     *
     * @param frame_id     Monotonically increasing sequence number.
     * @param objects      Array of changed object states.
     * @param object_count Number of elements in `objects`.
     * @return             true on success.
     */
    bool SendStateUpdate(uint64_t      frame_id,
                         const Object* objects,
                         uint16_t      object_count)
    {
        if (!handle_) return false;
        return gsr_send_state_update(
            handle_,
            frame_id,
            reinterpret_cast<const GsrObject*>(objects),
            object_count
        ) == 0;
    }

    /** Convenience overload for std::vector. */
    bool SendStateUpdate(uint64_t frame_id, const std::vector<Object>& objects) {
        return SendStateUpdate(frame_id,
                               objects.data(),
                               static_cast<uint16_t>(objects.size()));
    }

    /**
     * Poll for the next queued incoming packet.
     *
     * Non-blocking. Call in a loop until it returns false.
     *
     * Received packet types (inspect buf[1]):
     *   - PACKET_STATE_UPDATE  (0x01)  State from another player.
     *   - PACKET_PLAYER_JOINED (0x40)  Another player entered the lobby/game.
     *   - PACKET_PLAYER_LEFT   (0x41)  A player disconnected.
     *   - PACKET_GAME_STARTED  (0x57)  Host started — begin sending UDP state.
     *
     * Use the ParsePlayerId / ParseStateUpdateSenderId helpers to read the payload.
     *
     * @param out_packet  Filled with the raw packet bytes on success.
     * @return            true if a packet was dequeued, false if the queue is empty.
     */
    bool PollNextPacket(std::vector<uint8_t>& out_packet) {
        if (!handle_) return false;
        out_packet.resize(65536);
        int32_t n = gsr_next_packet(
            handle_,
            out_packet.data(),
            static_cast<uint32_t>(out_packet.size())
        );
        if (n <= 0) {
            out_packet.clear();
            return false;
        }
        out_packet.resize(static_cast<size_t>(n));
        return true;
    }

private:
    std::vector<GameInfo> FindGamesRaw(uint8_t search_type, const std::string& query) {
        if (!handle_) return {};
        uint16_t    count = 0;
        GsrGameInfo* raw  = gsr_find_games(handle_, search_type, query.c_str(), &count);
        if (!raw || count == 0) return {};

        std::vector<GameInfo> result;
        result.reserve(count);
        for (uint16_t i = 0; i < count; ++i) {
            result.push_back({
                raw[i].game_id,
                std::string(raw[i].name),
                raw[i].player_count,
                raw[i].max_players
            });
        }
        gsr_free_game_list(raw, count);
        return result;
    }

    GsrHandle* handle_;
    uint32_t   player_id_;
};

} // namespace Gsr
