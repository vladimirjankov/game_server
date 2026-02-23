#ifndef GSR_CLIENT_H
#define GSR_CLIENT_H

#include <cstdarg>
#include <cstdint>
#include <cstdlib>
#include <ostream>
#include <new>

/// Opaque handle returned by `gsr_connect`.
struct GsrHandle {
    uint8_t _private[0];
};

/// Summary of a game lobby returned by `gsr_find_games`.
struct GsrGameInfo {
    uint64_t game_id;
    /// Null-terminated display name (truncated to 127 chars if longer).
    char name[128];
    uint8_t player_count;
    uint8_t max_players;
};

/// An object whose state changed this frame.
///
/// The `payload` pointer must remain valid for the duration of the
/// `gsr_send_state_update` call.
struct GsrObject {
    /// Application-defined object category (e.g. player, item, projectile).
    uint16_t type_id;
    /// Unique instance identifier for this object in the game world.
    uint64_t instance_id;
    /// Pointer to the serialised object state.
    const uint8_t *payload;
    /// Length of `payload` in bytes.
    uint16_t payload_size;
};

extern "C" {

/// Connect to the relay server.
///
/// Returns a heap-allocated handle on success, or NULL on failure.
/// The caller must eventually call `gsr_disconnect` to free resources.
GsrHandle *gsr_connect(const char *server_host, uint16_t tcp_port, uint16_t udp_port);

/// Return the player_id assigned by the server for this connection.
///
/// Returns 0 if `handle` is NULL.
uint32_t gsr_player_id(const GsrHandle *handle);

/// Disconnect from the server and free all resources.
///
/// The handle must not be used after this call.
void gsr_disconnect(GsrHandle *handle);

/// Create a new game lobby and block until the server responds.
///
/// - `name`: null-terminated game name (case-insensitive for search).
/// - `is_private`: 0 = public, 1 = private.
/// - `email`: null-terminated host email; only required when `is_private == 1`.
/// - `max_players`: maximum number of players (must be > 0).
///
/// Returns the assigned `game_id` on success, or `0` on failure.
uint64_t gsr_create_game(GsrHandle *handle,
                         const char *name,
                         uint8_t is_private,
                         const char *email,
                         uint8_t max_players);

/// Search for game lobbies and block until the server responds.
///
/// - `search_type`: 0 = list all public, 1 = public by name substring, 2 = private by email.
/// - `query`: null-terminated search string (ignored when `search_type == 0`).
/// - `out_count`: set to the number of results returned.
///
/// Returns a heap-allocated array of `GsrGameInfo` that the caller must free
/// with `gsr_free_game_list(result, *out_count)`.  Returns NULL on error.
GsrGameInfo *gsr_find_games(GsrHandle *handle,
                            uint8_t search_type,
                            const char *query,
                            uint16_t *out_count);

/// Free the array returned by `gsr_find_games`.
///
/// Pass the same `count` that was written into `*out_count`.
void gsr_free_game_list(GsrGameInfo *list, uint16_t count);

/// Join a game lobby by its id and block until the server responds.
///
/// Returns `1` on success, `0` on failure.
uint8_t gsr_join_game(GsrHandle *handle, uint64_t game_id);

/// Start the game (caller must be the host).
///
/// The server will broadcast a `GameStarted` (0x57) packet to all players in
/// the game, which can be polled via `gsr_next_packet`.  This function does
/// not block for a response.
void gsr_start_game(GsrHandle *handle);

/// Send a state update for the current frame.
///
/// # Returns
/// `0` on success, `-1` on error (NULL handle or send failure).
int gsr_send_state_update(GsrHandle *handle,
                          uint64_t frame_id,
                          const GsrObject *objects,
                          uint16_t object_count);

/// Return the number of packets currently queued in the receive buffer.
///
/// Callers should loop `gsr_next_packet` until it returns 0.
uint32_t gsr_pending_packet_count(const GsrHandle *handle);

/// Copy the next queued packet into `out_buf`.
///
/// The packet type is identified by `out_buf[1]`:
/// - `0x01` StateUpdate (from another player)
/// - `0x40` PlayerJoined
/// - `0x41` PlayerLeft
/// - `0x57` GameStarted
///
/// # Returns
/// - `> 0`: bytes written.
/// - `0`: queue empty.
/// - `-1`: NULL handle/buffer, or buffer too small.
int gsr_next_packet(GsrHandle *handle, uint8_t *out_buf, uint32_t buf_size);

}  // extern "C"

#endif  // GSR_CLIENT_H
