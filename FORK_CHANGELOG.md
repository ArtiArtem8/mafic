# Mafic Fork Updates

Changes in `maintained/lavalink-v4` since upstream
[Mafic 2.11.0](https://github.com/ooliver1/mafic/commit/a8c923f51f525b1ec553d2bfdb90871d95f8b641).
Dates follow Git history. Related code, test and documentation commits are grouped
into one entry, with links to the original changes.

## December 4, 2026

[Changes](https://github.com/ArtiArtem8/mafic/compare/ec4f074...d2cf371)

- Reuse the last Lavalink v4 session ID on every WebSocket attempt, including
  retries within `connect()`
  - Use the configured `resuming_session_id` until the first `ready`
  - Keep `Node.session_id` across disconnects
- Added `Node.resumed` to report a resumed (`True`) or new (`False`) session
  after player synchronization, or `None` while the node is unavailable
- Added regression tests for session resumption, expired sessions and retries

## November 6, 2026

[Changes](https://github.com/ArtiArtem8/mafic/compare/b70bb4c...ec4f074)

- `NodePool.remove_node()` rejects nodes belonging to another client
- `NodePool.close()` waits for all nodes even after caller cancellation; if a
  node fails to close, the client stays bound so closing can be retried
- The client retains its pool until successful close, even if the application
  loses its reference; `pool_for(client)` recovers it. `closing`,
  `managed_nodes` and `failed_nodes` expose shutdown state for recovery
- A closed pool clears its node mapping and can be reused while its client is
  free; an older pool cannot operate after a new pool claims that client
- Conflicting node labels are rejected before connecting; the same node can be
  re-added after its own close. Pool close waits for in-flight node creation,
  addition and removal, and rejects new node operations until it finishes
- **Breaking:** `label_to_node` is a read-only live view; change the pool with
  `add_node()` and `remove_node()` instead of mutating the mapping
- Failed or cancelled `create_node()` closes its internally owned session and
  leaves a caller-supplied session open
- Failed HTTP-session or WebSocket shutdown is reported and retained for retry;
  the node remains quiesced until its owned resources close successfully
- Empty-pool selection consistently raises `NoNodesAvailable`
- Queued player updates follow a committed transfer and validate against the
  target node's Lavalink version
- Release a stale voice owner after a foreign protocol replaces it; preserve
  unknown DELETE outcomes after transfer cancellation without marking locally
  rejected requests as unknown
- Skip restoration with a warning when a fetched guild has no bot voice state
- Use one timeout for the Discord join request and readiness wait

## November 3, 2026

[Changes](https://github.com/ArtiArtem8/mafic/compare/089d409...b70bb4c)

- Added `Node.quiesce()` for a planned stop of the node transport that keeps
  the HTTP API usable for transfers and deletes; a quiesced node refuses
  `connect()` with `NodeQuiesced` until `close()` resets it
- `NodePool.remove_node()` now quiesces the node before snapshotting players,
  so removal owns the whole teardown and no reconnect can register a player
  into a node that is already leaving the pool
- `NodePool.nodes`, `NodePool.label_to_node`, `NodePool.get_node()` and
  `NodePool.get_random_node()` are instance members: node state, strategies
  and the client binding no longer leak between pools
  - **Breaking:** class-level access such as `NodePool.nodes` no longer works;
    keep a pool instance and use it instead
  - Each Discord client has one active pool; `NodePoolAlreadyBound` is raised
    instead of silently replacing it, and `close()` releases the client
  - `pool_for(client)` resolves the active pool of one client
  - `NodePool.add_node()` rejects a node that belongs to another client
- A player without an assigned node no longer borrows a node from another
  client: `Player.node` raises `NoNodesAvailable` instead of selecting a
  global fallback
- Ordered internal voice operations per client and guild across player generations
- Kept failed or cancelled remote mutations as unresolved when their outcome is
  unknown; a late request may still take effect
- Rechecked ownership after guild lookup and before teardown sends a player DELETE
- Avoided duplicate asyncio error reports for cancelled cleanup waiters on Python 3.14
- Added configurable `http_timeout` for internally created node sessions
  - `None` keeps aiohttp's real session defaults (`total=300`, `sock_connect=30`)
  - `ClientTimeout(total=None)` explicitly disables the total deadline
  - A caller-supplied session remains caller-owned and is not closed by the node
- Made `Node.close()` a single owned operation
  - Repeated and cancelled callers share one teardown
  - An internally owned HTTP session is aborted before waiting for reconnect
  - A planned close cannot publish another unavailable event or reconnect
  - The node may be connected again after close completes
- Made `NodePool.remove_node()` all-settled and cancellation-safe
  - Concurrent removals of one node instance share one operation
  - A replacement registered under the same label is a distinct node
  - A successful transfer is preserved; a failed transfer cleans only its source
  - A player that already left the source is not transferred again
  - Local removal matches the exact player, not only its guild id
  - A replaced Discord voice client is never disconnected
  - Source-owned player teardown finishes before the node closes; teardown
    owned by another node is not awaited
- Added `Player.disconnect_started` and `Player.wait_for_disconnect()`
- Added `Player.transfer_to(expected_source=...)`, which returns `False` when
  the source node no longer owns the player
- A player replaced while disconnect waits on its ownership lock keeps its new
  node mapping and Discord adapter
- Added regression tests for hung REST teardown, cancellation, concurrent removal,
  node replacement, ownership races, external sessions, replacement voice clients
  and lifecycle task ownership

## November 1, 2026

[Changes](https://github.com/ArtiArtem8/mafic/compare/23de661...818a0c8)

- Fixed a closed or failed websocket leaving the node available with its old session
- Fixed connection attempts continuing without a socket and publishing ready early
- Retried transient handshake failures; other handshake errors now reach the caller
- Made `close()` cancel and join listener, message and reconnect tasks
- Added node lifecycle regression tests

## October 14, 2026

[Changes](https://github.com/ArtiArtem8/mafic/compare/87224fb...96dfa48)

- Fixed REST snapshots overwriting live playback position after seeking
- Fixed later pause, resume and volume responses restoring the pre-seek position
- Fixed live voice connection state being overwritten by REST snapshots
- Kept REST state authoritative when restoring players or transferring to a new node
- Added regression tests for websocket/REST ordering, resume and transfer state
- Added this fork changelog and simplified the README to show the main fork changes
- Updated Player API documentation for position, playback identity and voice readiness

## October 13, 2026

[Changes](https://github.com/ArtiArtem8/mafic/compare/62b7113...87224fb)

- Added readonly `Player.reported_position` for the last accepted server position
- Fixed playback position drifting when the system clock changes
- Fixed playback position advancing while paused, disconnected or without a track
- Fixed position and its time baseline after play, pause, seek, resume and restoration
- Fixed a null track in REST responses leaving the old track active
- Added a unique `userData.__mafic_playback_id` to each new Lavalink v4 launch
  - Preserves caller metadata without modifying input dictionaries
  - Keeps the accepted server launch when `noReplace` prevents replacement
  - Preserves the launch ID during transfer
- Fixed delayed and duplicate track-end events clearing newer playback of the same track
  - Old events still reach listeners; `REPLACED` keeps the current track
  - Restored v4 players without an ID confirm ambiguous endings through REST
  - Disconnect cancels pending confirmation; v3 keeps its existing event behavior
- Fixed REST responses restoring playback that had already ended
- Fixed responses from an old node or playback operation updating a newer session
- Fixed initial voice callbacks ignoring an explicitly assigned node
- Removed obsolete playback bookkeeping
- Added regression tests for playback identity, position and both initial callback orders

## September 14, 2026

[Changes](https://github.com/ArtiArtem8/mafic/compare/dc118ca...62b7113)

- Added `Player.assigned_node` to inspect node ownership without selecting a fallback
- Added `Player.move_to()` for voice and stage channels in the same guild
  - Waits for the matching voice-state update
  - Serializes concurrent moves and rechecks queued requests
  - Keeps later moves usable after a timeout, cancellation or failed request
- Added `Player.transfer_to()` to preserve playback when moving between nodes
  - Restores track, position, pause state, volume and filters from the source node
  - Supports transfers between Lavalink 3.7 and 4.2; v3 cannot preserve `userData`
  - Prepares the target before changing ownership and cleans up failed preparation
  - Keeps the target after a committed transfer even if old-node cleanup fails
- Fixed races between voice-state updates, voice-server updates, moves and transfers
- Fixed node registration and voice credentials becoming inconsistent during migration
- Fixed target preparation events changing the player before transfer commits
- Fixed transfers completing after disconnect was requested
- Made disconnect terminal and shared its cleanup across concurrent callers
- Fixed cancellation interrupting voice teardown or committed transfer cleanup
- Fixed late voice callbacks recreating a disconnected player
- Added transfer, callback-ordering, cancellation and disconnect regression tests
- Added an opt-in Discord voice lifecycle probe and documented its live findings
- Documented the distinction between node ownership and voice transport readiness

## September 11, 2026

[Changes](https://github.com/ArtiArtem8/mafic/compare/80fc611...dc118ca)

- Updated supported Python versions to 3.12–3.14
- Updated runtime dependencies, formatters, linters and pre-commit hooks
- Added a Poetry lockfile and separate dependency groups for each Discord library
- Added the required `voice` extra for py-cord
- Added CI tests for discord.py, nextcord, disnake and py-cord in isolated environments
- Added import, unit-test and slots checks across all supported Python versions
- Updated Pyright checks and fixed the fork's type diagnostics
- Added CI integration testing against the exact Lavalink 4.2.2 release
- Updated CodeQL, dependency review, publishing and documentation build workflows
- Updated installation links to use the maintained fork and clarified the upstream PyPI package
- Documented development setup, compatibility checks and integration testing

## September 10, 2026

[Changes](https://github.com/ArtiArtem8/mafic/compare/a8c923f...80fc611)

- Added `Track.plugin_info` and `Track.user_data` for Lavalink v4 metadata
- Preserved metadata through track decoding, playlists, events and player updates
- Added `user_data` to player play/update operations and node updates
  - Copies caller mappings and preserves existing track metadata when omitted
  - Rejects unsupported metadata updates on Lavalink v3
- Updated v4 Update Player requests to use the nested `track` payload
- Added explicit `end_time=None` support to clear an existing end time
- Updated restored player state to read position, connectivity and ping from `state`
- Fixed voice updates not being sent when moving channels without a session ID change
- Fixed lowercase v4 `replaced` events clearing the current track
- Added plugin filter configuration, serialization, comparison and merge support
- Fixed zero volume being dropped during filter serialization and merging
- Fixed in-place filter merge operators returning `None`
- Fixed plugin lookup to use `/v4/info` for v4 and `/plugins` for v3
- Fixed disabled route planners failing on empty responses
- Fixed failing-address fields and converted their timestamps from milliseconds
- Updated CPU load types to preserve fractional values
- Preserved nullable exception messages and Lavalink cause stack traces
- Updated protocol types for JSON metadata, voice state, empty search results and version data
- Recognized Lavalink 4.2 without an unsupported-version warning
- Fixed runtime typing imports while retaining the then-supported Python 3.8 contract
- Added regression tests for metadata, payloads, filters, exceptions and protocol compatibility
- Added an opt-in Lavalink smoke test using real Mafic serialization and an exact server version
- Updated track, event, exception and compatibility documentation
