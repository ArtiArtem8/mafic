"""Regression tests for node transport loss, retries and shutdown."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import gc
import weakref
from typing import TYPE_CHECKING, cast
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

import aiohttp
from aiohttp import web
from aiohttp.test_utils import TestServer

from mafic.__libraries import Client, Guild, VoiceChannel
from mafic.errors import NodeAlreadyConnected, NodePoolAlreadyBound, NodeQuiesced
from mafic.node import Node
from mafic.player import Player
from mafic.pool import NodePool, pool_for
from mafic.track import Track

from .test_track import track_payload

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine
    from typing import Any


class NodeLifecycleTests(IsolatedAsyncioTestCase):
    """Exercise the real client against a local Lavalink protocol fixture."""

    async def asyncSetUp(self) -> None:
        """Start a disposable HTTP/WebSocket server without Discord credentials."""
        self.accept_connections = True
        self.send_ready = True
        self.hold_players = False
        self.hold_delete = False
        self.hold_first_configure = False
        self.configure_calls = 0
        self.session_players: dict[str, list[dict[str, str]]] = {}
        self.expired_sessions: set[str] = set()
        self.resume_headers: list[str | None] = []
        self.pending_events: list[dict[str, object]] = []
        self.deleted_players: list[int] = []
        self.track_ended = asyncio.Event()
        self.configure_started = asyncio.Event()
        self.release_configure = asyncio.Event()
        self.players_requested = asyncio.Event()
        self.release_players = asyncio.Event()
        self.delete_started = asyncio.Event()
        self.release_delete = asyncio.Event()
        self.hang_started = asyncio.Event()
        self.release_hang = asyncio.Event()
        self.attempts: asyncio.Queue[None] = asyncio.Queue()
        self.events: asyncio.Queue[str] = asyncio.Queue()
        self.retries: asyncio.Queue[None] = asyncio.Queue()
        self.retry_permits: asyncio.Queue[None] = asyncio.Queue()
        self.sockets: list[web.WebSocketResponse] = []
        self.sessions: set[str] = set()
        self.player_sessions: list[str] = []
        app = web.Application()
        app.router.add_get("/version", self.version)
        app.router.add_get("/v4/websocket", self.websocket)
        app.router.add_patch("/v4/sessions/{session}", self.configure)
        app.router.add_get("/v4/sessions/{session}/players", self.players)
        app.router.add_delete(
            "/v4/sessions/{session}/players/{guild_id}", self.delete_player
        )
        app.router.add_get(
            "/v4/sessions/{session}/players/{guild_id}", self.hang_player
        )
        self.server = TestServer(app)
        await self.server.start_server()
        self.client = Mock(spec=Client)
        self.client.user = Mock(id=123)
        self.client.is_closed.return_value = False
        self.client.wait_until_ready = AsyncMock()

        def dispatch(event: str, _: Node[Client]) -> None:
            if event in ("node_ready", "node_unavailable"):
                self.events.put_nowait(event)
            elif event == "track_end":
                self.track_ended.set()

        self.client.dispatch.side_effect = dispatch
        self.node = self.make_node(label="test")
        self.sleep_patch = patch("mafic.node.sleep", side_effect=self.retry_sleep)
        self.sleep_patch.start()
        self.addCleanup(self.sleep_patch.stop)

    def make_node(
        self, *, label: str, resuming_session_id: str | None = None
    ) -> Node[Client]:
        """Create a node for the fixture server."""
        return Node(
            host=self.server.host,
            port=cast("int", self.server.make_url("/").port),
            label=label,
            password="test-password",  # noqa: S106
            client=cast("Client", self.client),
            timeout=1,
            resuming_session_id=resuming_session_id,
        )

    async def asyncTearDown(self) -> None:
        """Ensure a failed test cannot leave reconnect tasks or sockets running."""
        self.release_players.set()
        self.release_delete.set()
        self.release_hang.set()
        self.release_configure.set()
        await self.node.close()
        await self.server.close()

    async def version(self, _: web.Request) -> web.Response:
        """Return the version expected by this fork."""
        return web.Response(text="4.2.2")

    async def websocket(self, request: web.Request) -> web.WebSocketResponse:
        """Resume the offered session, or create a new one, without credentials."""
        offered = request.headers.get("Session-Id")
        self.resume_headers.append(offered)
        if not self.accept_connections:
            self.attempts.put_nowait(None)
            raise web.HTTPServiceUnavailable
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        self.sockets.append(ws)
        if (
            offered is not None
            and offered in self.sessions
            and offered not in self.expired_sessions
        ):
            session_id = offered
            resumed = True
        else:
            session_id = f"session-{len(self.sockets)}"
            self.sessions.add(session_id)
            resumed = False
        self.attempts.put_nowait(None)
        if self.send_ready:
            await ws.send_json(
                {"op": "ready", "resumed": resumed, "sessionId": session_id}
            )
            for payload in self.pending_events:
                await ws.send_json(payload)
        async for _ in ws:
            pass
        return ws

    async def configure(self, request: web.Request) -> web.Response:
        """Accept resuming configuration only for a live session."""
        if request.match_info["session"] not in self.sessions:
            raise web.HTTPNotFound(text="Session not found")
        self.configure_calls += 1
        self.configure_started.set()
        if self.hold_first_configure and self.configure_calls == 1:
            await self.release_configure.wait()
        return web.json_response({"resuming": True, "timeout": 60})

    async def players(self, request: web.Request) -> web.Response:
        """Return the players the server still has for this session."""
        session_id = request.match_info["session"]
        self.player_sessions.append(session_id)
        self.players_requested.set()
        if self.hold_players:
            await self.release_players.wait()
        if session_id not in self.sessions or session_id in self.expired_sessions:
            raise web.HTTPNotFound(text="Session not found")
        return web.json_response(self.session_players.get(session_id, []))

    async def delete_player(self, request: web.Request) -> web.Response:
        """Hold a player destruction request until the test releases it."""
        self.deleted_players.append(int(request.match_info["guild_id"]))
        self.delete_started.set()
        if self.hold_delete:
            await self.release_delete.wait()
        return web.Response(status=204)

    async def hang_player(self, _request: web.Request) -> web.Response:
        """Accept one player read and never answer until the test releases it."""
        self.hang_started.set()
        await self.release_hang.wait()
        return web.json_response({})

    def attach_player(self) -> Player[Client]:
        """Attach a real player so reconnects have something to clean up."""
        guild = Mock(spec=Guild, id=1)
        guild.change_voice_state = AsyncMock()
        channel = Mock(spec=VoiceChannel, id=10, guild=guild)
        channel._get_voice_client_key.return_value = (1, None)
        self.client._connection = Mock()
        player = Player(
            cast("Client", self.client),
            cast("VoiceChannel", channel),
            node=self.node,
        )
        player._session_id = "discord-session"
        player._server_state = {
            "guild_id": 1,
            "endpoint": "voice.example.com",
            "token": "token",
        }
        player._connected = True
        guild.voice_client = player
        self.node.add_player(1, player)
        return player

    async def pending_message(self) -> None:
        """Represent an old connection's message handler awaiting I/O."""
        await asyncio.Event().wait()

    async def retry_sleep(self, _: float) -> None:
        """Control retries with gates instead of timing-dependent sleeps."""
        self.retries.put_nowait(None)
        await self.retry_permits.get()

    async def next_event(self, expected: str) -> None:
        """Wait for exactly the next dispatched lifecycle event."""
        self.assertEqual(await asyncio.wait_for(self.events.get(), 2), expected)

    async def allow_retry(self) -> None:
        """Release one backoff wait."""
        await asyncio.wait_for(self.retries.get(), 2)
        self.retry_permits.put_nowait(None)

    async def test_restart_retries_until_server_returns(self) -> None:
        """A real CLOSE frame clears availability and retries past a failed attempt."""
        await self.node.connect()
        await self.next_event("node_ready")
        await self.attempts.get()
        self.sessions.clear()
        self.accept_connections = False
        await self.sockets[0].close(code=1001)
        await self.next_event("node_unavailable")
        self.assertFalse(self.node.available)
        self.assertFalse(self.node._event_queue.is_set())
        await self.allow_retry()
        await asyncio.wait_for(self.attempts.get(), 2)
        await asyncio.wait_for(self.retries.get(), 2)
        self.assertFalse(self.node.available)
        self.assertTrue(self.events.empty())
        self.accept_connections = True
        self.retry_permits.put_nowait(None)
        await self.next_event("node_ready")
        self.assertTrue(self.node.available)
        self.assertEqual(self.node.session_id, "session-2")
        await self.node.sync_players()
        self.assertEqual(self.player_sessions, ["session-1", "session-2", "session-2"])

    async def test_create_node_failure_closes_internal_session(self) -> None:
        """A failed create must not strand a session owned by its hidden node."""
        pool = NodePool(cast("Client", self.client))
        self.addAsyncCleanup(pool.close)
        sessions: list[aiohttp.ClientSession] = []

        async def capture_session(_node: Node[Client]) -> aiohttp.ClientSession:
            session = aiohttp.ClientSession()
            sessions.append(session)
            self.addAsyncCleanup(session.close)
            return session

        with (
            patch.object(Node, "_create_session", capture_session),
            patch.object(
                Node, "_check_version", new=AsyncMock(side_effect=RuntimeError("bad"))
            ),
            self.assertRaisesRegex(RuntimeError, "bad"),
        ):
            await pool.create_node(
                host=self.server.host,
                port=cast("int", self.server.make_url("/").port),
                label="failed",
                password="test-password",  # noqa: S106
            )

        self.assertEqual(len(sessions), 1)
        self.assertTrue(sessions[0].closed)
        self.assertEqual(pool.nodes, [])

    async def test_create_node_failure_preserves_external_session(self) -> None:
        """A failed create never closes the caller's session."""
        pool = NodePool(cast("Client", self.client))
        self.addAsyncCleanup(pool.close)
        async with aiohttp.ClientSession() as session:
            with (
                patch.object(
                    Node,
                    "_check_version",
                    new=AsyncMock(side_effect=RuntimeError("bad")),
                ),
                self.assertRaisesRegex(RuntimeError, "bad"),
            ):
                await pool.create_node(
                    host=self.server.host,
                    port=cast("int", self.server.make_url("/").port),
                    label="failed",
                    password="test-password",  # noqa: S106
                    session=session,
                )

            self.assertFalse(session.closed)
            self.assertEqual(pool.nodes, [])

    async def test_cancelled_create_node_closes_internal_session(self) -> None:
        """Cancellation also closes the session of an unregistered node."""
        pool = NodePool(cast("Client", self.client))
        self.addAsyncCleanup(pool.close)
        sessions: list[aiohttp.ClientSession] = []
        entered = asyncio.Event()

        async def capture_session(_node: Node[Client]) -> aiohttp.ClientSession:
            session = aiohttp.ClientSession()
            sessions.append(session)
            self.addAsyncCleanup(session.close)
            return session

        async def check_version(_node: Node[Client]) -> int:
            entered.set()
            await asyncio.Event().wait()
            return 4

        with (
            patch.object(Node, "_create_session", capture_session),
            patch.object(Node, "_check_version", check_version),
        ):
            creating = asyncio.create_task(
                pool.create_node(
                    host=self.server.host,
                    port=cast("int", self.server.make_url("/").port),
                    label="cancelled",
                    password="test-password",  # noqa: S106
                )
            )
            await asyncio.wait_for(entered.wait(), 2)
            creating.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await creating

        self.assertEqual(len(sessions), 1)
        self.assertTrue(sessions[0].closed)
        self.assertEqual(pool.nodes, [])

    async def test_pool_remains_bound_during_failed_create_cleanup(self) -> None:
        """Pool close cannot overtake cleanup of an unregistered node."""
        pool = NodePool(cast("Client", self.client))
        entered, release = asyncio.Event(), asyncio.Event()

        async def slow_close(_node: Node[Client]) -> None:
            entered.set()
            await release.wait()

        with (
            patch.object(
                Node, "connect", new=AsyncMock(side_effect=RuntimeError("bad"))
            ),
            patch.object(Node, "close", slow_close),
        ):
            creating = asyncio.create_task(
                pool.create_node(
                    host=self.server.host,
                    port=cast("int", self.server.make_url("/").port),
                    label="failed",
                    password="test-password",  # noqa: S106
                )
            )
            closing: asyncio.Task[None] | None = None
            try:
                await asyncio.wait_for(entered.wait(), 2)
                closing = asyncio.create_task(pool.close())
                await asyncio.sleep(0)
                self.assertFalse(closing.done())
                self.assertIs(pool_for(self.client), pool)
                self.assertTrue(pool.closing)
                self.assertEqual(
                    [node.label for node in pool.managed_nodes], ["failed"]
                )
                release.set()
                with self.assertRaisesRegex(RuntimeError, "bad"):
                    await creating
                await asyncio.wait_for(closing, 2)
                self.assertIsNone(pool_for(self.client))
            finally:
                release.set()
                await asyncio.gather(creating, return_exceptions=True)
                if closing is not None:
                    await asyncio.gather(closing, return_exceptions=True)

        await pool.close()

    async def test_pool_retries_cleanup_of_a_failed_creation(self) -> None:
        """An unreturned node stays owned when its first cleanup fails."""
        pool = NodePool(cast("Client", self.client))
        attempts = 0

        async def fail_once(_node: Node[Client]) -> None:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                msg = "cleanup failed"
                raise RuntimeError(msg)

        with (
            patch.object(
                Node,
                "connect",
                new=AsyncMock(side_effect=RuntimeError("connect failed")),
            ),
            patch.object(Node, "close", fail_once),
            self.assertLogs("mafic.pool", level="ERROR"),
        ):
            with self.assertRaisesRegex(RuntimeError, "connect failed"):
                await pool.create_node(
                    host=self.server.host,
                    port=cast("int", self.server.make_url("/").port),
                    label="failed",
                    password="test-password",  # noqa: S106
                )
            self.assertIs(pool_for(self.client), pool)
            await pool.close()

        self.assertEqual(attempts, 2)
        self.assertIsNone(pool_for(self.client))

    async def test_failed_owned_session_close_keeps_node_for_retry(self) -> None:
        """A failed HTTP session close cannot be reported as a closed pool."""
        pool = NodePool(cast("Client", self.client))
        await pool.add_node(self.node)
        session: aiohttp.ClientSession = cast("Any", self.node)._Node__session
        original_close = aiohttp.ClientSession.close
        failed = False

        async def fail_once(candidate: aiohttp.ClientSession) -> None:
            nonlocal failed
            if candidate is session and not failed:
                failed = True
                msg = "session close failed"
                raise OSError(msg)
            await original_close(candidate)

        try:
            with patch.object(aiohttp.ClientSession, "close", new=fail_once):
                with self.assertRaisesRegex(OSError, "session close failed"):
                    await pool.close()
                self.assertFalse(session.closed)
                self.assertIsNone(self.node._ws)
                self.assertFalse(self.node.available)
                self.assertIs(pool_for(self.client), pool)
                self.assertIn(self.node, pool.failed_nodes)
                with self.assertRaises(NodeQuiesced):
                    await self.node.connect()

                await pool.close()
                self.assertTrue(session.closed)
                self.assertIsNone(pool_for(self.client))
        finally:
            await original_close(session)
            if pool_for(self.client) is pool:
                await pool.close()

    async def test_session_close_that_leaves_session_open_is_retryable(self) -> None:
        """A no-op session close is not a confirmed resource release."""
        pool = NodePool(cast("Client", self.client))
        await pool.add_node(self.node)
        session: aiohttp.ClientSession = cast("Any", self.node)._Node__session
        original_close = aiohttp.ClientSession.close
        failed = False

        async def skip_once(candidate: aiohttp.ClientSession) -> None:
            nonlocal failed
            if candidate is session and not failed:
                failed = True
                return
            await original_close(candidate)

        try:
            with patch.object(aiohttp.ClientSession, "close", new=skip_once):
                with self.assertRaisesRegex(RuntimeError, "session did not close"):
                    await pool.close()
                self.assertFalse(session.closed)
                self.assertIs(pool_for(self.client), pool)
                self.assertIn(self.node, pool.failed_nodes)
                await pool.close()
                self.assertTrue(session.closed)
        finally:
            await original_close(session)
            if pool_for(self.client) is pool:
                await pool.close()

    async def test_failed_websocket_close_with_external_session_is_retryable(
        self,
    ) -> None:
        """The pool retains an unclosed websocket even on a caller-owned session."""
        pool = NodePool(cast("Client", self.client))
        session = aiohttp.ClientSession()
        node = Node(
            host=self.server.host,
            port=cast("int", self.server.make_url("/").port),
            label="external",
            password="test-password",  # noqa: S106
            client=cast("Client", self.client),
            session=session,
        )
        await pool.add_node(node)
        ws = node._ws
        if ws is None:
            self.fail("Node did not open a websocket.")
        original_close = aiohttp.ClientWebSocketResponse.close
        failed = False

        async def fail_once(
            candidate: aiohttp.ClientWebSocketResponse,
            *,
            code: int = aiohttp.WSCloseCode.OK,
            message: bytes = b"",
        ) -> bool:
            nonlocal failed
            if candidate is ws and not failed:
                failed = True
                msg = "websocket close failed"
                raise OSError(msg)
            return await original_close(candidate, code=code, message=message)

        try:
            with patch.object(aiohttp.ClientWebSocketResponse, "close", new=fail_once):
                with self.assertRaisesRegex(OSError, "websocket close failed"):
                    await pool.close()
                self.assertFalse(ws.closed)
                self.assertFalse(session.closed)
                self.assertIs(pool_for(self.client), pool)
                self.assertIn(node, pool.failed_nodes)
                with self.assertRaises(NodeQuiesced):
                    await node.connect()

                await pool.close()
                self.assertTrue(ws.closed)
                self.assertFalse(session.closed)
                self.assertIsNone(pool_for(self.client))
        finally:
            await original_close(ws)
            await session.close()
            if pool_for(self.client) is pool:
                await pool.close()

    async def test_pool_can_readd_same_node_after_node_close(self) -> None:
        """A node closed directly can reconnect without leaving its pool first."""
        pool = NodePool(cast("Client", self.client))
        try:
            await pool.add_node(self.node)
            await self.node.close()
            await pool.add_node(self.node)

            self.assertIs(pool.label_to_node["test"], self.node)
            self.assertTrue(self.node.available)
        finally:
            await pool.close()

    async def test_connected_node_remains_owned_if_pool_reference_is_lost(self) -> None:
        """A live websocket cannot be orphaned by dropping the pool reference."""
        pool = NodePool(cast("Client", self.client))
        await pool.add_node(self.node)
        pool_ref = weakref.ref(pool)
        del pool
        gc.collect()

        recovered = pool_for(self.client)
        self.assertIsNotNone(recovered)
        self.assertIs(recovered, pool_ref())
        self.assertTrue(self.node.available)
        with self.assertRaises(NodePoolAlreadyBound):
            NodePool(cast("Client", self.client))
        if recovered is not None:
            await recovered.close()
        self.assertFalse(self.node.available)
        self.assertIsNone(pool_for(self.client))

    async def test_pool_close_waits_for_a_hung_player_delete(self) -> None:
        """A caller may stop waiting without abandoning an owned removal."""
        pool = NodePool(cast("Client", self.client))
        await pool.add_node(self.node)
        player = self.attach_player()
        player._take_ownership()
        self.hold_delete = True
        removing = asyncio.create_task(
            pool.remove_node(self.node, transfer_players=False)
        )
        first: asyncio.Task[None] | None = None
        second: asyncio.Task[None] | None = None
        try:
            await asyncio.wait_for(self.delete_started.wait(), 2)
            self.assertTrue(self.sockets[0].closed)
            first = asyncio.create_task(pool.close())
            second = asyncio.create_task(pool.close())
            await asyncio.sleep(0)
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(asyncio.shield(first), 0.05)
            self.assertFalse(first.done())
            self.assertFalse(second.done())
            self.assertIs(pool_for(self.client), pool)
            with self.assertRaisesRegex(RuntimeError, "closing"):
                await pool.add_node(self.node)

            first.cancel()
            await asyncio.sleep(0)
            self.assertFalse(first.done())
            self.release_delete.set()
            await asyncio.wait_for(removing, 2)
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(first, 2)
            await asyncio.wait_for(second, 2)
            self.assertIsNone(pool_for(self.client))
            self.assertFalse(self.node.available)
        finally:
            self.release_delete.set()
            await asyncio.gather(removing, return_exceptions=True)
            if first is not None:
                await asyncio.gather(first, return_exceptions=True)
            if second is not None:
                await asyncio.gather(second, return_exceptions=True)
            if pool_for(self.client) is pool:
                await pool.close()

    async def test_node_ready_handler_can_start_pool_close(self) -> None:
        """An independent event handler may close while add_node completes."""
        pool = NodePool(cast("Client", self.client))
        closers: list[asyncio.Task[None]] = []
        entered, release = asyncio.Event(), asyncio.Event()
        original_connect = self.node.connect

        def dispatch(event: str, _node: Node[Client]) -> None:
            if event == "node_ready":
                closers.append(asyncio.create_task(pool.close()))

        async def gated_connect(
            _node: Node[Client], *, player_cls: type[Player[Client]] | None = None
        ) -> None:
            await original_connect(player_cls=player_cls)
            entered.set()
            await release.wait()

        self.client.dispatch.side_effect = dispatch
        with patch.object(Node, "connect", new=gated_connect):
            adding = asyncio.create_task(pool.add_node(self.node))
            try:
                await asyncio.wait_for(entered.wait(), 2)
                self.assertEqual(len(closers), 1)
                self.assertFalse(adding.done())
                self.assertFalse(closers[0].done())
                self.assertIs(pool_for(self.client), pool)
                release.set()
                await asyncio.wait_for(asyncio.shield(adding), 2)
                await asyncio.wait_for(asyncio.shield(closers[0]), 2)
                self.assertFalse(self.node.available)
                self.assertIsNone(pool_for(self.client))
            finally:
                release.set()
                if any(not closer.done() for closer in closers) and pool._close_task:
                    pool._close_task.cancel()
                await asyncio.gather(adding, *closers, return_exceptions=True)
                if pool_for(self.client) is pool:
                    await pool.close()

    async def test_recovered_pool_exposes_node_to_unblock_hung_removal(self) -> None:
        """An operator can find and close a node whose DELETE is stuck."""
        pool = NodePool(cast("Client", self.client))
        await pool.add_node(self.node)
        player = self.attach_player()
        player._take_ownership()
        self.hold_delete = True
        removing = asyncio.create_task(
            pool.remove_node(self.node, transfer_players=False)
        )
        closing: asyncio.Task[None] | None = None
        aborting: asyncio.Task[None] | None = None
        try:
            await asyncio.wait_for(self.delete_started.wait(), 2)
            closing = asyncio.create_task(pool.close())
            await asyncio.sleep(0)
            del pool
            recovered = pool_for(self.client)
            self.assertIsNotNone(recovered)
            if recovered is None:
                self.fail("The closing pool could not be recovered.")
            self.assertTrue(recovered.closing)
            self.assertIn(self.node, recovered.managed_nodes)
            self.assertEqual(recovered.label_to_node, {})

            aborting = asyncio.create_task(self.node.close())
            await asyncio.wait_for(asyncio.shield(aborting), 2)
            await asyncio.wait_for(asyncio.shield(removing), 2)
            await asyncio.wait_for(asyncio.shield(closing), 2)
            self.assertGreaterEqual(player._coordinator.remote_unknown, 1)
            self.assertIsNone(pool_for(self.client))
        finally:
            self.release_delete.set()
            await asyncio.gather(removing, return_exceptions=True)
            if aborting is not None:
                await asyncio.gather(aborting, return_exceptions=True)
            if closing is not None:
                await asyncio.gather(closing, return_exceptions=True)
            remaining = pool_for(self.client)
            if remaining is not None:
                await remaining.close()

    async def test_pool_can_rebind_same_node_after_pool_close(self) -> None:
        """A closed pool can reclaim its client and reconnect a real node."""
        pool = NodePool(cast("Client", self.client))
        try:
            await pool.add_node(self.node)
            await pool.close()
            self.assertIsNone(pool_for(self.client))
            self.assertEqual(pool.label_to_node, {})

            await pool.add_node(self.node)

            self.assertIs(pool_for(self.client), pool)
            self.assertIs(pool.label_to_node["test"], self.node)
            self.assertTrue(self.node.available)
        finally:
            await pool.close()

    async def test_initial_failure_does_not_register_unready_node(self) -> None:
        """NodePool waits through failures and retains the requested player class."""
        self.accept_connections = False
        with (patch.object(Node, "sync_players", new_callable=AsyncMock) as sync,):
            pool = NodePool(cast("Client", self.client))
            task = asyncio.create_task(pool.add_node(self.node, player_cls=Player))
            try:
                await asyncio.wait_for(self.retries.get(), 2)
                self.assertFalse(task.done())
                self.assertFalse(self.node.available)
                self.assertIsNone(self.node._ws_task)
                self.assertEqual(pool.nodes, [])
                with self.assertRaises(NodeAlreadyConnected):
                    await self.node.connect()
                self.accept_connections = True
                self.retry_permits.put_nowait(None)
                await asyncio.wait_for(task, 2)
                sync.assert_awaited_once_with(player_cls=Player)
                self.assertIn(self.node, pool.nodes)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_close_during_initial_retry_joins_tasks(self) -> None:
        """Closing cancels public connect and joins its retry task."""
        self.accept_connections = False
        connect = asyncio.create_task(self.node.connect())
        await asyncio.wait_for(self.retries.get(), 2)
        await self.node.close()
        with self.assertRaises(asyncio.CancelledError):
            await connect
        self.assertIsNone(self.node._connect_task)
        self.assertIsNone(self.node._ws_task)
        self.assertFalse(self.node.available)
        self.assertTrue(self.events.empty())

    async def test_close_during_reconnect_backoff(self) -> None:
        """The bot can remove the old node while its listener is waiting to retry."""
        await self.node.connect()
        await self.next_event("node_ready")
        await self.sockets[0].close()
        await self.next_event("node_unavailable")
        await asyncio.wait_for(self.retries.get(), 2)
        listener = self.node._ws_task
        with self.assertRaises(NodeAlreadyConnected):
            await self.node.connect()
        await self.node.close()
        self.assertIsNotNone(listener)
        if listener is not None:
            self.assertTrue(listener.done())
        self.assertIsNone(self.node._connect_task)
        self.assertIsNone(self.node._ws)
        self.assertFalse(self.node.available)
        self.assertEqual(len(self.sockets), 1)

    async def test_close_after_failed_background_reconnect(self) -> None:
        """A reconnect worker remains cancellable after its first failed attempt."""
        await self.node.connect()
        await self.next_event("node_ready")
        await self.attempts.get()
        self.accept_connections = False
        await self.sockets[0].close()
        await self.next_event("node_unavailable")
        await self.allow_retry()
        await asyncio.wait_for(self.attempts.get(), 2)
        await asyncio.wait_for(self.retries.get(), 2)
        reconnect = self.node._connect_task
        await self.node.close()
        self.assertIsNotNone(reconnect)
        if reconnect is not None:
            self.assertTrue(reconnect.cancelled())
        self.assertIsNone(self.node._connect_task)
        self.assertFalse(self.node.available)
        self.assertTrue(self.events.empty())

    async def test_unavailable_handler_can_close_node_immediately(self) -> None:
        """Match a bot that disposes the old node on node_unavailable."""
        close_task: asyncio.Task[None] | None = None

        def dispatch(event: str, _: Node[Client]) -> None:
            nonlocal close_task
            self.events.put_nowait(event)
            if event == "node_unavailable":
                close_task = asyncio.create_task(self.node.close())

        self.client.dispatch.side_effect = dispatch
        await self.node.connect()
        await self.next_event("node_ready")
        await self.sockets[0].close()
        await self.next_event("node_unavailable")
        self.assertIsNotNone(close_task)
        if close_task is not None:
            await asyncio.wait_for(close_task, 2)
        self.assertIsNone(self.node._connect_task)
        self.assertIsNone(self.node._ws_task)
        self.assertFalse(self.node.available)
        self.assertEqual(len(self.sockets), 1)

    async def test_background_reconnect_retains_player_class(self) -> None:
        """Retries pass the caller's player class to session synchronization."""
        with patch.object(Node, "sync_players", new_callable=AsyncMock) as sync:
            await self.node.connect(player_cls=Player)
            await self.next_event("node_ready")
            await self.sockets[0].close()
            await self.next_event("node_unavailable")
            await self.allow_retry()
            await self.next_event("node_ready")
            self.assertEqual(sync.await_count, 2)
            for call in sync.await_args_list:
                self.assertEqual(call.kwargs, {"player_cls": Player})

    async def test_planned_close_does_not_dispatch_loss(self) -> None:
        """Local shutdown cancels receive before aiohttp emits CLOSING."""
        await self.node.connect()
        await self.next_event("node_ready")
        listener = self.node._ws_task
        await self.node.close()
        self.assertTrue(self.events.empty())
        self.assertTrue(self.retries.empty())
        self.assertFalse(self.node._msg_tasks)
        if listener is not None:
            self.assertTrue(listener.done())

    async def test_loss_before_ready_keeps_connect_pending(self) -> None:
        """A pre-ready disconnect retries without publishing a false ready event."""
        self.send_ready = False
        connect = asyncio.create_task(self.node.connect())
        try:
            await asyncio.wait_for(self.attempts.get(), 2)
            # The server has prepared the socket before yielding its handler.
            await self.sockets[0].close()
            await self.next_event("node_unavailable")
            await asyncio.wait_for(self.retries.get(), 2)
            self.assertFalse(connect.done())
            self.assertFalse(self.node.available)
            self.send_ready = True
            self.retry_permits.put_nowait(None)
            await asyncio.wait_for(connect, 2)
            await self.next_event("node_ready")
        finally:
            connect.cancel()
            await asyncio.gather(connect, return_exceptions=True)

    async def test_loss_during_sync_never_publishes_stale_ready(self) -> None:
        """A REST sync belonging to a lost socket cannot make the node available."""
        self.hold_players = True
        connect = asyncio.create_task(self.node.connect())
        try:
            await asyncio.wait_for(self.players_requested.wait(), 2)
            self.sessions.clear()
            await self.sockets[0].close()
            await self.next_event("node_unavailable")
            await asyncio.wait_for(self.retries.get(), 2)
            self.release_players.set()
            self.hold_players = False
            self.assertFalse(self.node.available)
            self.assertTrue(self.events.empty())
            self.retry_permits.put_nowait(None)
            await asyncio.wait_for(connect, 2)
            await self.next_event("node_ready")
            self.assertEqual(self.node.session_id, "session-2")
        finally:
            connect.cancel()
            await asyncio.gather(connect, return_exceptions=True)

    async def test_ready_timeout_cleans_up_listener(self) -> None:
        """An established socket without ready times out and leaves no live listener."""
        self.send_ready = False
        self.node._timeout = 0.05
        with self.assertRaises(TimeoutError):
            await self.node.connect()
        self.assertFalse(self.node.available)
        self.assertIsNone(self.node._ws)
        self.assertFalse(self.node._msg_tasks)
        if self.node._ws_task is not None:
            self.assertTrue(self.node._ws_task.done())
        self.assertTrue(self.events.empty())

    async def test_permanent_handshake_errors_fail_without_retry(self) -> None:
        """Authentication/routing failures reach callers instead of looping forever."""
        for status in (400, 401, 403, 404, 302):
            with self.subTest(status=status):
                error = aiohttp.WSServerHandshakeError(
                    Mock(spec=aiohttp.RequestInfo), (), status=status
                )
                with patch.object(
                    Node, "_connect_to_websocket", side_effect=error
                ) as handshake:
                    with self.assertRaises(aiohttp.WSServerHandshakeError) as raised:
                        await asyncio.wait_for(self.node.connect(), 1)
                    self.assertIs(raised.exception, error)
                    handshake.assert_awaited_once()
                    self.assertTrue(self.retries.empty())
                    self.assertFalse(self.node.available)
                    self.assertIsNone(self.node._ws_task)

    async def test_transient_handshake_errors_keep_retrying(self) -> None:
        """Rate limits, server failures and network timeouts retain automatic retry."""
        errors = (
            aiohttp.WSServerHandshakeError(
                Mock(spec=aiohttp.RequestInfo), (), status=429
            ),
            aiohttp.WSServerHandshakeError(
                Mock(spec=aiohttp.RequestInfo), (), status=503
            ),
            aiohttp.ClientConnectionError("connection refused"),
            aiohttp.ClientPayloadError("incomplete response"),
            TimeoutError(),
        )
        for error in errors:
            with (
                self.subTest(error=error),
                patch.object(
                    Node, "_connect_to_websocket", side_effect=error
                ) as handshake,
            ):
                connect = asyncio.create_task(self.node.connect())
                try:
                    await asyncio.wait_for(self.retries.get(), 2)
                    self.assertFalse(connect.done())
                    self.assertFalse(self.node.available)
                    self.assertIsNone(self.node._ws_task)
                    handshake.assert_awaited_once()
                finally:
                    await self.node.close()
                    await asyncio.gather(connect, return_exceptions=True)

    async def test_tls_and_programming_errors_are_not_retried(self) -> None:
        """Retry does not hide certificate failures or unexpected library errors."""
        errors = (
            aiohttp.ClientSSLError(Mock(), OSError("certificate rejected")),
            aiohttp.ServerFingerprintMismatch(b"expected", b"got", "localhost", 443),
            ValueError("invalid configuration"),
        )
        for error in errors:
            with (
                self.subTest(error=type(error).__name__),
                patch.object(Node, "_connect_to_websocket", side_effect=error),
            ):
                with self.assertRaises(type(error)) as raised:
                    await asyncio.wait_for(self.node.connect(), 1)
                self.assertIs(raised.exception, error)
                self.assertTrue(self.retries.empty())
                self.assertFalse(self.node.available)

    async def test_loss_during_slow_close_cannot_publish_ready(self) -> None:
        """CLOSING invalidates ready before transport close finishes."""
        loss = asyncio.Event()
        close_started = asyncio.Event()
        release_close = asyncio.Event()
        ws = Mock(spec=aiohttp.ClientWebSocketResponse, closed=False)
        ready_frame = Mock(type=aiohttp.WSMsgType.TEXT)
        ready_frame.json.return_value = {
            "op": "ready",
            "resumed": True,
            "sessionId": "closing-session",
        }
        frames = iter((ready_frame, Mock(type=aiohttp.WSMsgType.CLOSING)))

        async def receive() -> Mock:
            frame = next(frames)
            if frame.type is aiohttp.WSMsgType.CLOSING:
                await loss.wait()
            return frame

        async def close() -> None:
            close_started.set()
            await release_close.wait()
            ws.closed = True

        async def handshake(**_: object) -> None:
            self.node._ws = cast("aiohttp.ClientWebSocketResponse", ws)

        async def sync(**_: object) -> None:
            loss.set()

        ws.receive = AsyncMock(side_effect=receive)
        ws.close = AsyncMock(side_effect=close)
        with (
            patch.object(Node, "_connect_to_websocket", side_effect=handshake),
            patch.object(Node, "sync_players", side_effect=sync),
        ):
            connect = asyncio.create_task(self.node.connect())
            try:
                await asyncio.wait_for(close_started.wait(), 2)
                await self.next_event("node_unavailable")
                with self.assertRaises(TimeoutError):
                    await asyncio.wait_for(asyncio.shield(connect), 0.05)
                self.assertFalse(self.node.available)
                self.assertTrue(self.events.empty())
                release_close.set()
                await asyncio.wait_for(self.retries.get(), 2)
            finally:
                release_close.set()
                await self.node.close()
                await asyncio.gather(connect, return_exceptions=True)

    async def test_close_joins_listener_already_in_disconnect(self) -> None:
        """Shutdown waits for listener cleanup before taking over socket closure."""
        cleanup_started = asyncio.Event()
        ws = Mock(spec=aiohttp.ClientWebSocketResponse, closed=False)
        ws.receive = AsyncMock(return_value=Mock(type=aiohttp.WSMsgType.CLOSING))
        listener: asyncio.Task[None] | None = None

        async def pending_message() -> None:
            try:
                await asyncio.Event().wait()
            finally:
                cleanup_started.set()
                await asyncio.Event().wait()

        async def close_socket() -> None:
            if listener is None:
                self.fail("Listener was not started")
            self.assertTrue(listener.done())
            self.assertTrue(message.done())
            ws.closed = True

        ws.close = AsyncMock(side_effect=close_socket)
        self.node._ws = cast("aiohttp.ClientWebSocketResponse", ws)
        message = asyncio.create_task(pending_message())
        self.node._msg_tasks.add(message)
        message.add_done_callback(self.node._msg_tasks.discard)
        listener = asyncio.create_task(self.node._ws_listener())
        self.node._ws_task = listener
        await asyncio.wait_for(cleanup_started.wait(), 2)
        await asyncio.wait_for(self.node.close(), 2)
        ws.close.assert_awaited_once()
        self.assertTrue(listener.cancelled())
        self.assertIsNone(self.node._ws_task)
        self.assertIsNone(self.node._connect_task)

    async def test_terminal_frames_and_receive_errors(self) -> None:
        """Every transport termination follows recovery without JSON decoding."""
        failures: tuple[aiohttp.WSMsgType | Exception, ...] = (
            aiohttp.WSMsgType.CLOSE,
            aiohttp.WSMsgType.CLOSING,
            aiohttp.WSMsgType.CLOSED,
            aiohttp.WSMsgType.ERROR,
            OSError("receive failed"),
        )
        for failure in failures:
            with self.subTest(failure=failure):
                ws = Mock(spec=aiohttp.ClientWebSocketResponse)
                ws.close = AsyncMock()
                frame = Mock(type=failure)
                ws.receive = AsyncMock(
                    side_effect=failure if isinstance(failure, Exception) else None,
                    return_value=frame,
                )
                self.node._ws = cast("aiohttp.ClientWebSocketResponse", ws)
                self.node._available = True
                self.node._ready.set()
                self.node._event_queue.set()
                stale_handler = asyncio.create_task(self.pending_message())
                self.node._msg_tasks.add(stale_handler)
                stale_handler.add_done_callback(self.node._msg_tasks.discard)
                listener = asyncio.create_task(self.node._ws_listener())
                self.node._ws_task = listener
                await self.next_event("node_unavailable")
                await asyncio.wait_for(self.retries.get(), 2)
                self.assertFalse(self.node.available)
                self.assertFalse(self.node._ready.is_set())
                self.assertFalse(self.node._event_queue.is_set())
                self.assertTrue(stale_handler.cancelled())
                frame.json.assert_not_called()
                await self.node.close()
                self.assertTrue(listener.done())

    async def test_transport_close_failure_stops_reconnect_until_retry(self) -> None:
        """A failed socket cleanup must not lose the old transport on reconnect."""
        ws = Mock(spec=aiohttp.ClientWebSocketResponse, closed=False)
        ws.receive = AsyncMock(return_value=Mock(type=aiohttp.WSMsgType.CLOSING))
        failed = False

        async def fail_once() -> None:
            nonlocal failed
            if not failed:
                failed = True
                msg = "websocket close failed"
                raise OSError(msg)
            ws.closed = True

        ws.close = AsyncMock(side_effect=fail_once)
        self.node._ws = cast("aiohttp.ClientWebSocketResponse", ws)
        self.node._available = True
        with self.assertLogs("mafic.node", level="ERROR"):
            listener = asyncio.create_task(self.node._ws_listener())
            self.node._ws_task = listener
            await self.next_event("node_unavailable")
            with self.assertRaisesRegex(OSError, "websocket close failed"):
                await listener
        self.assertIs(self.node._ws, ws)
        self.assertFalse(self.node.available)

        await self.node.close()
        self.assertTrue(ws.closed)
        self.assertIsNone(self.node._ws)

    def assert_no_lifecycle_tasks(self, node: Node[Client]) -> None:
        """Assert that a closed node left no background lifecycle owner."""
        self.assertIsNone(node._connect_task)
        self.assertIsNone(node._ws_task)
        self.assertFalse(node._msg_tasks)
        self.assertIsNone(node._ws)
        self.assertIsNone(getattr(node, "_close_task", None))

    def assert_tasks_finished(self, *tasks: asyncio.Task[object] | None) -> None:
        """Assert that the exact task objects captured before close settled."""
        for task in tasks:
            if task is not None:
                self.assertTrue(task.done(), f"Lifecycle task still running: {task!r}")

    async def test_close_aborts_hung_player_delete(self) -> None:
        """Shutdown does not wait for a player DELETE on a dead node."""
        self.hold_delete = True
        await self.node.connect()
        await self.next_event("node_ready")
        self.attach_player()
        await self.sockets[0].close()
        await self.next_event("node_unavailable")
        await self.allow_retry()
        await asyncio.wait_for(self.delete_started.wait(), 2)
        listener = self.node._ws_task
        reconnect = self.node._connect_task

        close_task = asyncio.create_task(self.node.close())
        try:
            await asyncio.wait_for(close_task, 1)
        finally:
            self.release_delete.set()
            await asyncio.gather(close_task, return_exceptions=True)

        self.assertFalse(close_task.cancelled())
        self.assertFalse(self.node.available)
        self.assert_tasks_finished(listener, reconnect)
        self.assert_no_lifecycle_tasks(self.node)
        self.assertEqual(len(self.sockets), 2)

    async def test_close_is_shared_and_survives_repeated_cancellation(self) -> None:
        """Concurrent and cancelled close callers share one owned teardown."""
        await self.node.connect()
        await self.next_event("node_ready")
        listener = self.node._ws_task

        original = cast(
            "Callable[[Node[Client]], Coroutine[Any, Any, None]]",
            cast("type[Node[Client]]", Node)._disconnect,
        )
        calls = 0
        started = asyncio.Event()
        release = asyncio.Event()

        async def blocking_disconnect(node: Node[Client]) -> None:
            nonlocal calls
            calls += 1
            started.set()
            await release.wait()
            await original(node)

        with patch.object(Node, "_disconnect", new=blocking_disconnect):
            first = asyncio.create_task(self.node.close())
            await asyncio.wait_for(started.wait(), 2)
            second = asyncio.create_task(self.node.close())
            await asyncio.sleep(0)
            first.cancel()
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await first
            await asyncio.wait_for(second, 2)

        self.assertEqual(calls, 1)
        self.assertFalse(self.node.available)
        self.assert_tasks_finished(listener)
        self.assert_no_lifecycle_tasks(self.node)

    async def test_close_survives_repeated_cancellation(self) -> None:
        """A second caller cancellation cannot strand the owned close."""
        await self.node.connect()
        await self.next_event("node_ready")
        listener = self.node._ws_task

        original = cast(
            "Callable[[Node[Client]], Coroutine[Any, Any, None]]",
            cast("type[Node[Client]]", Node)._disconnect,
        )
        started = asyncio.Event()
        release = asyncio.Event()

        async def blocking_disconnect(node: Node[Client]) -> None:
            started.set()
            await release.wait()
            await original(node)

        with patch.object(Node, "_disconnect", new=blocking_disconnect):
            close_task = asyncio.create_task(self.node.close())
            await asyncio.wait_for(started.wait(), 2)
            close_task.cancel()
            await asyncio.sleep(0)
            close_task.cancel()
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await close_task

        self.assertFalse(self.node.available)
        self.assert_tasks_finished(listener)
        self.assert_no_lifecycle_tasks(self.node)

    async def test_close_preserves_external_session(self) -> None:
        """A caller-owned ClientSession is not closed by Node.close()."""
        external = aiohttp.ClientSession()
        self.addAsyncCleanup(external.close)
        node: Node[Client] = Node(
            host=self.server.host,
            port=cast("int", self.server.make_url("/").port),
            label="external",
            password="test-password",  # noqa: S106
            client=cast("Client", self.client),
            timeout=1,
            session=external,
        )
        self.addAsyncCleanup(node.close)

        await node.connect()
        first_listener = node._ws_task
        await node.close()
        self.assertFalse(external.closed)
        self.assertFalse(node.available)
        self.assert_tasks_finished(first_listener)

        await node.connect()
        second_listener = node._ws_task
        self.assertTrue(node.available)
        await node.close()
        self.assertFalse(external.closed)
        self.assert_tasks_finished(second_listener)
        self.assert_no_lifecycle_tasks(node)

    async def test_planned_close_does_not_reconnect(self) -> None:
        """A planned close never starts another connection attempt."""
        await self.node.connect()
        await self.next_event("node_ready")
        listener = self.node._ws_task
        await self.node.close()
        await asyncio.sleep(0.05)

        self.assertEqual(len(self.sockets), 1)
        self.assertTrue(self.events.empty())
        self.assert_tasks_finished(listener)
        self.assert_no_lifecycle_tasks(self.node)

    async def test_close_after_listener_loss_joins_everything(self) -> None:
        """Closing during transport loss leaves no listener or reconnect task."""
        await self.node.connect()
        await self.next_event("node_ready")
        await self.sockets[0].close()
        await self.next_event("node_unavailable")
        listener = self.node._ws_task
        await self.node.close()
        await asyncio.sleep(0.05)

        self.assertEqual(len(self.sockets), 1)
        self.assertTrue(self.events.empty())
        self.assert_tasks_finished(listener)
        self.assert_no_lifecycle_tasks(self.node)

    async def test_node_can_reconnect_after_close(self) -> None:
        """Closing one connection does not make the node object terminal."""
        await self.node.connect()
        await self.next_event("node_ready")
        first_listener = self.node._ws_task
        await self.node.close()
        self.assert_tasks_finished(first_listener)
        self.assert_no_lifecycle_tasks(self.node)

        await self.node.connect()
        await self.next_event("node_ready")
        second_listener = self.node._ws_task
        self.assertTrue(self.node.available)
        await self.node.close()
        self.assert_tasks_finished(second_listener)
        self.assert_no_lifecycle_tasks(self.node)

    async def test_http_timeout_fires_against_silent_server(self) -> None:
        """A real request times out when the local server accepts and hangs."""
        node: Node[Client] = Node(
            host=self.server.host,
            port=cast("int", self.server.make_url("/").port),
            label="timeout",
            password="test-password",  # noqa: S106
            client=cast("Client", self.client),
            # Give the websocket setup room under load; the HTTP timeout
            # tested below is independent of this deadline.
            timeout=5,
            http_timeout=aiohttp.ClientTimeout(total=0.2),
        )
        self.addAsyncCleanup(node.close)
        await node.connect()

        request = asyncio.create_task(node.fetch_player(1))
        try:
            done, _ = await asyncio.wait({request}, timeout=2)
            self.assertTrue(done, "HTTP request did not settle")
            with self.assertRaises(TimeoutError):
                await request
            self.assertTrue(self.hang_started.is_set())
        finally:
            request.cancel()
            await asyncio.gather(request, return_exceptions=True)
            self.release_hang.set()

        await node.close()
        self.assert_no_lifecycle_tasks(node)

    def attach_player_with_playback(self, playback_id: str) -> Player[Client]:
        """Attach a player that carries the given transport playback identity."""
        player = self.attach_player()
        payload = track_payload()
        payload["userData"] = {"__mafic_playback_id": playback_id}
        player._current = Track.from_data_with_info(payload)
        player._last_track = player._current
        return player

    def assert_resume_outcome(
        self, node: Node[Client], *, expected: bool | None
    ) -> None:
        """Assert the ready outcome published for the current connection."""
        self.assertIs(node.resumed, expected)

    async def test_reconnect_offers_the_accepted_session(self) -> None:
        """A control-socket blink resumes the session that the server accepted."""
        await self.node.connect()
        await self.next_event("node_ready")
        self.assertEqual(self.resume_headers, [""])
        self.assertEqual(self.node.session_id, "session-1")
        self.assert_resume_outcome(self.node, expected=False)

        player = self.attach_player_with_playback("resumed-launch")
        self.session_players["session-1"] = [{"guildId": "1"}]
        await self.sockets[0].close()
        await self.next_event("node_unavailable")
        self.assertIsNone(self.node.resumed)

        await self.allow_retry()
        await self.next_event("node_ready")

        self.assertEqual(self.resume_headers, ["", "session-1"])
        self.assert_resume_outcome(self.node, expected=True)
        self.assertEqual(self.node.session_id, "session-1")
        self.assertIs(self.node.get_player(1), player)
        self.assertEqual(self.deleted_players, [])

    async def test_failed_resume_tracks_the_new_session(self) -> None:
        """An expired session is replaced and becomes the next candidate."""
        await self.node.connect()
        await self.next_event("node_ready")
        self.attach_player()
        self.expired_sessions.add("session-1")

        await self.sockets[0].close()
        await self.next_event("node_unavailable")
        await self.allow_retry()
        await self.next_event("node_ready")

        self.assertEqual(self.resume_headers, ["", "session-1"])
        self.assert_resume_outcome(self.node, expected=False)
        self.assertEqual(self.node.session_id, "session-2")
        self.assertEqual(self.deleted_players, [1])
        self.assertIsNone(self.node.get_player(1))

        await self.sockets[1].close()
        await self.next_event("node_unavailable")
        await self.allow_retry()
        await self.next_event("node_ready")

        self.assertEqual(self.resume_headers, ["", "session-1", "session-2"])
        self.assert_resume_outcome(self.node, expected=True)

    async def test_explicit_resume_id_is_offered_on_the_first_connection(
        self,
    ) -> None:
        """A saved session ID is used before this node has seen any ready."""
        self.sessions.add("restored-session")
        node = self.make_node(label="restored", resuming_session_id="restored-session")
        try:
            await node.connect()

            self.assertEqual(self.resume_headers, ["restored-session"])
            self.assertTrue(node.available)
            self.assert_resume_outcome(node, expected=True)
            self.assertEqual(node.session_id, "restored-session")
        finally:
            await node.close()

    async def test_resume_id_is_retained_after_a_handshake_failure(self) -> None:
        """A transient HTTP failure leaves the initial resume candidate intact."""
        self.sessions.add("restored-session")
        self.accept_connections = False
        node = self.make_node(label="retry", resuming_session_id="restored-session")
        self.addAsyncCleanup(node.close)

        connect = asyncio.create_task(node.connect())
        try:
            await asyncio.wait_for(self.retries.get(), 2)
            self.assertEqual(self.resume_headers, ["restored-session"])
            self.accept_connections = True
            self.retry_permits.put_nowait(None)
            await asyncio.wait_for(connect, 2)
        finally:
            connect.cancel()
            await asyncio.gather(connect, return_exceptions=True)

        await self.next_event("node_ready")
        self.assertEqual(self.resume_headers, ["restored-session", "restored-session"])
        self.assert_resume_outcome(node, expected=True)

    async def test_retry_after_accepted_ready_offers_the_new_session(self) -> None:
        """An accepted ready that never publishes steers the retry to its session.

        The offered ID starts an expired session, so the first ready creates a
        new session and starts its resuming configuration. That socket dies
        before the node becomes available. The retry in the same ``connect``
        call must offer the session the first ready produced, not the expired
        ID that started the call.
        """
        self.sessions.add("expired-session")
        self.expired_sessions.add("expired-session")
        self.hold_first_configure = True
        node = self.make_node(label="retry", resuming_session_id="expired-session")
        try:
            connect = asyncio.create_task(node.connect())
            try:
                await asyncio.wait_for(self.configure_started.wait(), 2)
                # The retry must belong to this connect call, not a separate
                # reconnect task started by the listener.
                connect_owner = node._connect_task
                self.assertIsNotNone(connect_owner)
                await self.sockets[0].close()
                await asyncio.wait_for(self.retries.get(), 2)
                self.assertIs(node._connect_task, connect_owner)
                self.retry_permits.put_nowait(None)
                await asyncio.wait_for(connect, 2)
            finally:
                connect.cancel()
                await asyncio.gather(connect, return_exceptions=True)

            self.assertEqual(self.resume_headers, ["expired-session", "session-1"])
            self.assertTrue(node.available)
            self.assertEqual(node.session_id, "session-1")
            self.assert_resume_outcome(node, expected=True)
        finally:
            await node.close()

    async def test_track_end_after_resume_is_applied_after_sync(self) -> None:
        """A track end sent with the resumed ready reaches the same player."""
        await self.node.connect()
        await self.next_event("node_ready")

        player = self.attach_player_with_playback("resumed-launch")
        self.session_players["session-1"] = [{"guildId": "1"}]
        payload = track_payload()
        payload["userData"] = {"__mafic_playback_id": "resumed-launch"}
        self.pending_events.append(
            {
                "op": "event",
                "type": "TrackEndEvent",
                "guildId": "1",
                "track": payload,
                "reason": "finished",
            }
        )

        await self.sockets[0].close()
        await self.next_event("node_unavailable")
        await self.allow_retry()
        await self.next_event("node_ready")
        await asyncio.wait_for(self.track_ended.wait(), 2)

        self.assert_resume_outcome(self.node, expected=True)
        self.assertIs(self.node.get_player(1), player)
        self.assertIsNone(player.current)
        self.assertEqual(self.deleted_players, [])

    async def test_resume_outcome_is_cleared_by_planned_close(self) -> None:
        """A closed node reports no ready outcome for a connection it lost."""
        await self.node.connect()
        await self.next_event("node_ready")
        self.assert_resume_outcome(self.node, expected=False)

        await self.node.close()

        self.assertIsNone(self.node.resumed)
        self.assertFalse(self.node.available)
