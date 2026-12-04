"""Node class to represent one Lavalink instance."""

# SPDX-License-Identifier: MIT
# pyright: reportImportCycles=false
# Player import.

from __future__ import annotations

import re
import warnings
from asyncio import (
    FIRST_COMPLETED,
    Event,
    Lock,
    create_task,
    current_task,
    gather,
    sleep,
    wait,
    wait_for,
)
from logging import getLogger
from typing import TYPE_CHECKING, Generic, cast

import aiohttp
import yarl

from .__libraries import MISSING, ExponentialBackoff, dumps, loads
from ._voice_ownership import coordinator_for
from .errors import *
from .errors import RequestNotSent
from .ip import (
    BalancingIPRoutePlannerStatus,
    NanoIPRoutePlannerStatus,
    RotatingIPRoutePlannerStatus,
    RotatingNanoIPRoutePlannerStatus,
)
from .playlist import Playlist
from .plugin import Plugin
from .region import Group, Region, VoiceRegion
from .stats import NodeStats
from .track import Track
from .type_variables import ClientT
from .typings import (
    BalancingIPRouteDetails,
    NanoIPRouteDetails,
    RotatingIPRouteDetails,
    RotatingNanoIPRouteDetails,
    TrackWithInfo,
)
from .utils.tasks import await_owned
from .warnings import *

if TYPE_CHECKING:
    from asyncio import Task
    from collections.abc import Mapping, Sequence
    from typing import Any, Literal

    from aiohttp import ClientWebSocketResponse

    from .__libraries import VoiceServerUpdatePayload
    from .filter import Filter
    from .ip import RoutePlannerStatus
    from .player import Player
    from .typings import (
        Coro,
        EventPayload,
        IncomingMessage,
        Info,
        JSONValue,
        OutgoingMessage,
        OutgoingParams,
        Player as PlayerPayload,
        PluginData,
        RoutePlannerStatus as RoutePlannerStatusPayload,
        TrackLoadingResult,
        UpdatePlayerParams,
        UpdatePlayerPayload,
        UpdatePlayerTrack,
        UpdateSessionPayload,
    )

_log = getLogger(__name__)
URL_REGEX = re.compile(r"https?://")

__all__ = ("Node",)


def _is_retryable_websocket_error(error: Exception) -> bool:
    """Classify a failed websocket handshake without retrying permanent errors."""
    if isinstance(error, aiohttp.ClientResponseError):
        return error.status == 429 or 500 <= error.status < 600
    if isinstance(error, (aiohttp.ClientSSLError, aiohttp.ServerFingerprintMismatch)):
        return False
    return isinstance(
        error,
        (aiohttp.ClientConnectionError, aiohttp.ClientPayloadError, TimeoutError),
    )


def _wrap_regions(
    regions: Sequence[Group | Region | VoiceRegion] | None,
) -> list[VoiceRegion] | None:
    r"""Convert a list of voice regions, regions and groups into a list of regions.

    Parameters
    ----------
    regions:
        The list of regions to convert.

    Returns
    -------
    :class:`list`\[:class:`Region`] | None
        The converted list of regions.
    """
    if not regions:
        return None

    actual_regions: list[VoiceRegion] = []

    for item in regions:
        if isinstance(item, Group):
            for region in item.value:
                actual_regions.extend(region.value)
        elif isinstance(item, Region):
            actual_regions.extend(item.value)
        elif isinstance(
            item, VoiceRegion
        ):  # pyright: ignore[reportUnnecessaryIsInstance]
            actual_regions.append(item)
        else:
            msg = f"Expected Group, Region, or VoiceRegion, got {type(item)!r}."
            raise TypeError(msg)

    return actual_regions


class Node(Generic[ClientT]):
    r"""Represents a Lavalink node.

    .. warning::

        This class should not be instantiated manually.
        Instead, use :meth:`NodePool.create_node`.

    Parameters
    ----------
    host:
        The host of the node, used to connect.
    port:
        The port of the node, used to connect.
    label:
        The label of the node, used to identify the node.
    password:
        The password of the node, used to authenticate the connection.
    client:
        The client that the node is attached to.
    secure:
        Whether the node is using a secure connection.
        This determines whether the node uses HTTP or HTTPS, WS or WSS.
    heartbeat:
        The interval at which the node will send a heartbeat to the client.
    timeout:
        The amount of time the node will wait for a response before raising a timeout
        error.
    http_timeout: :data:`~typing.Optional`\[:class:`aiohttp.ClientTimeout`]
        The timeout applied to internally created HTTP sessions. ``None`` uses
        aiohttp's session defaults, including its 300 second total and 30 second
        socket-connect deadlines. Pass ``ClientTimeout(total=None)`` to disable
        the total request timeout explicitly. Ignored when ``session`` is supplied.
    session: :data:`~typing.Optional`\[:class:`aiohttp.ClientSession`]
        The session to use for the node.
        If not provided, a new session will be created.
        The caller retains ownership of a supplied session; the node does not
        close it.
    resume_key:
        The key to use when resuming the node.
        If not provided, the key will be generated from the host, port and label.

        .. warning::

            This is ignored in lavalink V4, use ``resuming_session_id`` instead.
    regions:
        The voice regions that the node can be used in.
        This is used to determine when to use this node.
    shard_ids:
        The shard IDs that the node can be used in.
        This is used to determine when to use this node.
    resuming_session_id:
        The initial session ID to offer when resuming the node.
        If not provided, the first connection starts a new session.

        A node remembers the session ID that Lavalink last accepted and offers it
        on later reconnects, so a saved ID is only needed to take over a session
        that another process or an earlier node instance owned. Lavalink starts
        a new session for an ID it no longer holds; an unknown or expired ID is
        not rejected during the websocket handshake. If a reconnect is not
        resumed, the local players are destroyed because Lavalink no longer
        knows them. :attr:`resumed` reports which of the two happened.

        .. versionadded:: 2.2

    Attributes
    ----------
    regions: :data:`~typing.Optional`\[:class:`list`\[:class:`~.VoiceRegion`]]
        The regions that the node can be used in.
        This is used to determine when to use this node.
    shard_ids: :data:`~typing.Optional`\[:class:`list`\[:class:`int`]]
        The shard IDs that the node can be used in.
        This is used to determine when to use this node.
    """

    __slots__ = (
        "__password",
        "__session",
        "_available",
        "_checked_version",
        "_client",
        "_close_task",
        "_closing",
        "_connect_task",
        "_quiesce_task",
        "_quiesced",
        "_heartbeat",
        "_host",
        "_http_timeout",
        "_initial_session_id",
        "_label",
        "_msg_tasks",
        "_owns_session",
        "_players",
        "_port",
        "_resume_key",
        "_secure",
        "_timeout",
        "_transport_lock",
        "_ready",
        "_rest_uri",
        "_resumed",
        "_session_id",
        "_stats",
        "_version",
        "_ws",
        "_ws_uri",
        "_ws_task",
        "_event_queue",
        "regions",
        "shard_ids",
    )

    def __init__(
        self,
        *,
        host: str,
        port: int,
        label: str,
        password: str,
        client: ClientT,
        secure: bool = False,
        heartbeat: int = 30,
        timeout: float = 10,
        http_timeout: aiohttp.ClientTimeout | None = None,
        session: aiohttp.ClientSession | None = None,
        resume_key: str | None = None,
        regions: Sequence[Group | Region | VoiceRegion] | None = None,
        shard_ids: Sequence[int] | None = None,
        resuming_session_id: str | None = None,
    ) -> None:
        self._host = host
        self._port = port
        self._label = label
        self.__password = password
        self._secure = secure
        self._heartbeat = heartbeat
        self._timeout = timeout
        self._http_timeout = http_timeout
        self._client = client
        self.__session = session
        self._owns_session = session is None
        self._closing = False
        self._close_task: Task[None] | None = None
        self._transport_lock = Lock()
        self.shard_ids: Sequence[int] | None = shard_ids
        self.regions: list[VoiceRegion] | None = _wrap_regions(regions)

        self._rest_uri = yarl.URL.build(
            scheme=f"http{'s'*secure}", host=host, port=port
        )
        self._ws_uri = yarl.URL.build(scheme=f"ws{'s'*secure}", host=host, port=port)
        self._resume_key = resume_key or f"{host}:{port}:{label}"
        self._initial_session_id = resuming_session_id or ""

        self._ws: ClientWebSocketResponse | None = None
        self._ws_task: Task[None] | None = None

        self._available = False
        self._ready = Event()

        self._players: dict[int, Player[ClientT]] = {}

        self._stats: NodeStats | None = None
        self._session_id: str | None = None
        self._resumed: bool | None = None

        self._msg_tasks: set[Task[None]] = set()
        self._connect_task: Task[None] | None = None

        self._quiesced = False
        self._quiesce_task: Task[None] | None = None

        self._checked_version: bool = False
        self._version: int = 3

        self._event_queue: Event = Event()

    @property
    def host(self) -> str:
        """The host of the node."""
        return self._host

    @property
    def port(self) -> int:
        """The port of the node."""
        return self._port

    @property
    def label(self) -> str:
        """The label of the node."""
        return self._label

    @property
    def client(self) -> ClientT:
        """The client that the node is attached to."""
        return self._client

    @property
    def secure(self) -> bool:
        """Whether the node is using a secure connection."""
        return self._secure

    @property
    def stats(self) -> NodeStats | None:
        """The stats of the node.

        This will be ``None`` if the node has not sent stats yet.
        This could be if it is not connected, or if stats sending is disabled on the
        node.
        """
        return self._stats

    @property
    def available(self) -> bool:
        """Whether the node is available.

        This is ``False`` if the node is not connected, or if it is not ready.
        """
        return self._available

    @property
    def weight(self) -> float:
        """The weight of the node.

        This is used to determine which node to use when multiple nodes are available.

        Notes
        -----
        The weight is calculated based on the following:

        - The number of players connected to the node.
        - The load of the node.
        - The number of UDP frames nulled.
        - The number of UDP frames that are lost.
        - If the node memory is very close to full.

        If the node has not sent stats yet, then a high value will be returned.
        This is so that the node will be used if it is the only one available,
        or if stats sending is disabled on the node.
        """
        if self._stats is None:
            # Stats haven't been set yet, so we'll just return a high value.
            # This is so we can properly balance known nodes.
            # If stats sending is turned off
            # - that's on the user
            # - they likely have done it on all if they have multiple, so it is equal
            return 6.63e34

        stats = self._stats

        players = stats.playing_player_count

        # These are exponential equations.

        # Load is *basically* a percentage (I know it isn't but it is close enough).

        # | cores | load | weight |
        # |-------|------|--------|
        # | 1     | 0.1  | 16     |
        # | 1     | 0.5  | 114    |
        # | 1     | 0.75 | 388    |
        # | 1     | 1    | 1315   |
        # | 3     | 0.1  | 12     |
        # | 3     | 1    | 51     |
        # | 3     | 2    | 259    |
        # | 3     | 3    | 1315   |
        cpu = 1.05 ** (100 * (stats.cpu.system_load / stats.cpu.cores)) * 10 - 10

        # | null frames | weight |
        # | ----------- | ------ |
        # | 10          | 30     |
        # | 20          | 62     |
        # | 100         | 382    |
        # | 250         | 1456   |

        frame_stats = stats.frame_stats
        if frame_stats is None:
            null = 0
            deficit = 0
        else:
            null = 1.03 ** (frame_stats.nulled / 6) * 600 - 600
            deficit = 1.03 ** (frame_stats.deficit / 6) * 600 - 600

        # High memory usage isnt bad, but we generally don't want to overload it.
        # Especially due to the chance of regular GC pauses.

        # | memory usage | weight |
        # | ------------ | ------ |
        # | 96%          | 0      |
        # | 97%          | 9      |
        # | 98%          | 99     |
        # | 99%          | 999    |
        # | 99.5%        | 3161   |
        # | 100%         | 9999   |

        mem_stats = stats.memory
        mem = max(10 ** (100 * (mem_stats.used / mem_stats.reservable) - 96), 1) - 1

        return players + cpu + null + deficit + mem

    @property
    def players(self) -> list[Player[ClientT]]:
        """The players connected to the node.

        .. versionchanged:: 2.0

            This is now a list.
        """
        return [*self._players.values()]

    @property
    def session_id(self) -> str | None:
        """The last session ID received from Lavalink.

        This is ``None`` until Lavalink sends the first ready message.
        The node retains the ID across disconnects and offers it when it
        reconnects to Lavalink v4.

        .. versionadded:: 2.2
        """
        return self._session_id

    @property
    def resumed(self) -> bool | None:
        """Whether the current connection continued an earlier Lavalink session.

        ``True`` when Lavalink accepted the reconnect with the session ID that
        was offered and continued that remote session. ``False`` when Lavalink
        created a new session instead; local players that the new session does
        not know are removed by :meth:`sync_players`.

        This is the server's session outcome, not the state of individual
        players. A resumed session can still have lost players while the node
        was away, and its playback continues from whatever position the server
        reports. It is not a claim that audio stayed uninterrupted.

        ``None`` while the node is not available. That includes the time before
        the ready outcome of a connection is published and the time after that
        connection is lost. The value describes the current connection only and
        is never carried over to the next one.
        """
        if not self._available:
            return None
        return self._resumed

    @property
    def version(self) -> int:
        """The major semver version of the node.

        This is ``3`` if the node is not connected.
        This is mostly used in :class:`Player` for version checks.

        .. versionadded:: 2.2
        """
        return self._version

    def get_player(self, guild_id: int) -> Player[ClientT] | None:
        r"""Get a player from the node.

        Parameters
        ----------
        guild_id:
            The guild ID to get the player for.

        Returns
        -------
        :data:`~typing.Optional`\[:class:`Player`]
            The player for the guild, if found.
        """
        return self._players.get(guild_id)

    async def fetch_player(self, guild_id: int) -> PlayerPayload:
        """Fetch player data from the node.

        .. note::

            This is an API call. Usually you should use :meth:`get_player` instead.

        .. versionadded:: 2.6

        Parameters
        ----------
        guild_id:
            The guild ID to fetch the player for.

        Returns
        -------
        :class:`dict`
            The player data for the guild.
        """
        return await self.__request(
            "GET", f"sessions/{self._session_id}/players/{guild_id}"
        )

    def add_player(self, guild_id: int, player: Player[ClientT]) -> None:
        """Add a player to the node.

        Parameters
        ----------
        guild_id:
            The guild ID to add the player for.
        player:
            The player to add.
        """
        self._players[guild_id] = player

    def remove_player(self, guild_id: int) -> None:
        """Remove a player from the node.

        .. note::

            This does not disconnect the player from the voice channel.
            This simply exists to remove the player from the node cache.

        Parameters
        ----------
        guild_id:
            The guild ID to remove the player for.
        """
        self._players.pop(guild_id, None)

    def discard_player(self, player: Player[ClientT]) -> bool:
        """Remove a player only while it is still this node's player.

        :meth:`remove_player` keys by guild id alone, so a stale generation
        could discard the replacement registered for the same guild. The
        identity check and the removal share one synchronous block, which
        makes them atomic on the event loop.

        Parameters
        ----------
        player:
            The player that believes it owns this guild.

        Returns
        -------
        :class:`bool`
            ``True`` when this call removed the player.
        """
        if self._players.get(player.guild.id) is not player:
            return False
        del self._players[player.guild.id]
        return True

    async def _check_version(self) -> int:
        """:class:`int`: The major version of the node.

        This also does checks based on if that is supported.

        Raises
        ------
        :exc:`RuntimeError`
            If the
            - major version is not in (3, 4)
            - minor version is less than 7 when the major version is 3

            This is because the rest api is in 3.7, and v5 will have breaking changes.

        Warns
        -----
        :class:`UnsupportedVersionWarning`
            If the
            - major version is 3 and the minor version is more than 7
            - major version is 4 and the minor version is more than 2
            Some features may not work.
        """
        if self._checked_version:
            # This process was already ran likely.
            return self._version

        if self.__session is None:
            self.__session = await self._create_session()

        async with self.__session.get(
            self._rest_uri / "version",
            headers={"Authorization": self.__password},
        ) as resp:
            # Only the major and minor are needed.
            version = await resp.text()

            try:
                major, minor, _ = version.split(".", maxsplit=2)
            except ValueError:
                if version.endswith("-SNAPSHOT"):
                    major = 4
                    minor = 0
                else:
                    major = 3
                    minor = 7
                    message = UnknownVersionWarning.message
                    warnings.warn(message, UnknownVersionWarning, stacklevel=4)
            else:
                major = int(major)
                minor = int(minor)

                if major not in (3, 4) or (major == 3 and minor < 7):
                    msg = (
                        f"Unsupported lavalink version {version} "
                        "(expected 3.7.x or 4.x.x)"
                    )
                    raise RuntimeError(msg)
                elif (major == 3 and minor > 7) or (major == 4 and minor > 2):
                    message = UnsupportedVersionWarning.message
                    warnings.warn(message, UnsupportedVersionWarning, stacklevel=4)

            self._rest_uri /= f"v{major}"
            self._ws_uri /= f"v{major}/websocket"

            self._version = major
            self._checked_version = True
            return major

    async def _connect_to_websocket(
        self, headers: dict[str, str], session: aiohttp.ClientSession
    ) -> None:
        """Connect to the websocket of the node.

        Parameters
        ----------
        headers:
            The headers to use for the websocket connection.
        session:
            The session to use for the websocket connection.
        """
        try:
            self._ws = await session.ws_connect(  # pyright: ignore[reportUnknownMemberType]
                self._ws_uri,
                # aiohttp uses attr.ib, whose generated parameters are untyped.
                timeout=aiohttp.ClientWSTimeout(
                    ws_close=self._timeout,  # pyright: ignore[reportCallIssue]
                ),
                heartbeat=self._heartbeat,
                headers=headers,
            )
        except Exception as e:
            _log.error(
                "Failed to connect to lavalink at %s: %s",
                self._rest_uri,
                e,
                extra={"label": self._label},
            )
            raise

    async def connect(
        self,
        *,
        backoff: ExponentialBackoff[Literal[False]] | None = None,
        player_cls: type[Player[ClientT]] | None = None,
    ) -> None:
        """Connect to the node.

        Transient websocket failures (network errors, timeouts, HTTP 429/5xx)
        are retried with backoff. Other handshake errors propagate to the caller.
        This call waits until ready and player synchronization complete, or it
        fails/is cancelled.
        Call :meth:`close` to stop a pending connection or reconnect.
        The node's ``timeout`` is not an overall retry deadline. Callers needing
        a bounded attempt can use :func:`asyncio.timeout` and close the node
        after failure.

        Parameters
        ----------
        backoff:
            The backoff to use when reconnecting.
        player_cls:
            The player class to use for the node when resuming.

            .. versionadded:: 2.8

        Raises
        ------
        NodeAlreadyConnected
            If the node is already connected or connecting.
        asyncio.TimeoutError
            If the connection times out.
            You can change the timeout with the `timeout` parameter.
        """
        if self._quiesced:
            raise NodeQuiesced

        if (
            self._closing
            or (self._close_task is not None and not self._close_task.done())
            or self._ws is not None
            or (self._connect_task is not None and not self._connect_task.done())
            or (self._ws_task is not None and not self._ws_task.done())
        ):
            raise NodeAlreadyConnected

        await self._start_connect(backoff=backoff, player_cls=player_cls)

    def _start_connect(
        self,
        *,
        backoff: ExponentialBackoff[Literal[False]] | None,
        player_cls: type[Player[ClientT]] | None,
    ) -> Task[None]:
        if self._closing:
            raise NodeAlreadyConnected
        if self._quiesced:
            raise NodeQuiesced
        task = create_task(self._connect(backoff=backoff, player_cls=player_cls))
        self._connect_task = task

        def done(task: Task[None]) -> None:
            if self._connect_task is task:
                self._connect_task = None
            if not task.cancelled() and (error := task.exception()) is not None:
                _log.error(
                    "Node connection failed.",
                    exc_info=error,
                    extra={"label": self._label},
                )

        task.add_done_callback(done)
        return task

    async def _connect(
        self,
        *,
        backoff: ExponentialBackoff[Literal[False]] | None,
        player_cls: type[Player[ClientT]] | None,
    ) -> None:
        _log.info("Waiting for client to be ready...", extra={"label": self._label})
        await self._client.wait_until_ready()
        if self._client.user is None:
            msg = "Client.user is None"
            raise RuntimeError(msg)

        if self.__session is None:
            self.__session = await self._create_session()

        session = self.__session

        _log.debug("Checking lavalink version...", extra={"label": self._label})
        version = await self._check_version()

        headers: dict[str, str] = {
            "Authorization": self.__password,
            "User-Id": str(self._client.user.id),
            "Client-Name": f"Mafic/{__import__('mafic').__version__}",
        }

        backoff = backoff or ExponentialBackoff()
        try:
            while True:
                if version == 3:
                    headers["Resume-Key"] = self._resume_key
                else:
                    # A ready message can replace the session ID during this loop.
                    session_id = self._session_id
                    if session_id is None:
                        session_id = self._initial_session_id
                    headers["Session-Id"] = session_id
                try:
                    await self._connect_to_websocket(headers=headers, session=session)
                except Exception as error:
                    if not _is_retryable_websocket_error(error):
                        raise
                    delay = backoff.delay()
                    _log.exception(
                        "Failed to connect to lavalink at %s. Retrying in %.2fs",
                        self._rest_uri,
                        delay,
                        extra={"label": self._label},
                    )
                    await sleep(delay)
                    continue

                _log.info("Connected to lavalink.", extra={"label": self._label})
                ws = self._ws
                listener = self._ws_task = create_task(
                    self._ws_listener(player_cls=player_cls),
                    name=f"mafic node {self._label}",
                )
                ready = create_task(self._wait_until_ready(player_cls=player_cls))
                try:
                    await wait((ready, listener), return_when=FIRST_COMPLETED)
                    # A ready packet alone does not make a disconnected node usable.
                    if not listener.done() and ws is not None and not ws.closed:
                        await ready
                finally:
                    ready.cancel()
                    await gather(ready, return_exceptions=True)

                # No awaits between this last transport check and publishing ready.
                if (
                    listener.done()
                    or ws is None
                    or ws.closed
                    or not self._ready.is_set()
                ):
                    await listener
                    await sleep(backoff.delay())
                    continue
                self._event_queue.set()
                self._available = True
                self._client.dispatch("node_ready", self)
                return
        except BaseException:
            # Terminal close owns transport teardown once it starts.
            if not self._closing:
                await self._disconnect()
            raise

    async def _wait_until_ready(
        self, *, player_cls: type[Player[ClientT]] | None
    ) -> None:
        await wait_for(self._ready.wait(), timeout=self._timeout)
        await self.sync_players(player_cls=player_cls)

    def _mark_unavailable(self) -> None:
        """Clear availability, readiness and the ready outcome before listeners."""
        self._available = False
        self._ready.clear()
        self._event_queue.clear()
        self._resumed = None

    def _cancel_transport_tasks(self) -> set[Task[None]]:
        """Cancel current listener and message work without awaiting it.

        This is also used by terminal close before waiting on another teardown
        owner, so a cleanup coroutine that ignores cancellation cannot wedge the
        final close. Cancellation is repeated deliberately.
        """
        tasks = set(self._msg_tasks)
        if self._ws_task is not None:
            tasks.add(self._ws_task)
        if (current := current_task()) is not None:
            tasks.discard(current)
        for task in tasks:
            task.cancel()
        return tasks

    async def _disconnect(self) -> None:
        """Stop socket work before closing its transport."""
        if self._closing and current_task() is not self._close_task:
            return
        async with self._transport_lock:
            self._mark_unavailable()
            tasks = self._cancel_transport_tasks()
            # On external shutdown, join the listener even if it was already inside
            # _disconnect. Its cleanup must stop before we take over socket closure.
            await gather(*tasks, return_exceptions=True)
            ws = self._ws
            if ws is None:
                return
            self._ws = None
            try:
                await ws.close()
                if not ws.closed:
                    msg = "Node websocket did not close."
                    raise RuntimeError(msg)  # noqa: TRY301 - handled below
            except BaseException as error:
                self._ws = ws
                if isinstance(error, Exception):
                    _log.error(
                        "Failed to close node websocket; node remains unavailable.",
                        exc_info=error,
                        extra={"label": self._label},
                    )
                raise

    async def quiesce(self) -> None:
        """Stop transport work while keeping the REST API usable.

        The node becomes unavailable immediately, and a pending reconnect and
        the current listener are cancelled and joined before the websocket is
        closed. The HTTP session stays open so existing players can still be
        transferred or deleted. Repeated calls share one operation, and a
        caller cancellation is propagated only after it settles.

        Quiesce never aborts the HTTP session: a reconnect that is stuck in
        REST delays it. To bound the caller's wait, start quiesce as a task and
        shield that task inside the timeout. A direct ``wait_for(quiesce(), ...)``
        still waits for cancellation-safe shutdown after its deadline. Use
        :meth:`close` to abort an internally owned session and unblock its
        requests. A caller-owned session or cancellation-resistant task can
        still delay shutdown.

        A quiesced node refuses :meth:`connect` with :class:`NodeQuiesced`
        until :meth:`close` succeeds.

        .. versionadded:: 2.12
        """
        task = self._quiesce_task
        if task is None:
            if self._quiesced or self._closing:
                return
            self._quiesced = True
            self._mark_unavailable()
            task = self._quiesce_task = create_task(self._quiesce())
        if task is current_task():
            return
        await await_owned(task)

    async def _quiesce(self) -> None:
        """Perform one planned transport shutdown and keep the session."""
        try:
            reconnect = self._connect_task
            if reconnect is not None and not reconnect.done():
                reconnect.cancel()
            if reconnect is not None:
                await gather(reconnect, return_exceptions=True)
            self._cancel_transport_tasks()
            await self._disconnect()
        finally:
            self._quiesce_task = None

    async def _abort_http(self) -> None:
        """Close an internally owned session so requests cannot hang shutdown."""
        session = self.__session
        if not self._owns_session or session is None:
            return
        if not session.closed:
            await session.close()
            if not session.closed:
                msg = "Node HTTP session did not close."
                raise RuntimeError(msg)
        self.__session = None

    async def close(self) -> None:
        """Close the node and finish its owned teardown.

        Concurrent calls share one close operation. A caller's cancellation is
        propagated only after that operation settles. An internally created
        HTTP session is closed; a caller-supplied session is left open, so an
        already-running request on that session may delay this call.
        If an owned session or websocket fails to close, the error is propagated
        and the node remains quiesced until a later close succeeds.
        After a successful close, the node may be connected again with
        :meth:`connect` or :meth:`NodePool.add_node`.

        .. versionadded:: 2.6
        """
        task = self._close_task
        if task is None:
            self._closing = True
            task = self._close_task = create_task(self._close())
        if task is current_task():
            return
        await await_owned(task)

    async def _close(self) -> None:
        """Perform terminal teardown exactly once for current callers."""
        completed = False
        try:
            self._mark_unavailable()

            reconnect = self._connect_task
            if reconnect is not None:
                reconnect.cancel()

            # Abort REST before joining a reconnect that may be waiting on it.
            failure: Exception | None = None
            try:
                await self._abort_http()
            except Exception as error:  # noqa: BLE001 - finish other cleanup first
                failure = error
                _log.error(
                    "Failed to close node HTTP session; node remains unavailable.",
                    exc_info=error,
                    extra={"label": self._label},
                )
            if reconnect is not None:
                await gather(reconnect, return_exceptions=True)
            # Break a listener teardown that may be waiting on a task which
            # suppresses cancellation, then take over the final transport close.
            self._cancel_transport_tasks()
            try:
                await self._disconnect()
            except Exception as error:  # noqa: BLE001 - preserve both failures
                if failure is None:
                    failure = error
                else:
                    _log.error(
                        "Failed to close node websocket after an HTTP failure.",
                        exc_info=error,
                        extra={"label": self._label},
                    )
            if failure is not None:
                raise failure
            completed = True
        finally:
            self.cleanup()
            self._closing = False
            self._close_task = None
            self._quiesced = not completed
            if completed:
                _log.info(
                    "Node %s is now closed.",
                    self._label,
                    extra={"label": self._label},
                )

    def cleanup(self) -> None:
        """Clear local state while retaining any still-open owned resources."""
        self._mark_unavailable()
        if self._ws is not None and self._ws.closed:
            self._ws = None
        self._ws_task = None
        self._connect_task = None
        if self._owns_session and self.__session is not None and self.__session.closed:
            self.__session = None

    async def _ws_listener(
        self, *, player_cls: type[Player[ClientT]] | None = None
    ) -> None:
        """Listen for text payloads and recover from transport loss."""
        ws = self._ws
        if ws is None:
            msg = "Websocket is not connected but attempted to listen, report this."
            raise RuntimeError(msg)

        try:
            # async iteration hides the close/error frames we need to handle.
            while True:
                msg = await ws.receive()
                if msg.type in (
                    aiohttp.WSMsgType.CLOSE,
                    aiohttp.WSMsgType.CLOSING,
                    aiohttp.WSMsgType.CLOSED,
                    aiohttp.WSMsgType.ERROR,
                ):
                    break
                if msg.type is aiohttp.WSMsgType.TEXT:
                    task = create_task(self._handle_msg(msg.json(loads=loads)))
                    self._msg_tasks.add(task)
                    task.add_done_callback(self._msg_tasks.discard)
        except Exception:  # noqa: BLE001
            _log.exception("Websocket listener failed.", extra={"label": self._label})

        # Cancellation deliberately bypasses recovery (Node.close owns shutdown).
        self._mark_unavailable()
        if self._closing or self._quiesced:
            return
        self._client.dispatch("node_unavailable", self)
        await self._disconnect()

        # A planned close must not publish another loss or start a reconnect.
        if self._closing:
            return

        # A pending connect already owns retries until ready + sync completes.
        if self._connect_task is not None and not self._connect_task.done():
            return

        backoff = ExponentialBackoff()
        delay = backoff.delay()
        _log.warning(
            "Websocket closed with code %s. Reconnecting in %.2fs",
            ws.close_code,
            delay,
            extra={"label": self._label},
        )
        await sleep(delay)
        self._start_connect(backoff=backoff, player_cls=player_cls)

    async def _handle_msg(self, data: IncomingMessage) -> None:
        """Handle a message from the websocket.

        Parameters
        ----------
        data:
            The data to handle.
        """
        _log.debug("Event data: %s", data)
        _log.debug("Received event with op %s", data["op"])
        # Queue up events like "playerUpdate" until we receive "ready" and resumed.
        if data["op"] != "ready":
            await self._event_queue.wait()

        if data["op"] == "playerUpdate":
            guild_id = int(data["guildId"])
            player = self.get_player(guild_id)

            if player is None:
                if data["state"]["connected"] is True:
                    _log.error(
                        "Could not find player for guild %s, discarding event.",
                        guild_id,
                    )

                return

            player.update_state(data["state"])
        elif data["op"] == "stats":
            self._stats = NodeStats(data)
            self.client.dispatch("node_stats", self)
        elif data["op"] == "event":
            await self._handle_event(data)
        elif data["op"] == "ready":
            resumed = data["resumed"]
            session_id = data["sessionId"]

            _log.debug(
                "Received session ID %s", session_id, extra={"label": self._label}
            )
            self._session_id = session_id

            if resumed:
                _log.info(
                    "Successfully resumed connection with lavalink.",
                    extra={"label": self._label},
                )
            else:
                if self._version == 3:
                    _log.debug(
                        "Sending configuration to resume with key %s",
                        self._resume_key,
                        extra={"label": self._label},
                    )
                else:
                    _log.debug(
                        "Sending configuration to resume with session ID %s",
                        self._session_id,
                        extra={"label": self._label},
                    )
                await self.configure_resuming()

            # Publish the outcome together with readiness. A handshake that is
            # cancelled or replaced before this point leaves no stale outcome.
            self._resumed = resumed
            self._ready.set()
        else:
            # Of course pyright considers this to be `Never`, so this is to keep types.
            op = cast(str, data["op"])
            _log.warning("Unknown incoming message op code %s", op)

    async def _handle_event(self, data: EventPayload) -> None:
        """Handle an event from the websocket.

        Parameters
        ----------
        data:
            The data to handle.
        """
        if not (player := self.get_player(int(data["guildId"]))):
            if data["type"] == "WebSocketClosedEvent":
                # Make sure it has cleaned up properly.
                client = self.client
                guild = client.get_guild(int(data["guildId"]))
                if guild is None:
                    return

                if not (player := guild.voice_client):
                    return

                player = cast("Player[ClientT]", player)

                if player.node is not self:
                    return

                _log.debug(
                    "Received WebSocketClosedEvent for guild %s, cleaning up.",
                    guild.id,
                    extra={"label": self._label},
                )
                await player.disconnect(force=True)
                return

            _log.error(
                "Could not find player for guild %s, discarding event.",
                data["guildId"],
                extra={"label": self._label},
            )
            return

        player.dispatch_event(data)

    def voice_update(
        self,
        guild_id: int,
        session_id: str,
        data: VoiceServerUpdatePayload,
        channel_id: int,
    ) -> Coro[None]:
        """Send a voice update to the node.

        .. note::

            This is a raw Lavalink call and takes part in no coordination.
            mafic holds the guild lane around every internal call; a direct
            caller assumes that responsibility and must not interleave this
            PATCH with another mutation of the same (sessionId, guildId).

        Parameters
        ----------
        guild_id:
            The guild ID to send the update for.
        session_id:
            The **Discord** session ID to send.
        data:
            The voice server update payload to send.
        channel_id:
            The voice channel ID to connect to. Required by Lavalink>=4.2 voice state.

        Raises
        ------
        :exc:`ValueError`
            If the endpoint in the payload is ``None``.
        """
        _log.debug(
            "Sending player update to lavalink.",
            extra={"label": self._label, "guild": guild_id},
        )
        if data["endpoint"] is None:
            msg = "Discord did not provide an endpoint."
            raise ValueError(msg)

        return self.__request(
            "PATCH",
            f"sessions/{self._session_id}/players/{guild_id}",
            {
                "voice": {
                    "sessionId": session_id,
                    "endpoint": data["endpoint"],
                    "token": data["token"],
                    "channelId": str(channel_id),
                },
            },
        )

    def configure_resuming(self) -> Coro[None]:
        """Configure the node to resume."""
        data: UpdateSessionPayload
        if self._version == 3:
            _log.info(
                "Sending resume configuration to lavalink with resume key %s.",
                self._resume_key,
                extra={"label": self._label},
            )
            data = {
                "resumingKey": self._resume_key,
                "timeout": 60,
            }
        else:
            _log.info(
                "Sending resume configuration to lavalink with session ID %s.",
                self._session_id,
                extra={"label": self._label},
            )
            data = {
                "resuming": True,
                "timeout": 60,
            }

        return self.__request(
            "PATCH",
            f"sessions/{self._session_id}",
            data,
        )

    def destroy(self, guild_id: int) -> Coro[None]:
        """Destroy a player.

        .. note::

            This is a raw Lavalink call and takes part in no coordination.
            Use :meth:`Player.disconnect` for a coordinated teardown; a
            direct caller owns the ordering against other effects on the
            same (sessionId, guildId).

        Parameters
        ----------
        guild_id:
            The guild ID to destroy the player for.
        """
        _log.debug("Sending request to destroy player", extra={"label": self._label})

        return self.__request(
            "DELETE", f"sessions/{self._session_id}/players/{guild_id}"
        )

    def update(
        self,
        *,
        guild_id: int,
        track: Track | str | None = MISSING,
        position: int | None = None,
        end_time: int | None = MISSING,
        volume: int | None = None,
        no_replace: bool | None = None,
        pause: bool | None = None,
        filter: Filter | None = None,
        user_data: Mapping[str, JSONValue] = MISSING,
    ) -> Coro[PlayerPayload]:
        """Update a player.

        .. note::

            This is a raw Lavalink call and takes part in no coordination.
            Use :meth:`Player.update` for the coordinated form; a direct
            caller owns the ordering against other effects on the same
            (sessionId, guildId).

        Parameters
        ----------
        guild_id:
            The guild ID to update the player for.
        track:
            The track to update the player with.
            This can be either a :class:`Track` or an identifier.
            Setting this to ``None`` will clear the track.

            .. versionchanged:: 2.4
                The track can now be a :class:`str` to play an identifier.
        position:
            The position to update the player with.
        end_time:
            The position in the track to stop playing.
        volume:
            The volume to set.
        no_replace:
            Whether to replace the current track or leave it playing.
        pause:
            Whether to pause the player.
        filter:
            The filter to apply to the player.
        user_data:
            JSON-compatible data to associate with the track. When omitted for a
            :class:`Track`, its existing :attr:`Track.user_data` is preserved.

            This is only supported by Lavalink v4.
        """
        data: UpdatePlayerPayload = {}

        if user_data is not MISSING and track is MISSING:
            msg = "user_data cannot be updated without specifying a track."
            raise ValueError(msg)

        if self._version == 3:
            if user_data is not MISSING:
                msg = "Lavalink version 3 does not support track user data."
                raise TypeError(msg)

            if isinstance(track, Track) and track.user_data:
                msg = "Lavalink version 3 cannot preserve Track.user_data."
                raise TypeError(msg)

            if track is not MISSING:
                if isinstance(track, Track) or track is None:
                    data["encodedTrack"] = track.id if track is not None else None
                else:
                    data["identifier"] = track
        elif track is not MISSING:
            track_data: UpdatePlayerTrack = {}

            if isinstance(track, Track):
                track_data["encoded"] = track.id
                resolved_user_data = (
                    track.user_data if user_data is MISSING else user_data
                )
                track_data["userData"] = dict(resolved_user_data)
            else:
                if track is None:
                    track_data["encoded"] = None
                else:
                    track_data["identifier"] = track
                if user_data is not MISSING:
                    track_data["userData"] = dict(user_data)

            data["track"] = track_data

        if position is not None:
            data["position"] = position

        if end_time is not MISSING:
            data["endTime"] = end_time

        if volume is not None:
            data["volume"] = volume

        if pause is not None:
            data["paused"] = pause

        if filter is not None:
            data["filters"] = filter.payload

        if no_replace is not None:
            query: UpdatePlayerParams | None = {"noReplace": str(no_replace)}
        else:
            query = None

        _log.debug(
            "Sending player update to lavalink with data %s.",
            data,
            extra={"label": self._label, "guild": guild_id},
        )

        return self.__request(
            "PATCH",
            f"sessions/{self._session_id}/players/{guild_id}",
            data,
            query,
        )

    async def _create_session(self) -> aiohttp.ClientSession:
        """Create a new session for the node."""
        if self._http_timeout is None:
            return aiohttp.ClientSession(json_serialize=dumps)
        return aiohttp.ClientSession(
            json_serialize=dumps,
            timeout=self._http_timeout,
        )

    async def __request(
        self,
        method: str,
        path: str,
        json: OutgoingMessage | None = None,
        params: OutgoingParams | None = None,
    ) -> Any:  # noqa: ANN401
        """Send a request to the node.

        Parameters
        ----------
        method:
            The HTTP method to use.
        path:
            The path to send the request to, without ``/v3``
        json:
            The JSON to send.
        params:
            The query parameters to send.

        Returns
        -------
        :data:`~typing.Any`
            The JSON response from the node.
        """
        if self._closing:
            msg = "Node is closing."
            raise RequestNotSent(msg)
        if self.__session is None:
            self.__session = await self._create_session()

        session = self.__session
        if session.closed:
            msg = "Node HTTP session is closed."
            raise RequestNotSent(msg)
        uri = self._rest_uri / path

        _log.debug(
            "Sending %s request to %s and data %s.",
            method,
            uri,
            json,
            extra={"label": self._label},
        )
        async with session.request(
            method,
            uri,
            json=json,
            params=cast("Mapping[str, str] | None", params),
            headers={"Authorization": self.__password},
        ) as resp:
            _log.debug("Received status %s from lavalink.", resp.status)
            if resp.status == 204:
                return None

            if not (200 <= resp.status < 300):
                text = await resp.text()

                if resp.status == 400:
                    raise HTTPBadRequest(text)
                if resp.status == 401:
                    raise HTTPUnauthorized(text)
                elif resp.status == 404:
                    raise HTTPNotFound(text)
                else:
                    raise HTTPException(status=resp.status, message=text)

            _log.debug(
                "Received status %s from lavalink from path %s", resp.status, path
            )

            json = await resp.json(loads=loads)
            _log.debug("Received raw data %s from %s", json, path)
            return json

    async def fetch_tracks(  # noqa: PLR0911  # V3/V4 compat.
        self, query: str, *, search_type: str
    ) -> list[Track] | Playlist | None:
        r"""Fetch tracks from the node.

        Parameters
        ----------
        query:
            The query to search for.
        search_type:
            The search type to use.

        Returns
        -------
        :class:`list`\[:class:`Track`]
            A list of tracks if the load type is ``TRACK_LOADED`` or ``SEARCH_RESULT``.
        :class:`Playlist`
            A playlist if the load type is ``PLAYLIST_LOADED``.
        None
            If the load type is ``NO_MATCHES``.
        """
        if not URL_REGEX.match(query):
            query = f"{search_type}:{query}"

        data: TrackLoadingResult = await self.__request(
            "GET", "loadtracks", params={"identifier": query}
        )

        if data["loadType"] in ("empty", "NO_MATCHES"):
            return []
        elif data["loadType"] == "track":
            return [Track.from_data_with_info(data["data"])]
        elif data["loadType"] == "playlist":
            return Playlist(
                info=data["data"]["info"],
                tracks=data["data"]["tracks"],
                plugin_info=data["data"]["pluginInfo"],
            )
        elif data["loadType"] == "search":
            return [Track.from_data_with_info(track) for track in data["data"]]
        elif data["loadType"] == "error":
            raise TrackLoadException.from_data(data["data"])
        elif data["loadType"] == "TRACK_LOADED":
            return [Track.from_data_with_info(data["tracks"][0])]
        elif data["loadType"] == "PLAYLIST_LOADED":
            return Playlist(
                info=data["playlistInfo"], tracks=data["tracks"], plugin_info={}
            )
        elif data["loadType"] == "SEARCH_RESULT":
            return [Track.from_data_with_info(track) for track in data["tracks"]]
        elif data["loadType"] == "LOAD_FAILED":
            raise TrackLoadException.from_data(data["exception"])
        else:
            _log.warning("Unknown load type recieved: %s", data["loadType"])
            return None

    async def decode_track(self, track: str) -> Track:
        """Decode a track from the encoded base64 data.

        Parameters
        ----------
        track:
            The encoded track data.

        Returns
        -------
        :class:`Track`
            The decoded track.

        See Also
        --------
        :meth:`decode_tracks`
        """
        track_object: TrackWithInfo = await self.__request(
            "GET", "decodetrack", params={"encodedTrack": track}
        )

        return Track.from_data_with_info(track_object)

    async def decode_tracks(self, tracks: list[str]) -> list[Track]:
        r"""Decode a list of tracks from the encoded base64 data.

        Parameters
        ----------
        tracks:
            The encoded track data.

        Returns
        -------
        :class:`list`\[:class:`Track`]
            The decoded tracks.

        See Also
        --------
        :meth:`decode_track`
        """
        track_data: list[TrackWithInfo] = await self.__request(
            "POST", "decodetracks", json=tracks
        )

        return [Track.from_data_with_info(track) for track in track_data]

    async def fetch_plugins(self) -> list[Plugin]:
        r"""Fetch the plugins from the node.

        Returns
        -------
        :class:`list`\[:class:`Plugin`]
            The plugins from the node.
        """
        if self._version == 3:
            # Lavalink v3 keeps this route unprefixed.
            plugins: list[PluginData] = await self.__request("GET", "../plugins")
        else:
            info: Info = await self.__request("GET", "info")
            plugins = info["plugins"]

        return [Plugin(plugin) for plugin in plugins]

    async def fetch_route_planner_status(self) -> RoutePlannerStatus | None:
        """Fetch the route planner status from the node.

        Returns
        -------
        :data:`.RoutePlannerStatus`
            The route planner status from the node.
        """
        data: RoutePlannerStatusPayload | None = await self.__request(
            "GET", "routeplanner/status"
        )

        if data is None or data["class"] is None:
            return None
        elif data["class"] == "RotatingIpRoutePlanner":
            return RotatingIPRoutePlannerStatus(
                cast(RotatingIPRouteDetails, data["details"])
            )
        elif data["class"] == "NanoIpRoutePlanner":
            return NanoIPRoutePlannerStatus(cast(NanoIPRouteDetails, data["details"]))
        elif data["class"] == "RotatingNanoIpRoutePlanner":
            return RotatingNanoIPRoutePlannerStatus(
                cast(RotatingNanoIPRouteDetails, data["details"])
            )
        elif data["class"] == "BalancingIpRoutePlanner":
            return BalancingIPRoutePlannerStatus(
                cast(BalancingIPRouteDetails, data["details"])
            )
        else:
            msg = f"Unknown route planner class {data['class']}."
            raise RuntimeError(msg)

    async def unmark_failed_address(self, address: str) -> None:
        """Unmark a failed address so it can be used again.

        Parameters
        ----------
        address:
            The address to unmark.
        """
        await self.__request(
            "POST", "routeplanner/free/address", json={"address": address}
        )

    async def unmark_all_addresses(self) -> None:
        """Unmark all failed addresses so they can be used again."""
        await self.__request("POST", "routeplanner/free/all")

    async def _add_unknown_player(
        self,
        player_id: int,
        state: PlayerPayload,
        cls: type[Player[ClientT]] | None = None,
    ) -> None:
        """Add an unknown player to the node.

        Parameters
        ----------
        player_id:
            The guild ID of the player.
        state:
            The state of the player.
        cls:
            The class of the player to use.
        """
        # A live generation already speaks for this guild. Restoring a second
        # one would displace a connect that is still running through Discord,
        # because the local player is only registered after its voice server
        # update. Local absence is therefore not proof of remote ownership.
        coordinator = coordinator_for(self.client, player_id)
        if coordinator.owner is not None:
            _log.debug(
                "Skipping restored player for guild %d: a live owner exists.",
                player_id,
                extra={"label": self._label},
            )
            return

        guild = self.client.get_guild(player_id)
        if guild is None:
            guild = await self.client.fetch_guild(player_id)
            # Guild lookup may have yielded while a new player claimed ownership.
            if coordinator.owner is not None:
                _log.debug(
                    "Skipping restored player for guild %d: a live owner exists.",
                    player_id,
                    extra={"label": self._label},
                )
                return

        member = guild.me
        # discord.py can return None for a REST-only guild despite its annotation.
        if member is None:  # pyright: ignore[reportUnnecessaryComparison]
            _log.warning(
                "Skipping restored player for guild %d: "
                "bot voice state is unavailable.",
                player_id,
                extra={"label": self._label},
            )
            return

        voice_state = member.voice

        if voice_state is None:
            return

        channel = voice_state.channel

        if channel is None:
            return

        # Circular, pool -> node -> player -> pool
        from .player import Player

        player_cls: type[Player[ClientT]] = cls or Player
        player = player_cls(self.client, channel)

        # Never write the Discord cache slot unconditionally. An occupant here
        # is a protocol mafic did not create, and evicting it would strand a
        # live voice session. Guild.voice_client is the public view of exactly
        # the slot that _add_voice_client would overwrite.
        if guild.voice_client is not None:
            _log.debug(
                "Skipping restored player for guild %d: the voice slot is in use.",
                player_id,
                extra={"label": self._label},
            )
            return

        player.set_state(state)
        player._node = self  # pyright: ignore[reportPrivateUsage]
        # The restored player becomes this guild's generation, so an older
        # local instance can no longer speak for it.
        player._take_ownership()  # pyright: ignore[reportPrivateUsage]

        self.add_player(player_id, player)
        (
            key,
            _,
        ) = player.channel._get_voice_client_key()  # pyright: ignore   # noqa: PGH003
        self.client._connection._add_voice_client(  # pyright: ignore  # noqa: PGH003
            key, player
        )

    async def _remove_unknown_player(self, player_id: int) -> None:
        """Remove an unknown player from the node.

        Parameters
        ----------
        player_id:
            The guild ID of the player.
        """
        player = self._players[player_id]
        await player.disconnect(force=True)
        self.discard_player(player)

    async def sync_players(
        self, player_cls: type[Player[ClientT]] | None = None
    ) -> None:
        """Sync the players with the node.

        .. note::

            This method is called automatically when the client is ready.
            You should not need to call this method yourself.

        Parameters
        ----------
        player_cls:
            The class of the player to use.

            .. versionadded:: 2.8
        """
        players: list[PlayerPayload] = await self.__request(
            "GET", f"sessions/{self._session_id}/players"
        )
        actual_players = {int(player["guildId"]): player for player in players}
        actual_player_ids = set(actual_players.keys())
        expected_player_ids = set(self._players.keys())

        await gather(
            *(
                self._add_unknown_player(
                    player_id, actual_players[player_id], cls=player_cls
                )
                for player_id in actual_player_ids - expected_player_ids
            ),
            *(
                self._remove_unknown_player(player_id)
                for player_id in expected_player_ids - actual_player_ids
            ),
        )
