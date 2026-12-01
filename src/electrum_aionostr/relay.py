import asyncio
import random
import secrets
import logging
from typing import Optional, Union, Iterable, Dict, List, Set, Any, Callable, NamedTuple, TYPE_CHECKING, AsyncGenerator
from dataclasses import dataclass
import time

from aiohttp import ClientSession, ClientWebSocketResponse, client_exceptions
import aiorpcx

from .event import Event
from .util import normalize_url

loads: Callable[[str], Any]
dumps: Callable[[Any], str]
try:
    import orjson
    loads = orjson.loads
    dumps = lambda obj: orjson.dumps(obj).decode()  # orjson.dumps returns bytes
except ImportError:
    import json
    loads = json.loads
    dumps = json.dumps

if TYPE_CHECKING:
    from logging import Logger
    from ssl import SSLContext
    from aiohttp_socks import ProxyConnector
    from aiohttp import ClientResponse
    from aiohttp.http import WebSocketWriter
    from aiohttp._websocket.reader import WebSocketDataQueue

# events of a subscription, None marks the end of the stored events (EOSE)
EventQueue = asyncio.Queue[Optional[Event]]

# Subscription used inside Relay
class Subscription(NamedTuple):
    filters: tuple[dict[str, Any], ...]
    queue: EventQueue

# Subscription used inside Manager,
@dataclass
class ManagerSubscription:
    output_queue: EventQueue  # queue collects all events from all relays
    filters: tuple[dict[str, Any], ...]  # filters used to subscribe
    seen_events: Set[bytes]  # event ids we have seen
    monitor: asyncio.Task # monitoring task
    only_stored: bool


class WebSocket(ClientWebSocketResponse):
    """Keeps the transport so we can abort it (aiohttp doesn't provide primitives for this)."""

    def __init__(self,
        reader: 'WebSocketDataQueue',
        writer: 'WebSocketWriter',
        protocol: Optional[str],
        response: 'ClientResponse',
        *args,
        **kwargs,
    ) -> None:
        super().__init__(reader, writer, protocol, response, *args, **kwargs)
        connection = response.connection
        assert connection is not None and connection.transport is not None
        self.transport = connection.transport  # type: asyncio.Transport

    def abort(self) -> None:
        # we abort the transport so the peer cannot make us leak sockets
        try:
            self.transport.abort()
        except AttributeError:
            pass  # already closed; raises before python 3.14.8 (fixed by cpython gh-156512)


class Relay:
    """
    Interact with a relay
    """

    DELAY_INC_MSG_PROCESSING_SLEEP = 0.005  # in seconds
    HEARTBEAT_SEC = 30  # ping interval, we reconnect if the relay doesn't answer within half of it
    CLOSE_TIMEOUT_SEC = 2
    RECONNECT_DELAY_MIN_SEC = 1
    RECONNECT_DELAY_MAX_SEC = 300
    RECONNECT_DELAY_RESET_SEC = 60  # a connection that lasted this long resets the delay

    def __init__(self,
                 url: str,
                 origin: Optional[str] = '',
                 private_key: Optional[str] = '',
                 connect_timeout: float = 1.0,
                 log: Optional['Logger'] = None,
                 ssl_context: Optional['SSLContext'] = None,
                 proxy: Optional['ProxyConnector'] = None):
        self.log = log or logging.getLogger(__name__)
        self.url = normalize_url(url)
        self.proxy = proxy
        self.client = None  # type: Optional[ClientSession]
        self.ws = None  # type: Optional[WebSocket]
        self.receive_task = None  # type: Optional[asyncio.Task]
        self.subscriptions = {}  # type: Dict[str, Subscription]
        self.event_adds = {}  # type: dict[str, asyncio.Future[list]]  # event id -> OK message
        self.notices = asyncio.Queue(maxsize=100)  # type: asyncio.Queue[str]
        self.private_key = private_key
        self.origin = origin or url
        self.connected = False
        self._connected_at = 0.0
        self._reconnect_delay = self.RECONNECT_DELAY_MIN_SEC  # upper bound, doubles with every attempt
        self.connect_timeout = connect_timeout
        self.ssl_context = ssl_context

    async def connect(self, taskgroup: Optional[aiorpcx.TaskGroup] = None) -> bool:
        if not self.client:
            connector_owner = False if self.proxy is not None else True
            self.client = ClientSession(
                connector=self.proxy, connector_owner=connector_owner, ws_response_class=WebSocket)
        try:
            self.ws = await asyncio.wait_for(
                self.client.ws_connect(
                    url=self.url,
                    origin=self.origin,
                    ssl=self.ssl_context if self.ssl_context is not None else True,
                    heartbeat=self.HEARTBEAT_SEC,
                ),
                self.connect_timeout)
        except Exception as e:
            self.log.info(f"Cannot connect to {self.url}: {e!r}")
            await self.client.close()
            self.client = None
            return False
        except asyncio.CancelledError:
            # the Manager might cancel the connection attempt if it takes too long, we still
            # need to clean up the client
            await self.client.close()
            self.client = None
            raise
        self._connected_at = time.monotonic()
        if self.receive_task is None and taskgroup:
            self.receive_task = await taskgroup.spawn(self._receive_messages())
        elif self.receive_task is None:
            self.receive_task = asyncio.create_task(self._receive_messages())
        self.connected = True  # set before the timeout, so we don't get canceled by Manager
        await asyncio.sleep(0.01)  # hack to give _receive_messages time to handle auth req before we send other events
        self.log.info("Connected to %s", self.url)
        return True

    async def reconnect(self) -> None:
        """Only called by the receive task."""
        assert self.ws is not None
        self.ws.abort()
        await self.ws.close()  # does not wait for the relay, as the transport is gone
        if time.monotonic() - self._connected_at >= self.RECONNECT_DELAY_RESET_SEC:
            self._reconnect_delay = self.RECONNECT_DELAY_MIN_SEC
        while True:
            # also doubles if the relay accepts us and then closes the connection again
            self._reconnect_delay = min(2 * self._reconnect_delay, self.RECONNECT_DELAY_MAX_SEC)
            await asyncio.sleep(random.uniform(self.RECONNECT_DELAY_MIN_SEC, self._reconnect_delay))
            if await self.connect():
                break
        for sub_id, sub in list(self.subscriptions.items()):
            self.log.debug("resubscribing to %s", sub.filters)
            await self.send(["REQ", sub_id, *sub.filters])

    async def close(self, taskgroup: Optional[aiorpcx.TaskGroup] = None) -> None:
        if self.receive_task:
            self.receive_task.cancel() # fixme: this will cancel taskgroup
        if self.ws:
            asyncio.get_running_loop().call_later(self.CLOSE_TIMEOUT_SEC, self.ws.abort)
            if taskgroup:
                await taskgroup.spawn(self.ws.close())
            else:
                await self.ws.close()
        if self.client:
            if taskgroup:
                await taskgroup.spawn(self.client.close())
            else:
                await self.client.close()
        self.connected = False

    async def _receive_messages(self) -> None:
        assert self.ws is not None
        while True:
            # sleep a bit between each message, to mitigate CPU-DOS (verifying signatures is expensive):
            await asyncio.sleep(self.DELAY_INC_MSG_PROCESSING_SLEEP)
            try:
                message = await self.ws.receive_str()
                if len(message) > 64000:
                    self.log.debug(f"got too long message from {self.url=}: {len(message)=}")
                    continue  # not storing or handling msg > this limit
                message = loads(message)

                self.log.debug(message)  # FIXME spammy (or at least log which relay it's coming from)
                if message[0] == 'EVENT':
                    sub_id = message[1]
                    sub = self.subscriptions[sub_id]  # can raise KeyError for unknown sub_id
                    # note: - Event.from_json will do basic validation, and sigcheck.
                    #       - The sigcheck is expensive -- we could perhaps pre-calc the event_id,
                    #         store a per-relay per-sub "seen" event_id set, and discard duplicates.
                    #         To make it harder for malicious relay to CPU-DOS us.
                    event = Event.from_json(message[2])
                    # TODO validate if event is actually related to sub? by matching sub.filters
                    await sub.queue.put(event)
                elif message[0] == 'EOSE':
                    sub_id = message[1]
                    sub = self.subscriptions[sub_id]  # can raise KeyError for unknown sub_id
                    await sub.queue.put(None)
                elif message[0] == 'OK':
                    if message[1] in self.event_adds:
                        self.event_adds[message[1]].set_result(message)
                elif message[0] == 'NOTICE':
                    if self.notices.full():
                        self.notices.get_nowait()  # remove the oldest notice to store new one
                    self.notices.put_nowait(message[1])
                elif message[0] == 'AUTH':
                    await self.authenticate(message[1])
                else:
                    self.log.debug(f"Unknown message from relay {self.url}: {str(message)}")
            except (IndexError, KeyError):
                await asyncio.sleep(0.1)
                continue
            except asyncio.CancelledError:
                return
            except client_exceptions.WSMessageTypeError:  #  raised by ws.receive_str when connection is closed
                await self.reconnect()
            except Exception as e:
                self.log.exception("")
                await asyncio.sleep(5)

    async def send(self, message: list) -> None:
        """Does nothing if the connection is closed: the receive task reconnects and resubscribes."""
        assert self.ws is not None
        try:
            await self.ws.send_str(dumps(message))
        except client_exceptions.ClientConnectionError:
            pass

    async def add_event(self, event: Union[Event, dict], check_response: bool = False) -> Optional[str]:
        assert self.ws is not None
        if isinstance(event, Event):
            event = event.to_json_object()
        event_id = event['id']
        message = dumps(["EVENT", event])
        # not self.send(): raises ClientConnectionError if the connection is closed
        if not check_response:
            await self.ws.send_str(message)
            return None
        self.event_adds[event_id] = asyncio.Future()
        try:
            await self.ws.send_str(message)
            response = await self.event_adds[event_id]
        finally:
            del self.event_adds[event_id]
        return response[1]

    async def subscribe(
        self,
        taskgroup: aiorpcx.TaskGroup,
        sub_id: str,
        *filters: dict[str, Any],
        queue: Optional[EventQueue] = None,
    ) -> EventQueue:
        self.subscriptions[sub_id] = Subscription(filters=filters, queue=queue or asyncio.Queue(maxsize=50))
        await taskgroup.spawn(self.send(["REQ", sub_id, *filters]))
        return self.subscriptions[sub_id].queue

    async def unsubscribe(self, sub_id: str) -> None:
        self.subscriptions.pop(sub_id, None)
        await self.send(["CLOSE", sub_id])

    async def authenticate(self, challenge: str) -> None:
        if not self.private_key:
            import warnings
            warnings.warn("private key required to authenticate")
            return
        from .key import PrivateKey
        if self.private_key.startswith('nsec'):
            from .util import from_nip19
            pk = from_nip19(self.private_key)['object']
        else:
            pk = PrivateKey(bytes.fromhex(self.private_key))
        auth_event = Event(
            kind=22242,
            pubkey=pk.public_key.hex(),
            tags=[
                ['challenge', challenge],
                ['relay', self.url]
            ]
        )
        auth_event = auth_event.sign(pk.hex())
        await self.send(["AUTH", auth_event.to_json_object()])
        await asyncio.sleep(0.1)

    async def __aenter__(self) -> 'Relay':
        await self.connect()
        return self

    async def __aexit__(self, ex_type, ex, tb) -> None:
        await self.close()


class Manager:
    """
    Manage a collection of relays
    """
    # time after which we assume a relay won't send us any more messages for a requested filter
    EOSE_TIMEOUT_SEC = 60

    def __init__(self,
                 relays: Optional[Iterable[str]] = None,
                 origin: Optional[str] = 'aionostr',
                 private_key: Optional[str] = None,
                 log: Optional['Logger'] = None,
                 ssl_context: Optional['SSLContext'] = None,
                 proxy: Optional['ProxyConnector'] = None,
                 connect_timeout: Optional[float] = None):
        self.log = log or logging.getLogger(__name__)
        self._proxy = proxy
        self._connect_timeout = connect_timeout if connect_timeout else 5 if not proxy else 10
        self._ssl_context = ssl_context
        self._private_key = private_key
        self._origin = origin
        self.relays = [Relay(
            r,
            origin=origin,
            private_key=private_key,
            log=log,
            ssl_context=ssl_context,
            proxy=proxy,
            connect_timeout=self._connect_timeout)
            for r in set([normalize_url(url) for url in relays] if relays else [])]
        self.subscriptions = {}  # type: Dict[str, ManagerSubscription]
        self._subscription_lock = asyncio.Lock()
        self.connected = False
        self._connectlock = asyncio.Lock()
        self.taskgroup = aiorpcx.TaskGroup()

    @property
    def private_key(self) -> Optional[str]:
        return self._private_key

    @private_key.setter
    def private_key(self, pk: Optional[str]) -> None:
        for relay in self.relays:
            relay.private_key = pk

    def add(self, url: str, **kwargs) -> None:
        self.relays.append(Relay(url, **kwargs))

    @staticmethod
    async def monitor_queues(
        queues: Iterable[EventQueue],
        output: EventQueue,
        seen: Set[bytes],
        only_stored: bool,
    ) -> None:
        async def func(queue: EventQueue) -> None:
            while True:
                result = await queue.get()
                if result:
                    eid = result.id_bytes
                    if eid not in seen:
                        seen.add(eid)
                        await output.put(result)
                else:
                    if only_stored:  # EOSE message
                        # put none back on queue in case we update relays during this query, so the
                        # next monitoring task for this relay will return again here instead of waiting
                        # for another EOSE
                        await queue.put(None)
                        return

        tasks = [func(queue) for queue in queues]
        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            # don't shut down the output queue, we just want to update the relays
            return

        # if all tasks naturally returned (not cancelled) we got an EOSE of each relay (only_stored).
        await output.put(None)
        assert only_stored

    async def broadcast(self, relays: Iterable[Relay], func: str, *args, **kwargs) -> None:
        """ returns when all tasks completed. timeout is enforced """
        results = []
        for relay in relays:
            coro = asyncio.wait_for(getattr(relay, func)(*args, **kwargs), timeout=self._connect_timeout)
            results.append(await self.taskgroup.spawn(coro))

        if not results:
            return
        self.log.debug("Waiting for %s", func)
        done, _ = await asyncio.wait(results, return_when=asyncio.ALL_COMPLETED)
        for task in done:
            try:
                task.result()
            except asyncio.TimeoutError:
                pass
            except Exception:
                self.log.exception("Exception in broadcast task")

    async def connect(self) -> None:
        async with self._connectlock:
            if not self.connected:
                await self.broadcast(self.relays, 'connect', self.taskgroup)
                self.connected = True
                tried = len(self.relays)
                connected = [relay for relay in self.relays if relay.connected]
                success = len(connected)
                self.relays = connected
                self.log.info("Connected to %d out of %d relays", success, tried)

    async def close(self) -> None:
        await self.broadcast(self.relays, 'close', self.taskgroup)
        await self.taskgroup.cancel_remaining()
        self.connected = False
        if self._proxy:
            await self._proxy.close()
            self._proxy = None

    async def add_event(self, event: Union[Event, dict]) -> Optional[str]:
        """ waits until one of the tasks succeeds, or raises timeout"""
        queue: asyncio.Queue[Optional[str]] = asyncio.Queue()
        async def _add_event(relay: Relay) -> None:
            try:
                result = await relay.add_event(event, check_response=True)
            except Exception as e:
                self.log.info(f'add_event: failed with {relay.url}')
                return
            await queue.put(result)
        for relay in self.relays:
            await self.taskgroup.spawn(_add_event(relay))
        result = await asyncio.wait_for(queue.get(), timeout=self._connect_timeout)
        return result

    async def subscribe(self, sub_id: str, only_stored: bool, *filters: dict[str, Any]) -> EventQueue:
        """Apply the given filter to all relays and return a queue that collects incoming events"""
        relay_queues = []
        async with self._subscription_lock:
            for relay in self.relays:
                if sub_id not in relay.subscriptions:
                    relay_queues.append(await relay.subscribe(self.taskgroup, sub_id, *filters))
                else:  # relay is already subscribed to this sub_id
                    relay_queues.append(relay.subscriptions[sub_id].queue)

            if sub_id not in self.subscriptions:  # create new output queue
                output_queue: EventQueue = asyncio.Queue()
                seen_events: Set[bytes] = set()
                subscription = ManagerSubscription(
                    monitor=await self.taskgroup.spawn(
                        self.monitor_queues(
                            relay_queues,
                            output_queue,
                            seen_events,
                            only_stored,
                        )
                    ),
                    filters=filters,
                    output_queue=output_queue,
                    seen_events=seen_events,
                    only_stored=only_stored,
                )
                self.subscriptions[sub_id] = subscription
            else:  # update existing subscription
                subscription = self.subscriptions[sub_id]
                subscription.monitor.cancel()  # stop the old monitoring task
                output_queue = subscription.output_queue
                subscription.monitor = await self.taskgroup.spawn(  # start a new monitoring task
                    self.monitor_queues(
                        relay_queues,
                        output_queue,
                        subscription.seen_events,
                        subscription.only_stored,
                    )
                )
        return output_queue

    async def unsubscribe(self, sub_id: str) -> None:
        async with self._subscription_lock:
            await self.broadcast(self.relays, 'unsubscribe', sub_id)
            if sub_id in self.subscriptions:
                self.subscriptions[sub_id].monitor.cancel()
                self.subscriptions.pop(sub_id, None)

    async def update_relays(self, updated_relay_list: Iterable[str]) -> None:
        """Dynamically update the relays of an existing Manager instance"""
        if not self.connected:
            raise NotInitialized("Manager is not connected")

        changes: bool = False
        updated_relay_list = set(normalize_url(url) for url in updated_relay_list)
        self.log.debug(f"Updating relays, new list: {updated_relay_list}" )
        # add relays that are not already connected
        new_relays = []
        for relay_url in updated_relay_list:
            if relay_url in [relay.url for relay in self.relays]:
                continue
            new_relay = Relay(
                relay_url,
                origin=self._origin,
                private_key=self._private_key,
                log=self.log,
                ssl_context=self._ssl_context,
                proxy=self._proxy,
                connect_timeout=self._connect_timeout)
            new_relays.append(new_relay)
        if new_relays:
            changes = True
            async with self._connectlock:
                await self.broadcast(new_relays, 'connect', self.taskgroup)
                connected_relays = [relay for relay in new_relays if relay.connected]
                self.relays.extend(connected_relays)
                self.log.info("Connected to %d out of %d new relays", len(connected_relays), len(new_relays))

        # remove relays that are no longer in the updated list
        remove_relays: List[Relay] = []
        for relay in self.relays:
            if relay.url not in updated_relay_list:
                remove_relays.append(relay)
        if remove_relays:
            changes = True
            async with self._connectlock:
                await self.broadcast(remove_relays, 'close', self.taskgroup)
                self.relays = [relay for relay in self.relays if relay not in remove_relays]
                self.log.info("Removed %d relays", len(remove_relays))

        # refresh subscriptions
        if changes:
            for sub_id, subscription in self.subscriptions.items():
                await self.subscribe(sub_id, subscription.only_stored, *subscription.filters)

    async def __aenter__(self) -> 'Manager':
        await self.taskgroup.__aenter__()
        await self.connect()
        return self

    async def __aexit__(self, ex_type, ex, tb) -> None:
        await self.close()
        await self.taskgroup.__aexit__(ex_type, ex, tb)

    async def get_events(
        self,
        *filters: dict[str, Any],
        only_stored: bool = True,
        single_event: bool = False,
        filter_future_events_sec: Optional[int] = 3600,
    ) -> AsyncGenerator[Event, None]:
        """
        Request events matching *filters from our connected relays.
        *filters: dicts representing the <filtersX> json in NIP-01
                  https://github.com/nostr-protocol/nips/blob/master/01.md#communication-between-clients-and-relays
        only_stored: stops the subscription after the relays have sent all events they currently know
                     of and will not keep waiting for future events.
        """
        sub_id = secrets.token_hex(4)
        queue = await self.subscribe(sub_id, only_stored, *filters)
        try:
            while True:
                # if only_stored is False we will wait forever on new events as we are also interested
                # in receiving future events. If only_stored is True we will either wait until we
                # got an EOSE from each relay (None) or until timeout.
                event: Optional[Event] = await asyncio.wait_for(
                    queue.get(),
                    timeout=self.EOSE_TIMEOUT_SEC if only_stored else None,
                )
                if event is None:
                    self.log.debug(f"received all stored events (EOSE).")
                    return

                # validate event: sigcheck already done in Event.__init__
                assert event.sig is not None
                # validate event: timestamp should not be in the future
                if filter_future_events_sec is not None:
                    if event.created_at > time.time() + filter_future_events_sec:
                        self.log.debug(f"event {event.id} too far into future")
                        continue
                yield event
                if single_event:
                    break
        except asyncio.TimeoutError:
            self.log.debug(f"received all stored events (timeout).")
        finally:
            # always clean up the subscription when exiting this context.
            # the 'yield' raises GeneratorExit when this generator gets garbage collected after the
            # consumer leaves it. https://peps.python.org/pep-0342/#specification-summary
            await self.unsubscribe(sub_id)
            self.log.debug(f"subscription {sub_id} closed")

class NotInitialized(Exception):
    pass

