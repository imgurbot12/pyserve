"""
PyServe Socket Client Utilities
"""
import socket
import asyncio
from abc import abstractmethod
from ssl import SSLContext, SSLSession
from typing import Awaitable, Optional, Protocol, Tuple, TypeVar, Union
from typing_extensions import Self

from .abc import RawAddr

#** Variables **#
__all__ = ['AbstractClient', 'TcpAsyncClient', 'UdpAsyncClient']

T        = TypeVar('T')
Bytes    = Union[bytes, bytearray, memoryview]
SockPair = Tuple[asyncio.StreamReader, asyncio.StreamWriter]

#** Function **#

async def backported_start_tls(
    writer:     asyncio.StreamWriter,
    sslcontext: SSLContext, *,
    server_hostname:       Optional[str]   = None,
    ssl_handshake_timeout: Optional[float] = None,
    ssl_shutdown_timeout:  Optional[float] = None,
):
    """
    Backported StartTLS

    Method is not available until py3.11 but this library supports py3.8
    Source (https://github.com/python/cpython/blob/3.14/Lib/asyncio/streams.py)
    """
    loop:      asyncio.AbstractEventLoop    = getattr(writer, '_loop')
    protocol:  asyncio.StreamReaderProtocol = getattr(writer, '_protocol')
    transport: asyncio.Transport            = getattr(writer, '_transport')
    server_side = getattr(protocol, '_client_connected_cb') is not None
    await writer.drain()
    new_transport = await loop.start_tls(
        transport, protocol, sslcontext,
        server_side=server_side, server_hostname=server_hostname,
        ssl_handshake_timeout=ssl_handshake_timeout,
        ssl_shutdown_timeout=ssl_shutdown_timeout)
    setattr(writer, '_transport', new_transport)
    getattr(protocol, '_replace_transport')(new_transport)

#** Classes **#

class AbstractClient(Protocol):
    """
    Abstract async socket client
    """
    socket:  socket.socket
    timeout: Optional[float]

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_):
        self.close()

    async def _wait(self,
        co: Awaitable[T], timeout: Optional[float] = None) -> T:
        """
        Wait until coroutine has completed with timeout control
        """
        inner = co if timeout is None else asyncio.wait_for(co, timeout)
        return await inner

    def set_timeout(self, timeout: Optional[float] = None) -> None:
        """
        Configure global socket timeout for read/write operations
        """
        self.timeout = timeout

    def bind_interface(self, interface: bytes) -> None:
        """
        Bind socket to a particular interface
        """
        self.socket.setsockopt(
            socket.SOL_SOCKET, socket.SO_BINDTODEVICE, interface)

    @abstractmethod
    async def connect(self, addr: RawAddr):
        raise NotImplementedError

    @abstractmethod
    async def recv(self, nbytes: int, timeout: Optional[float] = None) -> bytes:
        raise NotImplementedError

    @abstractmethod
    async def send(self, data: Bytes, timeout: Optional[float] = None) -> None:
        raise NotImplementedError

    @abstractmethod
    def close(self):
        raise NotImplementedError

class TcpAsyncClient(AbstractClient):
    """
    Simple async TCP client implementation
    """
    __slots__ = ('loop', 'timeout', 'rw', 'force_proto')

    rw: Optional[SockPair]

    def __init__(self,
        timeout: Optional[float] = None, force_proto: bool = True):
        self.loop        = asyncio.get_running_loop()
        self.timeout     = timeout
        self.socket      = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.rw          = None
        self.force_proto = force_proto
        self.socket.setblocking(False)

    def _socket(self) -> SockPair:
        """
        Retrieve socket reader/writer pair once connected
        """
        if self.rw is None:
            raise ConnectionError('Not connected')
        return self.rw

    async def wrap_ssl(self,
        ctx:             SSLContext,
        server_hostname: Optional[str] = None,
    ) -> None:
        """
        Wrap socket in SSL context and complete handshake
        """
        _, writer = self._socket()
        if hasattr(writer, 'start_tls'):
            await writer.start_tls(
                sslcontext=ctx,
                server_hostname=server_hostname,
                ssl_handshake_timeout=self.timeout,
            )
        else:
            await backported_start_tls(
                writer=writer,
                sslcontext=ctx,
                server_hostname=server_hostname,
                ssl_handshake_timeout=self.timeout,
            )

    async def connect(self, addr: RawAddr):
        """
        Connect to the TCP server at the specified address
        """
        if self.rw is not None:
            raise ConnectionError('Already connected')
        await self.loop.sock_connect(self.socket, addr)
        self.rw = await asyncio.open_connection(
            sock=self.socket)

    async def recv(self, nbytes: int, timeout: Optional[float] = None) -> bytes:
        """
        Receive a response from the TCP server
        """
        reader, _ = self._socket()
        task      =  reader.read(nbytes) \
            if self.force_proto else \
            self.loop.sock_recv(self.socket, nbytes)
        return await self._wait(task, timeout or self.timeout)

    async def send(self, data: Bytes, timeout: Optional[float] = None) -> None:
        """
        Send data to the TCP server
        """
        if self.force_proto:
            _, writer = self._socket()
            writer.write(data)
        else:
            task = self.loop.sock_sendall(self.socket, data)
            await self._wait(task, timeout or self.timeout)

    def close(self):
        """
        Close socket connection and client
        """
        if self.rw is None:
            return
        _, writer = self.rw
        writer.close()
        self.socket.close()
        self.rw = None

class UdpAsyncClient(AbstractClient):
    """
    Simple async UDP client implementation
    """
    __slots__ = ('loop', 'socket', 'timeout', '_addr', '_dgram')

    def __init__(self,
        timeout: Optional[float] = None, force_proto: bool = True):
        self.loop    = asyncio.get_running_loop()
        self.socket  = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.timeout = timeout
        self.socket.setblocking(False)
        self._addr  = None
        self._dgram = None \
            if hasattr(self.loop, 'sock_recvfrom') and not force_proto else \
            _UdpClientBackport(self.loop, self.socket)

    def _getaddr(self, addr: Optional[RawAddr]) -> RawAddr:
        """
        Retrieve the address of the UDP server or raise an error
        """
        addr = addr or self._addr
        if addr is not None:
            return addr
        raise RuntimeError(f'UDP socket is not connected. No address')

    async def connect(self, addr: RawAddr) -> None:
        """
        Configure a default address for UDP client to use
        """
        self._addr = addr

    async def send(self, data: Bytes, timeout: Optional[float] = None) -> None:
        """
        Send data to default UDP server configured with `connect`
        """
        await self.sendto(data, timeout=timeout)

    async def recv(self, nbytes: int, timeout: Optional[float] = None) -> bytes:
        """
        Receive data from UDP server at the address configured with `connect`
        """
        expected   = self._getaddr(None)
        data, addr = await self.recvfrom(nbytes, timeout=timeout)
        if addr is not None and addr != expected:
            raise RuntimeError(f'Unexpected response from address {addr}')
        return data

    async def recvfrom(self,
        nbytes: int, timeout: Optional[float] = None) -> Tuple[bytes, RawAddr]:
        """
        Wait for an inbound message over UDP socket connection
        """
        task = self.loop.sock_recvfrom(self.socket, nbytes) \
            if self._dgram is None else \
            self._dgram.recvfrom()
        return await self._wait(task, timeout or self.timeout)

    async def sendto(self,
        data:    Bytes,
        addr:    Optional[RawAddr] = None,
        timeout: Optional[float]   = None,
    ) -> None:
        """
        Send a message over the UDP socket with the given bytes and address
        """
        addr = self._getaddr(addr)
        task = self.loop.sock_sendto(self.socket, data, addr) \
            if self._dgram is None else \
            self._dgram.sendto(data, addr)
        await self._wait(task, timeout or self.timeout)

    def close(self):
        """
        Close the client connection to server
        """
        if self.socket._closed:
            return
        self.socket.close()
        if self._dgram is not None:
            self._dgram.close()

class _UdpClientBackport:
    """
    UDP client backported support system.

    `loop.sock_sendto` and `loop.sock_recvfrom` were not introduced until py3.11
    and so this method uses the old `asyncio.create_datagram_endpoint` method
    to handle socket interactions safely and asyncly.
    """
    __slots__ = ('loop', 'socket', 'tport', 'proto')

    socket: socket.socket
    tport:  Optional[asyncio.DatagramTransport]
    proto:  Optional['_UdpProtocol']

    def __init__(self, loop: asyncio.AbstractEventLoop, socket: socket.socket):
        self.loop   = loop
        self.socket = socket
        self.tport  = None
        self.proto  = None

    async def _connect(self) -> Tuple[asyncio.DatagramTransport, '_UdpProtocol']:
        """
        Establish UDP datagram endpoint used to send and receive data
        """
        if self.tport is None or self.proto is None:
            self.tport, self.proto = await self.loop.create_datagram_endpoint(
                _UdpProtocol, sock=self.socket)
        return (self.tport, self.proto)

    async def recvfrom(self) -> Tuple[bytes, RawAddr]:
        """
        Wait for message to be passed over datagram protocol queue
        """
        _, protocol = await self._connect()
        message = await protocol.queue.get()
        if isinstance(message, Exception):
            raise message
        return message

    async def sendto(self, data: Bytes, addr: RawAddr) -> None:
        """
        Send message via datagram transport
        """
        transport, _ = await self._connect()
        transport.sendto(data, addr)

    def close(self):
        """
        Close transport and protocol
        """
        if self.tport is not None:
            self.tport.close()

class _UdpProtocol(asyncio.DatagramProtocol):
    """
    DatagramProtocol implementation used for _UdpClientBackport
    """
    __slots__ = ('queue', 'closed', )

    def __init__(self):
        self.queue  = asyncio.Queue()
        self.closed = asyncio.Event()

    def datagram_received(self, data: bytes, addr: RawAddr) -> None:
        self.queue.put_nowait((data, addr))

    def error_received(self, exc: Exception) -> None:
        self.queue.put_nowait(exc)

    def connection_lost(self, exc: Optional[Exception]) -> None:
        self.closed.set()
        if exc is not None:
            self.queue.put_nowait(exc)
