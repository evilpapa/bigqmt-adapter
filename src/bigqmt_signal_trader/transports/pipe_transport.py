"""QMT-side client for a local Windows named pipe."""

import sys

from ._ipc_common import ConsoleLogger, DEFAULT_PIPE_NAME, local_pipe_name
from .base import TransportError
from .serial_transport import DEFAULT_MAX_FRAME_BYTES, SerialTransport


def open_pipe_client(name):
    if sys.platform != "win32":
        raise TransportError("Named pipe transport requires Windows")
    from ._win_pipe import PipeClient

    return PipeClient(local_pipe_name(name))


class PipeTransport(SerialTransport):
    """Reuse framed IPC; only the byte stream changes, never the RPC dispatch."""

    name = "pipe"
    link_label = "命名管道"
    _logger = ConsoleLogger("[bigqmt_pipe]")

    def __init__(self, account_id="", print_prefix="[bigqmt_rpc]", name=DEFAULT_PIPE_NAME,
                 max_frame_bytes=DEFAULT_MAX_FRAME_BYTES):
        super().__init__(account_id=account_id, print_prefix=print_prefix,
                         port=local_pipe_name(name), max_frame_bytes=max_frame_bytes)

    def _open_port(self):
        return open_pipe_client(self.port)
