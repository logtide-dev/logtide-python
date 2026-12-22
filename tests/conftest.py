"""Most tests point their clients at no server: closing them must not wait for one.

The real shutdown timeouts are covered in test_transport.py.
"""

from logtide_sdk._sender import Sender

_close = Sender.close


def _close_quickly(self: Sender, timeout: float) -> None:
    _close(self, min(timeout, 0.3))


setattr(Sender, "close", _close_quickly)  # noqa: B010
