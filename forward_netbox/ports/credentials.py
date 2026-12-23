# The port the Forward client calls to decrypt a stored credential.
#
# The implementation is registered at start-up from `utilities/crypto.py`, so the client's
# modules name this port and never the crypto module. An empty registry refuses: it does
# not look for the crypto module itself.
from typing import Any
from typing import Protocol


class CredentialsNotRegistered(RuntimeError):
    """No credential implementation was registered."""


class Credentials(Protocol):
    def decrypt_secret(self, value) -> Any:
        """Return the plaintext of a stored `enc:v1:` token."""
        raise NotImplementedError


_registered = None


def register(implementation) -> None:
    """Make `implementation` what `get()` returns, replacing any earlier one."""
    global _registered
    _registered = implementation


def clear() -> None:
    global _registered
    _registered = None


def get() -> Credentials:
    if _registered is None:
        raise CredentialsNotRegistered("no credential implementation is registered")
    return _registered


def decrypt_secret(value):
    return get().decrypt_secret(value)
