# The holder each port of slice 5 keeps its one implementation in. The composition root
# registers the implementation at start-up; an empty slot refuses and never looks for an
# implementation itself.


class PortNotRegistered(RuntimeError):
    """No implementation was registered for a port."""


class Slot:
    def __init__(self, name):
        self._name = name
        self._implementation = None

    def register(self, implementation):
        """Make `implementation` what `get()` returns, replacing any earlier one."""
        self._implementation = implementation

    def clear(self):
        self._implementation = None

    def get(self):
        if self._implementation is None:
            raise PortNotRegistered(f"no {self._name} implementation is registered")
        return self._implementation
