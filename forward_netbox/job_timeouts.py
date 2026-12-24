# The exception the job queue raises in a job that runs out of time. The domain catches it to
# let it through its broad handlers, but may not import the queue's package, so the class is
# registered at start-up from the composition root. An empty registry refuses: it never
# looks for the queue's package itself.


class JobTimeoutNotRegistered(RuntimeError):
    """No job-timeout exception class was registered."""


_registered = None


def register(exception_class) -> None:
    """Make `exception_class` what `job_timeout_exception()` returns.

    Refuses anything that is not an exception class, so a wrong registration fails at
    start-up rather than when a handler first meets an error."""
    global _registered
    if not (
        isinstance(exception_class, type) and issubclass(exception_class, BaseException)
    ):
        raise TypeError("a job-timeout registration must be an exception class")
    _registered = exception_class


def clear() -> None:
    global _registered
    _registered = None


def job_timeout_exception():
    if _registered is None:
        raise JobTimeoutNotRegistered("no job-timeout exception class is registered")
    return _registered
