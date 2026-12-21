"""Base classes of the failures a Foz Data process reports without a traceback."""


class FozError(Exception):
    """An expected operational failure.

    Its message is written for the person running a command: it names what
    failed and never holds a secret. The ``foz`` command line prints it as one
    line and exits 1. A failure that signals a bug must not inherit from it.
    """


class ConfigurationError(FozError, ValueError):
    """A setting is missing or cannot work; the message names the variable."""
