import functools
import os
import platform

import pytest

__tests__ = os.path.dirname(__file__)


def raises(msg):
    """
    Decorator to assert that a function raises a ValueError with a specific message.

    Example:
        @raises("Expected error message")
        def test_something():
            raise ValueError("Expected error message")
    """

    def inner(func):

        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            with pytest.raises(ValueError) as info:
                func(*args, **kwargs)
            exception_str = str(info.value)
            if platform.system() == "Windows":
                exception_str = exception_str.replace(__tests__ + "\\", "")
                exception_str = exception_str.replace("\\", "/")
            else:
                exception_str = exception_str.replace(__tests__ + "/", "")
            assert msg in exception_str

        return wrapper

    return inner


def counting_records(record, most):
    """Yield `record` without end, counting how many the caller pulls.

    Returns the generator and the list that grows by one per pull. Pulling more
    than `most` raises `AssertionError`, so a batch call that reads on past its
    limit fails the test instead of hanging it.
    """
    pulled = []

    def gen():
        while True:
            if len(pulled) == most:
                raise AssertionError(f"pulled more than {most} records")
            pulled.append(None)
            yield record

    return gen(), pulled
