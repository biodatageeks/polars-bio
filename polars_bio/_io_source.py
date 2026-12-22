"""Polars IO-plugin registration with consistent error types across polars versions."""

from typing import Any, Callable, Iterator

import polars as pl
from polars.io.plugins import register_io_source as _register_io_source

from .polars_bio import redact_url


def register_io_source(
    io_source: Callable[..., Iterator[pl.DataFrame]], **kwargs: Any
) -> pl.LazyFrame:
    """Register ``io_source`` as a polars IO plugin.

    Polars 1.x wraps any exception raised by an IO source, its own errors
    included, in ``pl.exceptions.ComputeError``; polars 2.x propagates it
    unchanged. Re-raise everything as ``ComputeError`` so callers see the same
    error type on both versions.
    """

    def _source(*args: Any) -> Iterator[pl.DataFrame]:
        try:
            yield from io_source(*args)
        except Exception as e:
            message = str(e)
            safe = redact_url(message)
            if safe != message:
                # Chaining the original error would print the signed path again.
                raise pl.exceptions.ComputeError(safe) from None
            if isinstance(e, pl.exceptions.ComputeError):
                raise
            raise pl.exceptions.ComputeError(f"{type(e).__name__}: {message}") from e

    return _register_io_source(_source, **kwargs)
