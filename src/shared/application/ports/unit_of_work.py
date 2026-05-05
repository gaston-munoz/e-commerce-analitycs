from __future__ import annotations

from typing import Protocol


class UnitOfWork(Protocol):
    """Transactional boundary. Adapters implement as async context managers
    that begin a transaction on enter and commit on successful exit.
    """

    async def __aenter__(self) -> "UnitOfWork": ...

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None: ...

    async def commit(self) -> None: ...

    async def rollback(self) -> None: ...
