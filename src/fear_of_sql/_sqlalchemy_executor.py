from collections.abc import Mapping, Sequence
from typing import Any

from sqlalchemy import CursorResult
from sqlalchemy.ext.asyncio import AsyncConnection


class SQLAlchemyAsyncExecutor:
    def __init__(self, executor: AsyncConnection) -> None:
        self._executor = executor

    async def _exec(
        self, sql: str, args: tuple[object, ...]
    ) -> CursorResult[Any]:
        return await self._executor.exec_driver_sql(
            sql, args, execution_options={"no_parameters": True}
        )

    async def fetch_one(
        self, sql: str, args: tuple[object, ...]
    ) -> Mapping[str, Any] | None:
        result = await self._exec(sql, args)
        return result.mappings().first()  # type: ignore[return-value]

    async def fetch_all(
        self, sql: str, args: tuple[object, ...]
    ) -> Sequence[Mapping[str, Any]]:
        result = await self._exec(sql, args)
        return result.mappings().all()  # type: ignore[return-value]

    async def execute(self, sql: str, args: tuple[object, ...]) -> int:
        result = await self._exec(sql, args)
        return 0 if result.rowcount == -1 else result.rowcount
