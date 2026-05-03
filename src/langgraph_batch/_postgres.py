from __future__ import annotations

import asyncio
import datetime
import hashlib
import re
import typing
import uuid
from collections import defaultdict

from langgraph.types import Command

from langgraph_batch._scheduler import (
    _coerce_resume,
    _config,
    _has_interrupts_on_next,
    _is_submit_input,
    _merge_submit_inputs,
)

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class PostgresScheduler:
    """Durable LangGraph Batch scheduler backed by PostgreSQL.

    The scheduler persists delayed poll jobs in PostgreSQL and uses advisory
    locks to serialize graph execution by ``(graph_id, thread_id)`` across
    worker processes.
    """

    def __init__(
        self,
        dsn: str,
        *,
        table_name: str = "langgraph_batch_scheduler_jobs",
        worker_id: str | None = None,
        retry_backoff_seconds: float = 60,
        job_lock_timeout_seconds: float = 300,
    ) -> None:
        _validate_identifier(table_name)
        self.dsn = dsn
        self.table_name = table_name
        self.worker_id = worker_id or f"langgraph-batch-{uuid.uuid4()}"
        self.retry_backoff_seconds = retry_backoff_seconds
        self.job_lock_timeout_seconds = job_lock_timeout_seconds
        self._graphs: dict[str, typing.Any] = {}
        self._locks: defaultdict[tuple[str, str], asyncio.Lock] = defaultdict(
            asyncio.Lock
        )
        self._active_keys: set[tuple[str, str]] = set()

    def register_graph(self, graph_id: str, graph: typing.Any) -> None:
        self._graphs[graph_id] = graph

    async def setup(self) -> None:
        """Create the scheduler table and indexes if they do not exist."""
        async with await self._connect(autocommit=True) as conn:
            await conn.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {self.table_name} (
                    id BIGSERIAL PRIMARY KEY,
                    graph_id TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    input JSONB NOT NULL,
                    run_at TIMESTAMPTZ NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL DEFAULT 'pending',
                    locked_by TEXT,
                    locked_at TIMESTAMPTZ,
                    lock_expires_at TIMESTAMPTZ,
                    last_error TEXT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """
            )
            await conn.execute(
                f"""
                ALTER TABLE {self.table_name}
                ADD COLUMN IF NOT EXISTS lock_expires_at TIMESTAMPTZ
                """
            )
            await conn.execute(
                f"""
                CREATE INDEX IF NOT EXISTS {self.table_name}_pending_run_at_idx
                ON {self.table_name} (run_at, id)
                WHERE status = 'pending'
                """
            )
            await conn.execute(
                f"""
                CREATE INDEX IF NOT EXISTS {self.table_name}_running_expires_idx
                ON {self.table_name} (lock_expires_at, id)
                WHERE status = 'running'
                """
            )

    async def submit(
        self,
        *,
        graph_id: str,
        thread_id: str,
        input: dict[str, typing.Any],
    ) -> None:
        key = (graph_id, thread_id)
        if key in self._active_keys:
            await self._insert_job(
                graph_id=graph_id,
                thread_id=thread_id,
                input=input,
                run_at=_utc_now(),
            )
            return
        await self._invoke_when_available(graph_id, thread_id, input)

    async def schedule_poll(
        self,
        *,
        graph_id: str,
        thread_id: str,
        input: dict[str, typing.Any],
        after_seconds: float,
    ) -> None:
        await self._insert_job(
            graph_id=graph_id,
            thread_id=thread_id,
            input=input,
            run_at=_utc_now() + datetime.timedelta(seconds=after_seconds),
        )

    async def resume(
        self,
        *,
        graph_id: str,
        thread_id: str,
        task_resumes: dict[str, typing.Any],
    ) -> None:
        graph = self._get_graph(graph_id)
        config = _config(thread_id, graph_id)
        async with self._graph_thread_lock(graph_id, thread_id):
            await graph.ainvoke(
                Command(resume=_coerce_resume(task_resumes)),
                config,
            )
            while True:
                state = await graph.aget_state(config)
                if not state.next:
                    return
                checkpoint_id = state.config["configurable"].get("checkpoint_id")
                await graph.ainvoke(None, config)
                next_state = await graph.aget_state(config)
                next_checkpoint_id = next_state.config["configurable"].get(
                    "checkpoint_id"
                )
                if next_checkpoint_id == checkpoint_id or _has_interrupts_on_next(
                    next_state
                ):
                    return

    async def run_due_jobs(self, *, limit: int = 100) -> int:
        """Claim and run due jobs.

        Returns the number of claimed jobs. Jobs are deleted after successful
        execution. Failed jobs are returned to ``pending`` with a retry delay.
        """
        jobs = await self._claim_due_jobs(limit=limit)
        for job_group in _coalesce_submit_jobs(jobs):
            try:
                input = (
                    _merge_submit_inputs([job["input"] for job in job_group])
                    if len(job_group) > 1
                    else job_group[0]["input"]
                )
                await self._invoke_when_available(
                    job_group[0]["graph_id"],
                    job_group[0]["thread_id"],
                    input,
                )
            except Exception as exc:
                for job in job_group:
                    await self._fail_job(job["id"], exc)
            else:
                for job in job_group:
                    await self._complete_job(job["id"])
        return len(jobs)

    async def run_until_idle(self, *, limit: int = 100) -> int:
        """Run due jobs until no due jobs remain."""
        total = 0
        while True:
            claimed = await self.run_due_jobs(limit=limit)
            total += claimed
            if claimed == 0:
                return total

    async def _invoke_when_available(
        self,
        graph_id: str,
        thread_id: str,
        input: dict[str, typing.Any],
    ) -> None:
        graph = self._get_graph(graph_id)
        async with self._graph_thread_lock(graph_id, thread_id):
            await graph.ainvoke(input, _config(thread_id, graph_id))

    async def _insert_job(
        self,
        *,
        graph_id: str,
        thread_id: str,
        input: dict[str, typing.Any],
        run_at: datetime.datetime,
    ) -> None:
        Jsonb = _jsonb_adapter()
        async with await self._connect(autocommit=True) as conn:
            await conn.execute(
                f"""
                INSERT INTO {self.table_name} (graph_id, thread_id, input, run_at)
                VALUES (%s, %s, %s, %s)
                """,
                (graph_id, thread_id, Jsonb(input), run_at),
            )

    async def _claim_due_jobs(self, *, limit: int) -> list[dict[str, typing.Any]]:
        dict_row = _dict_row()
        async with await self._connect(row_factory=dict_row) as conn:
            async with conn.transaction():
                cursor = await conn.execute(
                    f"""
                    WITH due AS (
                        SELECT id
                        FROM {self.table_name}
                        WHERE (
                            status = 'pending'
                            AND run_at <= now()
                        ) OR (
                            status = 'running'
                            AND lock_expires_at <= now()
                        )
                        ORDER BY run_at, id
                        LIMIT %s
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE {self.table_name} jobs
                    SET status = 'running',
                        locked_by = %s,
                        locked_at = now(),
                        lock_expires_at = now() + (%s * interval '1 second'),
                        attempts = jobs.attempts + 1,
                        updated_at = now()
                    FROM due
                    WHERE jobs.id = due.id
                    RETURNING jobs.id, jobs.graph_id, jobs.thread_id, jobs.input
                    """,
                    (limit, self.worker_id, self.job_lock_timeout_seconds),
                )
                return [dict(row) async for row in cursor]

    async def _complete_job(self, job_id: int) -> None:
        async with await self._connect(autocommit=True) as conn:
            await conn.execute(
                f"DELETE FROM {self.table_name} WHERE id = %s",
                (job_id,),
            )

    async def _fail_job(self, job_id: int, exc: Exception) -> None:
        async with await self._connect(autocommit=True) as conn:
            await conn.execute(
                f"""
                UPDATE {self.table_name}
                SET status = 'pending',
                    locked_by = NULL,
                    locked_at = NULL,
                    lock_expires_at = NULL,
                    last_error = %s,
                    run_at = now() + (%s * interval '1 second'),
                    updated_at = now()
                WHERE id = %s
                """,
                (repr(exc), self.retry_backoff_seconds, job_id),
            )

    def _graph_thread_lock(self, graph_id: str, thread_id: str) -> _GraphThreadLock:
        return _GraphThreadLock(self, graph_id, thread_id)

    async def _connect(self, **kwargs: typing.Any) -> typing.Any:
        psycopg = _psycopg()
        return await psycopg.AsyncConnection.connect(self.dsn, **kwargs)

    def _get_graph(self, graph_id: str) -> typing.Any:
        try:
            return self._graphs[graph_id]
        except KeyError as exc:
            raise ValueError(f"Graph {graph_id!r} is not registered") from exc


class _GraphThreadLock:
    def __init__(
        self, scheduler: PostgresScheduler, graph_id: str, thread_id: str
    ) -> None:
        self.scheduler = scheduler
        self.graph_id = graph_id
        self.thread_id = thread_id
        self.key = (graph_id, thread_id)
        self.conn: typing.Any = None
        self.local_lock: asyncio.Lock | None = None

    async def __aenter__(self) -> None:
        self.local_lock = self.scheduler._locks[self.key]
        await self.local_lock.acquire()
        self.conn = await self.scheduler._connect(autocommit=True)
        await self.conn.execute(
            "SELECT pg_advisory_lock(%s)",
            (_advisory_lock_id(self.graph_id, self.thread_id),),
        )
        self.scheduler._active_keys.add(self.key)

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: typing.Any,
    ) -> None:
        try:
            if self.conn is not None:
                await self.conn.execute(
                    "SELECT pg_advisory_unlock(%s)",
                    (_advisory_lock_id(self.graph_id, self.thread_id),),
                )
                await self.conn.close()
        finally:
            self.scheduler._active_keys.discard(self.key)
            if self.local_lock is not None:
                self.local_lock.release()


def _utc_now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def _validate_identifier(value: str) -> None:
    if not _IDENTIFIER.match(value):
        raise ValueError(f"Invalid PostgreSQL identifier {value!r}")


def _coalesce_submit_jobs(
    jobs: list[dict[str, typing.Any]],
) -> list[list[dict[str, typing.Any]]]:
    groups: list[list[dict[str, typing.Any]]] = []
    submit_groups: dict[tuple[str, str], list[dict[str, typing.Any]]] = {}
    for job in jobs:
        key = (job["graph_id"], job["thread_id"])
        if _is_submit_input(job["input"]):
            if key not in submit_groups:
                submit_groups[key] = []
                groups.append(submit_groups[key])
            submit_groups[key].append(job)
        else:
            groups.append([job])
    return groups


def _advisory_lock_id(graph_id: str, thread_id: str) -> int:
    digest = hashlib.blake2b(
        f"{graph_id}\0{thread_id}".encode("utf-8"), digest_size=8
    ).digest()
    return int.from_bytes(digest, "big", signed=True)


def _psycopg() -> typing.Any:
    try:
        import psycopg
    except ModuleNotFoundError as exc:
        raise ModuleNotFoundError(
            "PostgresScheduler requires the postgres extra: "
            "pip install 'langgraph-batch[postgres]'"
        ) from exc
    return psycopg


def _dict_row() -> typing.Any:
    try:
        from psycopg.rows import dict_row
    except ModuleNotFoundError as exc:
        raise ModuleNotFoundError(
            "PostgresScheduler requires the postgres extra: "
            "pip install 'langgraph-batch[postgres]'"
        ) from exc
    return dict_row


def _jsonb_adapter() -> typing.Any:
    try:
        from psycopg.types.json import Jsonb
    except ModuleNotFoundError as exc:
        raise ModuleNotFoundError(
            "PostgresScheduler requires the postgres extra: "
            "pip install 'langgraph-batch[postgres]'"
        ) from exc
    return Jsonb
