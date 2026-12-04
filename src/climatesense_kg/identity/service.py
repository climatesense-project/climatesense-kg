"""Discover exact identity evidence and reconcile each organization atomically."""

from __future__ import annotations

from dataclasses import dataclass
import logging
from uuid import UUID

from psycopg_pool import ConnectionPool

from ..utils.progress import ProgressLogger
from .planner import IdentityPlanner
from .repository import IdentityRepository

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class IdentitySummary:
    observations: int
    documents_created: int
    reviews_created: int
    documents_merged: int = 0
    reviews_merged: int = 0


class IdentityService:
    """Maintain canonical identities as exact evidence accumulates across runs.

    The caller holds Database's pipeline writer lock throughout this service.
    Discovery finishes before writes begin, so assignments read from a server
    cursor cannot become stale during reconciliation. One organization is the
    transaction boundary; batch size only controls transfer of article bodies.
    """

    def __init__(
        self,
        pool: ConnectionPool,
        *,
        batch_size: int = 500,
        progress_interval_seconds: float = 10.0,
    ) -> None:
        if batch_size <= 0:
            raise ValueError("Identity batch size must be positive")
        if progress_interval_seconds < 0:
            raise ValueError("Identity progress interval must be non-negative")
        self.pool = pool
        self.batch_size = batch_size
        self.progress_interval_seconds = progress_interval_seconds

    def run(self, run_id: UUID) -> IdentitySummary:
        with self.pool.connection() as connection, connection.cursor() as cursor:
            cursor.execute("SELECT status FROM pipeline_runs WHERE id = %s", (run_id,))
            if cursor.fetchone() != ("running",):
                raise RuntimeError(
                    f"Identity reconciliation requires an active run: {run_id}"
                )
            cursor.execute(
                """
                SELECT organization_uri, COUNT(*) FROM source_observations
                WHERE active GROUP BY organization_uri ORDER BY organization_uri
                """
            )
            organizations = cursor.fetchall()
        progress = ProgressLogger(
            logger,
            "Identity resolution",
            sum(count for _organization, count in organizations),
            interval_seconds=self.progress_interval_seconds,
        )
        processed = documents_created = reviews_created = 0
        documents_merged = reviews_merged = 0
        for organization, count in organizations:
            with self.pool.connection() as connection, connection.transaction():
                repository = IdentityRepository(connection, organization)
                planner = repository.load_planner()
                repository.create_staging()
                self._discover(repository, planner, progress, processed)
                plan = planner.plan()
                del planner
                repository.apply(plan, run_id)
            processed += count
            documents_created += len(plan.new_documents)
            reviews_created += len(plan.new_reviews)
            documents_merged += len(plan.document_merges)
            reviews_merged += len(plan.review_merges)
            if plan.document_merges or plan.review_merges:
                logger.info(
                    "Identity reconciled %s: document_merges=%s; review_merges=%s; run=%s",
                    organization,
                    [
                        (str(item.retired_id), str(item.survivor_id))
                        for item in plan.document_merges
                    ],
                    [
                        (str(item.retired_id), str(item.survivor_id))
                        for item in plan.review_merges
                    ],
                    run_id,
                )
            progress.update(
                processed,
                {
                    "documents_created": documents_created,
                    "reviews_created": reviews_created,
                    "documents_merged": documents_merged,
                    "reviews_merged": reviews_merged,
                },
            )
        progress.update(processed, force=True)
        return IdentitySummary(
            processed,
            documents_created,
            reviews_created,
            documents_merged,
            reviews_merged,
        )

    def _discover(
        self,
        repository: IdentityRepository,
        planner: IdentityPlanner,
        progress: ProgressLogger,
        processed: int,
    ) -> None:
        for rows in repository.stream_observations(self.batch_size):
            for row in rows:
                planner.observe(repository.stage(row))
            repository.flush_staging()
            processed += len(rows)
            progress.update(processed)
