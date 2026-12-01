"""ExtractorPort adapter connecting synchronous KKIScraper to the async ETL pipeline."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any, Literal

import requests
from pydantic import ValidationError

from app.connectors.kki_scraper import (
    CATALOG_URL,
    MAX_ALLOWED_BUSINESSES,
    SOURCE_NAME,
    KKIScraper,
)
from app.schemas.umkm import RawUmkmDocument, SourceMetadataLog

logger = logging.getLogger(__name__)

SUPPORTED_SOURCE_MODES = frozenset({"kki_bi", "mixed", "satu_data"})


class KKIExtractorAdapter:
    """Adapter implementing `ExtractorPort` using `KKIScraper` without blocking the event loop."""

    def __init__(
        self,
        delay: float = 1.5,
        timeout: int = 30,
        max_pages: int = 1,
        max_businesses: int = 5,
        max_retries: int = 2,
        extraction_timeout: float | None = None,
        scraper_factory: Callable[..., KKIScraper] = KKIScraper,
    ) -> None:
        if max_businesses < 1 or max_businesses > MAX_ALLOWED_BUSINESSES:
            raise ValueError(
                f"max_businesses must be between 1 and {MAX_ALLOWED_BUSINESSES}"
            )
        if extraction_timeout is not None and extraction_timeout <= 0:
            raise ValueError("extraction_timeout must be > 0 when provided")

        self.delay = delay
        self.timeout = timeout
        self.max_pages = max_pages
        self.max_businesses = max_businesses
        self.max_retries = max_retries
        self.extraction_timeout = extraction_timeout
        self._scraper_factory = scraper_factory

    def _run_scrape_sync(self, business_limit: int) -> dict[str, Any]:
        scraper = self._scraper_factory(
            delay=self.delay,
            timeout=self.timeout,
            max_pages=self.max_pages,
            max_businesses=business_limit,
            max_retries=self.max_retries,
        )
        if hasattr(scraper, "__enter__") and hasattr(scraper, "__exit__"):
            with scraper:
                return scraper.scrape(max_businesses=business_limit)
        try:
            return scraper.scrape(max_businesses=business_limit)
        finally:
            if hasattr(scraper, "close"):
                scraper.close()

    @staticmethod
    def _build_failed_log(
        batch_id: str,
        duration_ms: float,
        source_name: str = SOURCE_NAME,
        source_url: str = CATALOG_URL,
    ) -> SourceMetadataLog:
        return SourceMetadataLog(
            batch_id=batch_id,
            source_name=source_name,
            source_url=source_url,
            fetched_count=0,
            status="FAILED",
            duration_ms=duration_ms,
            logged_at=datetime.now(timezone.utc),
        )

    async def extract_batch(
        self,
        batch_id: str,
        batch_size: int = 6,
        source_mode: str = "mixed",
    ) -> tuple[list[RawUmkmDocument], list[SourceMetadataLog]]:
        """Extract raw UMKM documents from KKI and wrap them with provenance metadata."""
        if not batch_id or not batch_id.strip():
            raise ValueError("batch_id must be a non-empty string")
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        if source_mode not in SUPPORTED_SOURCE_MODES:
            raise ValueError(f"Unsupported source_mode: {source_mode}")

        if source_mode == "satu_data":
            logger.info(
                "KKIExtractorAdapter dilewati untuk source_mode=%s (batch_id=%s)",
                source_mode,
                batch_id,
            )
            return [], []

        effective_limit = min(batch_size, self.max_businesses)
        start_ts = time.perf_counter()

        try:
            scrape_coro = asyncio.to_thread(self._run_scrape_sync, effective_limit)
            if self.extraction_timeout is not None:
                scrape_result = await asyncio.wait_for(
                    scrape_coro, timeout=self.extraction_timeout
                )
            else:
                scrape_result = await scrape_coro
        except (asyncio.TimeoutError, TimeoutError) as exc:
            duration_ms = round((time.perf_counter() - start_ts) * 1000, 2)
            logger.error(
                "Timeout saat ekstraksi KKI (batch_id=%s, duration_ms=%.2f): %s",
                batch_id,
                duration_ms,
                exc,
            )
            return [], [self._build_failed_log(batch_id, duration_ms)]
        except requests.RequestException as exc:
            duration_ms = round((time.perf_counter() - start_ts) * 1000, 2)
            logger.error(
                "Kegagalan HTTP/koneksi saat ekstraksi KKI (batch_id=%s): %s",
                batch_id,
                exc,
            )
            return [], [self._build_failed_log(batch_id, duration_ms)]
        except Exception:
            logger.exception(
                "Unexpected error saat ekstraksi KKI (batch_id=%s)", batch_id
            )
            raise

        mapped_docs = KKIScraper.to_mongo_raw_documents(
            scrape_result, batch_id=batch_id
        )
        validated_docs: list[RawUmkmDocument] = []
        validation_errors = 0

        for raw_doc in mapped_docs:
            try:
                validated_docs.append(RawUmkmDocument.model_validate(raw_doc))
            except ValidationError as exc:
                validation_errors += 1
                logger.error(
                    "Dokumen KKI gagal validasi RawUmkmDocument (batch_id=%s, source_id=%s): %s",
                    batch_id,
                    raw_doc.get("source_id"),
                    exc,
                )

        summary = scrape_result.get("summary", {})
        provenance = scrape_result.get("provenance", {})
        raw_status = summary.get("status", "FAILED")
        scrape_errors = int(summary.get("total_errors", 0) or 0)

        status: Literal["SUCCESS", "PARTIAL", "FAILED"]
        if len(validated_docs) == 0:
            status = "FAILED"
        elif raw_status == "PARTIAL" or scrape_errors > 0 or validation_errors > 0:
            status = "PARTIAL"
        else:
            status = "SUCCESS"

        duration_ms = round((time.perf_counter() - start_ts) * 1000, 2)
        source_name = provenance.get("source_name") or SOURCE_NAME
        source_url = provenance.get("source_url") or CATALOG_URL

        metadata_log = SourceMetadataLog(
            batch_id=batch_id,
            source_name=source_name,
            source_url=source_url,
            fetched_count=len(validated_docs),
            status=status,
            duration_ms=duration_ms,
            logged_at=datetime.now(timezone.utc),
        )

        logger.info(
            "Ekstraksi KKI selesai (batch_id=%s, status=%s, fetched_count=%d, duration_ms=%.2f)",
            batch_id,
            status,
            len(validated_docs),
            duration_ms,
        )
        return validated_docs, [metadata_log]
