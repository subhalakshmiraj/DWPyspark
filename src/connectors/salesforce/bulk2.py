"""Salesforce Bulk API 2.0 client (ingest + query)."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import requests

from src.common.logging_utils import get_logger
from src.connectors.salesforce.auth import SalesforceSession

logger = get_logger(__name__)

TERMINAL_STATES = {"JobComplete", "Failed", "Aborted"}


@dataclass
class IngestResult:
    job_id: str
    state: str
    object_name: str
    operation: str
    records_processed: int
    records_failed: int
    failed_results_csv: str = ""
    successful_results_csv: str = ""
    error_message: str = ""

    @property
    def records_success(self) -> int:
        return max(self.records_processed - self.records_failed, 0)


class BulkApi2Client:
    """Thin Bulk API 2.0 wrapper used by the Spark Salesforce connector."""

    def __init__(
        self,
        session: SalesforceSession,
        *,
        timeout: int = 120,
        poll_interval_seconds: float = 5.0,
        poll_timeout_seconds: float = 3600.0,
    ) -> None:
        self.session = session
        self.timeout = timeout
        self.poll_interval_seconds = poll_interval_seconds
        self.poll_timeout_seconds = poll_timeout_seconds
        self._http = requests.Session()

    # ---- HTTP helpers ----

    def _url(self, path: str) -> str:
        return f"{self.session.data_url}{path}"

    def _request(
        self,
        method: str,
        path: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        json_body: Any = None,
        data: Any = None,
        expect_json: bool = True,
    ) -> Any:
        hdrs = headers or self.session.auth_headers()
        resp = self._http.request(
            method,
            self._url(path),
            headers=hdrs,
            json=json_body,
            data=data,
            timeout=self.timeout,
        )
        if resp.status_code >= 400:
            raise RuntimeError(
                f"Salesforce Bulk API error {resp.status_code} {method} {path}: {resp.text[:1000]}"
            )
        if resp.status_code == 204 or not resp.content:
            return None
        if expect_json:
            return resp.json()
        return resp.text

    # ---- Ingest ----

    def create_ingest_job(
        self,
        *,
        sobject: str,
        operation: str,
        external_id_field: Optional[str] = None,
        line_ending: str = "LF",
        column_delimiter: str = "COMMA",
    ) -> Dict[str, Any]:
        operation = operation.lower()
        allowed = {"insert", "update", "upsert", "delete", "harddelete"}
        if operation not in allowed:
            raise ValueError(f"Unsupported operation '{operation}'. Allowed: {sorted(allowed)}")
        # Salesforce API uses hardDelete
        api_operation = "hardDelete" if operation == "harddelete" else operation

        body: Dict[str, Any] = {
            "object": sobject,
            "operation": api_operation,
            "contentType": "CSV",
            "lineEnding": line_ending,
            "columnDelimiter": column_delimiter,
        }
        if api_operation == "upsert":
            if not external_id_field:
                raise ValueError("external_id_field is required for upsert")
            body["externalIdFieldName"] = external_id_field

        logger.info("Creating Bulk 2.0 ingest job object=%s operation=%s", sobject, api_operation)
        return self._request("POST", "/jobs/ingest", json_body=body)

    def upload_ingest_csv(self, job_id: str, csv_payload: str) -> None:
        """Upload CSV bytes to an open ingest job (max ~150MB per job)."""
        headers = self.session.auth_headers(content_type="text/csv")
        logger.info("Uploading CSV to job %s (%s bytes)", job_id, len(csv_payload.encode("utf-8")))
        self._request(
            "PUT",
            f"/jobs/ingest/{job_id}/batches",
            headers=headers,
            data=csv_payload.encode("utf-8"),
            expect_json=False,
        )

    def close_ingest_job(self, job_id: str) -> Dict[str, Any]:
        return self._request(
            "PATCH",
            f"/jobs/ingest/{job_id}",
            json_body={"state": "UploadComplete"},
        )

    def abort_ingest_job(self, job_id: str) -> Dict[str, Any]:
        return self._request(
            "PATCH",
            f"/jobs/ingest/{job_id}",
            json_body={"state": "Aborted"},
        )

    def get_ingest_job(self, job_id: str) -> Dict[str, Any]:
        return self._request("GET", f"/jobs/ingest/{job_id}")

    def get_failed_results(self, job_id: str) -> str:
        return self._request(
            "GET",
            f"/jobs/ingest/{job_id}/failedResults",
            headers=self.session.auth_headers(content_type=None),
            expect_json=False,
        ) or ""

    def get_successful_results(self, job_id: str) -> str:
        return self._request(
            "GET",
            f"/jobs/ingest/{job_id}/successfulResults",
            headers=self.session.auth_headers(content_type=None),
            expect_json=False,
        ) or ""

    def wait_for_ingest_job(self, job_id: str) -> Dict[str, Any]:
        started = time.time()
        interval = self.poll_interval_seconds
        while True:
            job = self.get_ingest_job(job_id)
            state = job.get("state")
            logger.info(
                "Ingest job %s state=%s processed=%s failed=%s",
                job_id,
                state,
                job.get("numberRecordsProcessed"),
                job.get("numberRecordsFailed"),
            )
            if state in TERMINAL_STATES:
                return job
            if time.time() - started > self.poll_timeout_seconds:
                raise TimeoutError(
                    f"Timed out waiting for ingest job {job_id} after {self.poll_timeout_seconds}s"
                )
            time.sleep(interval)
            interval = min(interval * 1.3, 30.0)

    def ingest_csv(
        self,
        *,
        sobject: str,
        operation: str,
        csv_payload: str,
        external_id_field: Optional[str] = None,
        include_success_results: bool = False,
        include_failed_results: bool = True,
    ) -> IngestResult:
        """Full ingest lifecycle: create → upload → close → poll → results."""
        if not csv_payload.strip():
            return IngestResult(
                job_id="",
                state="JobComplete",
                object_name=sobject,
                operation=operation,
                records_processed=0,
                records_failed=0,
            )

        created = self.create_ingest_job(
            sobject=sobject,
            operation=operation,
            external_id_field=external_id_field,
        )
        job_id = created["id"]
        try:
            self.upload_ingest_csv(job_id, csv_payload)
            self.close_ingest_job(job_id)
            final = self.wait_for_ingest_job(job_id)
        except Exception:
            try:
                self.abort_ingest_job(job_id)
            except Exception:  # noqa: BLE001
                logger.exception("Failed to abort ingest job %s", job_id)
            raise

        state = final.get("state", "")
        processed = int(final.get("numberRecordsProcessed") or 0)
        failed = int(final.get("numberRecordsFailed") or 0)
        err_msg = final.get("errorMessage") or ""

        failed_csv = ""
        success_csv = ""
        if include_failed_results and (failed > 0 or state == "Failed"):
            try:
                failed_csv = self.get_failed_results(job_id)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Could not fetch failedResults for %s: %s", job_id, exc)
        if include_success_results and processed > failed:
            try:
                success_csv = self.get_successful_results(job_id)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Could not fetch successfulResults for %s: %s", job_id, exc)

        if state == "Failed":
            raise RuntimeError(
                f"Salesforce ingest job {job_id} failed: {err_msg or failed_csv[:500]}"
            )

        return IngestResult(
            job_id=job_id,
            state=state,
            object_name=sobject,
            operation=operation,
            records_processed=processed,
            records_failed=failed,
            failed_results_csv=failed_csv,
            successful_results_csv=success_csv,
            error_message=err_msg,
        )

    # ---- Query ----

    def create_query_job(self, soql: str, *, operation: str = "query") -> Dict[str, Any]:
        body = {
            "operation": operation,  # query | queryAll
            "query": soql,
            "contentType": "CSV",
            "columnDelimiter": "COMMA",
            "lineEnding": "LF",
        }
        logger.info("Creating Bulk 2.0 query job")
        return self._request("POST", "/jobs/query", json_body=body)

    def get_query_job(self, job_id: str) -> Dict[str, Any]:
        return self._request("GET", f"/jobs/query/{job_id}")

    def wait_for_query_job(self, job_id: str) -> Dict[str, Any]:
        started = time.time()
        interval = self.poll_interval_seconds
        while True:
            job = self.get_query_job(job_id)
            state = job.get("state")
            logger.info("Query job %s state=%s", job_id, state)
            if state in TERMINAL_STATES:
                return job
            if time.time() - started > self.poll_timeout_seconds:
                raise TimeoutError(
                    f"Timed out waiting for query job {job_id} after {self.poll_timeout_seconds}s"
                )
            time.sleep(interval)
            interval = min(interval * 1.3, 30.0)

    def get_query_results(self, job_id: str, locator: Optional[str] = None) -> tuple[str, Optional[str]]:
        path = f"/jobs/query/{job_id}/results"
        if locator:
            path = f"{path}?locator={locator}"
        headers = self.session.auth_headers(content_type=None)
        resp = self._http.get(self._url(path), headers=headers, timeout=self.timeout)
        if resp.status_code >= 400:
            raise RuntimeError(
                f"Salesforce query results error {resp.status_code}: {resp.text[:1000]}"
            )
        next_locator = resp.headers.get("Sforce-Locator")
        if next_locator in (None, "null", "None"):
            next_locator = None
        return resp.text, next_locator

    def query_all_csv(self, soql: str, *, operation: str = "query") -> str:
        """Run Bulk 2.0 query and return combined CSV (header once)."""
        created = self.create_query_job(soql, operation=operation)
        job_id = created["id"]
        final = self.wait_for_query_job(job_id)
        if final.get("state") != "JobComplete":
            raise RuntimeError(
                f"Query job {job_id} ended in state={final.get('state')}: {final.get('errorMessage')}"
            )

        chunks: List[str] = []
        locator: Optional[str] = None
        first = True
        while True:
            text, locator = self.get_query_results(job_id, locator=locator)
            if not text:
                break
            if first:
                chunks.append(text.rstrip("\n"))
                first = False
            else:
                # Drop header line on subsequent pages
                lines = text.splitlines()
                chunks.append("\n".join(lines[1:]))
            if not locator:
                break
        return "\n".join(chunks) + ("\n" if chunks else "")
