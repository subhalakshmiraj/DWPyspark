"""Tests for Salesforce CSV helpers and Bulk 2.0 client (mocked HTTP)."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from src.connectors.salesforce.auth import SalesforceSession
from src.connectors.salesforce.bulk2 import BulkApi2Client
from src.connectors.salesforce.csv_util import format_cell, rows_to_csv


def test_format_cell_bool_and_none():
    assert format_cell(True) == "true"
    assert format_cell(False) == "false"
    assert format_cell(None) == ""


def test_rows_to_csv_header_and_values():
    csv_text = rows_to_csv(
        [{"Name": "Acme", "Active__c": True}, {"Name": "Beta", "Active__c": False}],
        ["Name", "Active__c"],
    )
    lines = csv_text.strip().splitlines()
    assert lines[0] == "Name,Active__c"
    assert lines[1] == "Acme,true"
    assert lines[2] == "Beta,false"


def test_ingest_lifecycle_mocked():
    session = SalesforceSession(
        access_token="token",
        instance_url="https://example.my.salesforce.com",
        api_version="59.0",
    )
    client = BulkApi2Client(session, poll_interval_seconds=0.01, poll_timeout_seconds=2)

    create_resp = {"id": "750xxJOB"}
    status_open = {
        "id": "750xxJOB",
        "state": "InProgress",
        "numberRecordsProcessed": 0,
        "numberRecordsFailed": 0,
    }
    status_done = {
        "id": "750xxJOB",
        "state": "JobComplete",
        "numberRecordsProcessed": 2,
        "numberRecordsFailed": 0,
    }

    with patch.object(client, "_request") as mock_req:
        mock_req.side_effect = [
            create_resp,  # create
            None,  # upload
            {"state": "UploadComplete"},  # close
            status_open,  # poll 1
            status_done,  # poll 2
        ]
        result = client.ingest_csv(
            sobject="Account",
            operation="insert",
            csv_payload="Name\nAcme\nBeta\n",
            include_failed_results=False,
        )

    assert result.job_id == "750xxJOB"
    assert result.records_processed == 2
    assert result.records_failed == 0
    assert result.records_success == 2


def test_upsert_requires_external_id():
    session = SalesforceSession("t", "https://example.my.salesforce.com")
    client = BulkApi2Client(session)
    with pytest.raises(ValueError, match="external_id_field"):
        client.create_ingest_job(sobject="Account", operation="upsert")


def test_authenticate_requires_connected_app():
    from src.connectors.salesforce.auth import authenticate

    with pytest.raises(ValueError, match="Connected App"):
        authenticate(
            {
                "username": "u@x.com",
                "password": "p",
                "domain": "test",
            }
        )
