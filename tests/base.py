import json
import os
import subprocess
import sys
import tempfile
import unittest

import tap_amplitude

from utils import ensure_test_table, get_test_connection, get_test_snowflake_config


class SyncIntegrationTestCase(unittest.TestCase):
    schema_name = "PUBLIC"
    table_name = "TEST_INCREMENTAL_SYNC_INTEGRATION"
    stream_id = "{}-{}".format(schema_name, table_name)
    columns = ["UUID", "SERVER_UPLOAD_TIME", "EVENT_TYPE", "EVENT_VALUE", "PAYLOAD"]

    @classmethod
    def setUpClass(cls):
        connection = get_test_connection()
        try:
            ensure_test_table(connection, {
                "schema": cls.schema_name,
                "name": cls.table_name,
                "columns": [
                    {"name": "UUID", "type": "STRING"},
                    {"name": "SERVER_UPLOAD_TIME", "type": "TIMESTAMP_NTZ"},
                    {"name": "EVENT_TYPE", "type": "STRING"},
                    {"name": "EVENT_VALUE", "type": "NUMBER"},
                    {"name": "PAYLOAD", "type": "VARIANT"},
                ],
            })
        finally:
            connection.close()

    def insert_rows(self, start, count):
        connection = get_test_connection()
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO {}.{}
                    SELECT TO_VARCHAR(row_number),
                           DATEADD('second', row_number, TO_TIMESTAMP_NTZ('2026-01-01 00:00:00')),
                           'event-' || TO_VARCHAR(row_number),
                           row_number,
                           PARSE_JSON('{{"source":"integration"}}')
                    FROM (
                        SELECT SEQ4() + {} AS row_number
                        FROM TABLE(GENERATOR(ROWCOUNT => {}))
                    )
                    """.format(self.schema_name, self.table_name, start, count)
                )
        finally:
            connection.close()

    def replace_rows(self, count):
        connection = get_test_connection()
        try:
            with connection.cursor() as cursor:
                cursor.execute("DELETE FROM {}.{}".format(self.schema_name, self.table_name))
        finally:
            connection.close()
        self.insert_rows(0, count)

    def build_catalog(self, selected_fields):
        connection = get_test_connection()
        try:
            catalog = tap_amplitude.discover_catalog(connection).to_dict()
        finally:
            connection.close()
        stream = next(item for item in catalog["streams"] if item["tap_stream_id"] == self.stream_id)

        for item in stream["metadata"]:
            breadcrumb = item["breadcrumb"]
            if not breadcrumb:
                item["metadata"]["selected"] = True
            elif breadcrumb[0] == "properties":
                item["metadata"]["selected"] = breadcrumb[1] in selected_fields

        return catalog

    def run_sync(self, selected_fields, state=None):
        with tempfile.TemporaryDirectory() as temp_dir:
            paths = {
                "config": os.path.join(temp_dir, "config.json"),
                "catalog": os.path.join(temp_dir, "catalog.json"),
                "state": os.path.join(temp_dir, "state.json"),
            }
            for name, value in (
                ("config", get_test_snowflake_config()),
                ("catalog", self.build_catalog(selected_fields)),
                ("state", state or {}),
            ):
                with open(paths[name], "w", encoding="utf-8") as output:
                    json.dump(value, output)

            result = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    "import tap_amplitude; tap_amplitude.main()",
                    "--config", paths["config"],
                    "--catalog", paths["catalog"],
                    "--state", paths["state"],
                ],
                check=True,
                capture_output=True,
                text=True,
            )

        return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]

    @staticmethod
    def records(messages):
        return [message["record"] for message in messages if message["type"] == "RECORD"]

    @staticmethod
    def last_state(messages):
        states = [message["value"] for message in messages if message["type"] == "STATE"]
        return states[-1]