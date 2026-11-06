import os

from tap_tester import connections, menagerie, runner
from tap_tester.base_suite_tests.base_case import BaseCase

from utils import ensure_test_table, get_test_connection


class AmplitudeIntegrationTest(BaseCase):
    schema_name = "PUBLIC"
    table_name = "TEST_INTEGRATION_EVENTS"
    stream_id = "{}-{}".format(schema_name, table_name)
    columns = ["UUID", "SERVER_UPLOAD_TIME", "EVENT_TYPE", "EVENT_VALUE", "PAYLOAD"]
    record_count = 250

    @staticmethod
    def tap_name():
        return "tap-amplitude"

    @staticmethod
    def get_type():
        return "platform.amplitude"

    @staticmethod
    def get_credentials():
        return {"password": os.getenv("TAP_SNOWFLAKE_PASSWORD")}

    def get_properties(self):
        return {
            "username": os.getenv("TAP_SNOWFLAKE_USERNAME"),
            "account": os.getenv("TAP_SNOWFLAKE_ACCOUNT"),
            "database": os.getenv("TAP_SNOWFLAKE_DATABASE"),
            "warehouse": os.getenv("TAP_SNOWFLAKE_WAREHOUSE"),
        }

    @classmethod
    def expected_metadata(cls):
        return {
            cls.stream_id: {
                cls.PRIMARY_KEYS: {"UUID"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"SERVER_UPLOAD_TIME"},
                cls.API_LIMIT: 100,
            }
        }

    def streams_to_test(self):
        return {self.stream_id}

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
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
                        SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1 AS row_number
                        FROM TABLE(GENERATOR(ROWCOUNT => {}))
                    )
                    """.format(cls.schema_name, cls.table_name, cls.record_count)
                )
        finally:
            connection.close()

    def setUp(self):
        super().setUp()
        self.conn_id = connections.ensure_connection(self)

    def run_and_verify_check_mode(self, conn_id):
        check_job_name = runner.run_check_mode(self, conn_id)
        exit_status = menagerie.get_exit_status(conn_id, check_job_name)
        menagerie.verify_check_exit_status(self, exit_status, check_job_name)
        catalogs = menagerie.get_catalogs(conn_id)
        self.assertIn(self.stream_id, {catalog["stream_name"] for catalog in catalogs})
        return catalogs

    def run_sync(self, selected_fields=None, state=None):
        self.run_and_verify_check_mode(self.conn_id)
        catalogs = menagerie.get_catalogs(self.conn_id)
        for catalog in catalogs:
            schema = menagerie.get_annotated_schema(self.conn_id, catalog["stream_id"])
            if catalog.get("stream_name") != self.stream_id:
                connections.deselect_catalog_via_metadata(self.conn_id, catalog, schema)
                continue

            non_selected_fields = set() if selected_fields is None else set(self.columns) - set(selected_fields)
            connections.select_catalog_and_fields_via_metadata(
                self.conn_id,
                catalog,
                schema,
                [],
                list(non_selected_fields),
            )

        menagerie.set_state(self.conn_id, state or {})
        sync_job_name = runner.run_sync_mode(self, self.conn_id)
        exit_status = menagerie.get_exit_status(self.conn_id, sync_job_name)
        menagerie.verify_sync_exit_status(self, exit_status, sync_job_name)
        record_counts = runner.examine_target_output_file(
            self,
            self.conn_id,
            {self.stream_id},
            {self.stream_id: {"UUID"}},
        )
        return record_counts, runner.get_records_from_target_output(), menagerie.get_state(self.conn_id)