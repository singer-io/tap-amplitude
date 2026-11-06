from base import SyncIntegrationTestCase


class TestStartDate(SyncIntegrationTestCase):
    def test_filters_rows_before_bookmark(self):
        self.replace_rows(3)
        state = {
            "bookmarks": {
                self.stream_id: {"SERVER_UPLOAD_TIME": "2026-01-01T00:00:01"}
            }
        }

        records = self.records(
            self.run_sync(["UUID", "SERVER_UPLOAD_TIME"], state)
        )

        self.assertEqual(["1", "2"], [record["UUID"] for record in records])