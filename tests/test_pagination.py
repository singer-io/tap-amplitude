from base import SyncIntegrationTestCase


class TestPagination(SyncIntegrationTestCase):
    def test_reads_past_multiple_checkpoints(self):
        self.replace_rows(250)

        records = self.records(self.run_sync(["UUID", "SERVER_UPLOAD_TIME"]))

        self.assertEqual(250, len(records))
        self.assertEqual("0", records[0]["UUID"])
        self.assertEqual("249", records[-1]["UUID"])