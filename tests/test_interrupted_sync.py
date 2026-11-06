from base import SyncIntegrationTestCase


class TestInterruptedSync(SyncIntegrationTestCase):
    def test_resumes_from_interrupted_checkpoint(self):
        self.replace_rows(100)
        selected_fields = ["UUID", "SERVER_UPLOAD_TIME"]
        checkpoint = self.last_state(self.run_sync(selected_fields))

        self.insert_rows(100, 50)
        resumed_records = self.records(self.run_sync(selected_fields, checkpoint))

        self.assertEqual(51, len(resumed_records))
        self.assertEqual("99", resumed_records[0]["UUID"])
        self.assertEqual("149", resumed_records[-1]["UUID"])