from base import SyncIntegrationTestCase


class TestAutomaticFields(SyncIntegrationTestCase):
    def test_emits_automatic_fields_without_explicit_selection(self):
        self.replace_rows(1)

        records = self.records(self.run_sync([]))

        self.assertEqual(1, len(records))
        self.assertEqual({"UUID", "SERVER_UPLOAD_TIME"}, set(records[0]))