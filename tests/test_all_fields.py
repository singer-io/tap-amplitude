from base import SyncIntegrationTestCase


class TestAllFields(SyncIntegrationTestCase):
    def test_emits_all_selected_fields(self):
        self.replace_rows(1)

        records = self.records(self.run_sync(self.columns))

        self.assertEqual(1, len(records))
        self.assertEqual(set(self.columns), set(records[0]))