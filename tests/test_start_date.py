from base import AmplitudeIntegrationTest


class StartDateTest(AmplitudeIntegrationTest):
    @staticmethod
    def name():
        return "tap_tester_amplitude_start_date_test"

    def test_filters_records_before_bookmark(self):
        bookmark = "2026-01-01T00:00:01"
        state = {"bookmarks": {self.stream_id: {"SERVER_UPLOAD_TIME": bookmark}}}
        record_counts, messages, _ = self.run_sync(
            ["UUID", "SERVER_UPLOAD_TIME"], state
        )
        records = messages.get(self.stream_id, {}).get("messages", [])

        self.assertEqual(self.record_count - 1, record_counts[self.stream_id])
        self.assertEqual("1", records[0]["data"]["UUID"])
        self.assertTrue(
            all(record["data"]["SERVER_UPLOAD_TIME"] >= bookmark for record in records)
        )