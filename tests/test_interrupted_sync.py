from base import AmplitudeIntegrationTest


class InterruptedSyncTest(AmplitudeIntegrationTest):
    @staticmethod
    def name():
        return "tap_tester_amplitude_interrupted_sync_test"

    def test_resumes_from_bookmark(self):
        self.run_sync(["UUID", "SERVER_UPLOAD_TIME"])
        bookmark = "2026-01-01T00:01:40"
        state = {"bookmarks": {self.stream_id: {"SERVER_UPLOAD_TIME": bookmark}}}

        record_counts, messages, resumed_state = self.run_sync(
            ["UUID", "SERVER_UPLOAD_TIME"], state
        )
        records = messages.get(self.stream_id, {}).get("messages", [])
        record_ids = [record["data"]["UUID"] for record in records]

        self.assertEqual(self.record_count - 100, record_counts[self.stream_id])
        self.assertEqual("100", record_ids[0])
        self.assertEqual(str(self.record_count - 1), record_ids[-1])
        self.assertGreaterEqual(
            resumed_state["bookmarks"][self.stream_id]["SERVER_UPLOAD_TIME"],
            bookmark,
        )