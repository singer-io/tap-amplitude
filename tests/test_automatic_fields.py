from tap_tester.base_suite_tests.automatic_fields_test import MinimumSelectionTest

from base import AmplitudeIntegrationTest


class AutomaticFieldsTest(MinimumSelectionTest, AmplitudeIntegrationTest):
    @staticmethod
    def name():
        return "tap_tester_amplitude_automatic_fields_test"