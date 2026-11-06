from tap_tester.base_suite_tests.all_fields_test import AllFieldsTest as TapTesterAllFieldsTest

from base import AmplitudeIntegrationTest


class AllFieldsTest(TapTesterAllFieldsTest, AmplitudeIntegrationTest):
    @staticmethod
    def name():
        return "tap_tester_amplitude_all_fields_test"