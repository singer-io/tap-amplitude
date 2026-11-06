from tap_tester.base_suite_tests.pagination_test import PaginationTest as TapTesterPaginationTest

from base import AmplitudeIntegrationTest


class PaginationTest(TapTesterPaginationTest, AmplitudeIntegrationTest):
    @staticmethod
    def name():
        return "tap_tester_amplitude_pagination_test"