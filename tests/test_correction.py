"""
   Copyright 2026 InfAI (CC SES)

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
"""

import datetime
import unittest

import pandas as pd
from operator_lib.util import Correction

import main
from shaving import Shaver

UTC = datetime.timezone.utc
T = datetime.datetime(2026, 3, 31, 10, 0, 10, tzinfo=UTC)
FIRST = pd.Timestamp("2026-03-31 10:00:00")
LAST = pd.Timestamp("2026-03-31 10:00:10")


class TestCorrection(unittest.TestCase):
    def setUp(self):
        self.operator = main.Operator()
        self.operator.shaver = Shaver(500, 1000, 1000, pd.Timedelta(14, "d"))
        self.operator.shaver.add(FIRST, 100.0)
        self.operator.shaver.add(LAST, 110.0)

    def correct(self, data, time=T, selector="consumption_device", **kwargs):
        return self.operator.correct(data, selector, "dev-1", time, Correction(**kwargs))

    def accounted(self):
        shaver = self.operator.shaver
        return shaver.covered, shaver.load_energy, shaver.last_load

    def test_the_last_point_is_replaced_before_it_is_accounted_for(self):
        self.assertIsNone(self.correct({"power": 150.0}, previous={"power": 110.0}, source="meter-extractor/jobs/1"))
        covered, energy, last = self.accounted()
        self.assertEqual(150.0, last)
        # Only the 10 s of the first point are accounted for so far.
        self.assertAlmostEqual(10 / 3600, covered)
        self.assertAlmostEqual(100.0 * 10 / 3600, energy)
        # The next value accounts for the corrected point.
        self.operator.shaver.add(LAST + pd.Timedelta(seconds=10), 100.0)
        self.assertAlmostEqual((100.0 * 10 + 150.0 * 10) / 3600, self.operator.shaver.load_energy)

    def test_an_earlier_point_is_ignored(self):
        before = self.accounted()
        self.assertIsNone(self.correct({"power": 1.0}, time=T - datetime.timedelta(seconds=10)))
        self.assertEqual(before, self.accounted())

    def test_a_deleted_point_is_ignored(self):
        before = self.accounted()
        self.assertIsNone(self.correct(None, deletion=True))
        self.assertEqual(before, self.accounted())

    def test_nothing_is_ignored_wrongly_before_the_first_value(self):
        self.operator.shaver = Shaver(500, 1000, 1000, pd.Timedelta(14, "d"))
        self.assertIsNone(self.correct({"power": 1.0}))
        self.assertIsNone(self.operator.shaver.last_load)

    def test_a_battery_correction_is_ignored(self):
        self.operator.shaver.capacity = 400.0
        self.assertIsNone(self.correct({"capacity": 5.0}, selector="battery"))
        self.assertEqual(400.0, self.operator.shaver.capacity)
        self.assertEqual(110.0, self.operator.shaver.last_load)

    def test_a_value_that_is_not_a_number_is_ignored(self):
        self.correct({"power": "high"})
        self.assertEqual(110.0, self.operator.shaver.last_load)

    def test_a_naive_record_time_is_read_as_utc(self):
        self.correct({"power": 7.0}, time=T.replace(tzinfo=None))
        self.assertEqual(7.0, self.operator.shaver.last_load)


if __name__ == '__main__':
    unittest.main()
