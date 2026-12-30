"""uv run --with matplotlib python benchmark_test.py"""
import math, unittest

from benchmark import grew


class Grew(unittest.TestCase):
    def test_a_small_fall_is_no_new_start(self):
        # Round 01 A of 1229-1932: this counted 407.7 s more, and made 96 ms a message out of 54.
        self.assertTrue(math.isclose(grew(407.731096, 407.731043), -0.000053, abs_tol=1e-9))

    def test_a_new_start_counts_from_zero(self):
        self.assertEqual(grew(407.7, 3.5), 3.5)

    def test_growth(self):
        self.assertEqual(grew(10, 12.5), 2.5)
        self.assertEqual(grew(0, 0), 0)


unittest.main()
