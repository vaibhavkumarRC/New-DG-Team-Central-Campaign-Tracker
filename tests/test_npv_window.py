"""S1 / NPV window: deals from 1 Jul 2026 during 2026, from 1 Jan 2027 once 2027 starts (IST)."""
import os, sys, unittest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app as A


class NpvWindow(unittest.TestCase):
    def test_2026_keeps_q3_start(self):
        for d in ('2026-07-01', '2026-12-28', '2026-12-31'):
            self.assertEqual(A.npv_start(d), '2026-07-01T00:00:00Z', d)

    def test_2027_restarts_on_1_jan(self):
        for d in ('2027-01-01', '2027-03-31', '2027-12-31'):
            self.assertEqual(A.npv_start(d), '2027-01-01T00:00:00Z', d)

    def test_default_uses_ist_today(self):
        expected = '2027-01-01T00:00:00Z' if A._ist_today() >= '2027-01-01' else '2026-07-01T00:00:00Z'
        self.assertEqual(A.npv_start(), expected)

    def test_no_old_constant_left(self):
        self.assertFalse(hasattr(A, 'NPV_START_DATE'))


class NewHireNames(unittest.TestCase):
    def test_first_names_map_to_full_names(self):
        for raw, full in (('Chandan', 'Chandan Gowda'), ('Sahil', 'Sahil Sharma'),
                          ('Diksha', 'Diksha Mazumder'), ('Neha', 'Neha D')):
            self.assertEqual(A.norm_sdr(raw), full)
            self.assertEqual(A.norm_sdr(full), full)
            self.assertIn(raw, A.sdr_sfdc_values(full))

    def test_existing_names_unchanged(self):
        for raw, full in (('Ruchira', 'Ruchira Mishra'), ('Sriram Parthiban', 'SriRam'), ('Fadi', 'Mohammad Fadi')):
            self.assertEqual(A.norm_sdr(raw), full)


if __name__ == '__main__':
    unittest.main()
