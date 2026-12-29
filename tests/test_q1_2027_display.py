"""Q1 2027 display fixes (29 Dec 2026): India-date QTD + year on week labels."""
import os, sys, unittest
from datetime import date
from unittest import mock
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app as A
import weekly_review as WR


class PeriodDatesUseIndiaDate(unittest.TestCase):
    def test_qtd_switches_to_q1_at_midnight_ist(self):
        # 1 Jan 2027 00:30 IST = 31 Dec 2026 19:00 UTC: server date is still 31 Dec.
        with mock.patch.object(A, '_ist_today', return_value='2027-01-01'):
            self.assertEqual(A.period_dates('qtd'), ('2027-01-01', '2027-01-01'))

    def test_qtd_late_q4(self):
        with mock.patch.object(A, '_ist_today', return_value='2026-12-31'):
            self.assertEqual(A.period_dates('qtd'), ('2026-10-01', '2026-12-31'))

    def test_7d_30d_and_custom_unchanged(self):
        with mock.patch.object(A, '_ist_today', return_value='2027-01-02'):
            self.assertEqual(A.period_dates('7d'), ('2026-12-26', '2027-01-02'))
            self.assertEqual(A.period_dates('30d'), ('2026-12-03', '2027-01-02'))
            self.assertEqual(A.period_dates('custom', '2026-05-01', '2026-05-31'), ('2026-05-01', '2026-05-31'))
            self.assertEqual(A.period_dates('all'), (None, None))


class TimeDataCacheKeyedByDates(unittest.TestCase):
    def _call(self, ist_day):
        with mock.patch.object(A, '_ist_today', return_value=ist_day), \
             mock.patch.object(A, 'load_campaigns', return_value=[]), \
             A.app.test_request_context('/api/time-data?period=qtd'):
            return A.api_time_data().get_json()

    def test_q4_cache_not_served_after_new_year(self):
        A.period_cache.clear()
        try:
            A.period_cache['qtd|2026-10-01|2026-12-31'] = {'data': {'marker': 'Q4'}, 'fetched_at': A.datetime.now()}
            self.assertEqual(self._call('2026-12-31'), {'marker': 'Q4'})       # same day → cache hit
            fresh = self._call('2027-01-01')                                   # after midnight IST
            self.assertNotIn('marker', fresh)
            self.assertEqual(fresh['start_date'], '2027-01-01')
        finally:
            A.period_cache.clear()


class WeekLabelsCarryYear(unittest.TestCase):
    def test_labels_have_year_and_cross_year_week_uses_sunday(self):
        weeks = WR._week_list(today=date(2027, 1, 12))
        by_week = {w['week']: w['label'] for w in weeks}
        self.assertEqual(by_week['2026-12-28'], 'Dec 28 – Jan 3, 2027')
        self.assertEqual(by_week['2027-01-04'], 'Jan 4 – Jan 10, 2027')
        self.assertEqual(by_week['2027-01-11'], 'Jan 11 – Jan 17, 2027')
        self.assertTrue(by_week['2026-06-01'].endswith(', 2026'))
        self.assertTrue(all(w['label'][-4:].isdigit() for w in weeks))


if __name__ == '__main__':
    unittest.main()
