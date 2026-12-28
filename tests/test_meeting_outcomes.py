"""Mtgs Done / No Show = outcome of the SAME meetings counted in Mtgs Generated."""
import os, sys, unittest
from unittest import mock
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app as A


LEDGER = {
    'c1': {'lead_ids': ['L1', 'L2', 'L3', 'L4', 'L5', 'L6'], 'meetings': {
        'L1': {'date': '2026-10-05'}, 'L2': {'date': '2026-10-06'}, 'L3': {'date': '2026-10-07'},
        'L4': {'date': '2026-10-08'}, 'L5': {'date': '2026-10-09'},
        'L6': {'date': '2026-08-01'},            # before the window → not counted
    }},
    'c2': {'lead_ids': ['L7'], 'meetings': {'L7': {'date': '2026-11-02'}}},
}
CAMPS = [{'id': 'c1', 'start_date': '2026-10-01', 'end_date': '2026-10-31'},
         {'id': 'c2', 'start_date': '2026-11-01', 'end_date': ''},
         {'id': 'c3', 'start_date': '2026-12-01', 'end_date': ''}]     # not in the ledger
STATUSES = {
    'L1': ('Meeting Done-SQL', 'SQL'),
    'L2': ('Meeting Scheduled', 'S1 Converted'),     # reached S1 → done
    'L3': ('Meeting No Show', 'Unqualified'),
    'L4': ('Meeting Cancelled/Declined', 'Nurture'),
    'L6': ('Meeting Done-Nurture', 'Nurture'),       # outside window, never counted
    'L7': (None, 'MQL'),                             # blank status → open
    # L5 missing = lead merged/deleted → open
}


class Outcome(unittest.TestCase):
    def test_classification(self):
        self.assertEqual(A.meeting_outcome('Meeting Done- Not Interested', 'Nurture'), 'done')
        self.assertEqual(A.meeting_outcome(None, 'S1 Converted'), 'done')
        self.assertEqual(A.meeting_outcome('Meeting No Show', None), 'noshow')
        self.assertEqual(A.meeting_outcome('Meeting Cancelled/Declined', None), 'cancelled')
        for ms in ('Meeting Scheduled', 'Meeting Rescheduled', None):
            self.assertEqual(A.meeting_outcome(ms, 'MQL'), 'open')

    def test_counted_ids_match_meetings_from_ledger(self):
        for c in CAMPS:
            ids = A.counted_meeting_ids(LEDGER, c)
            total, _ = A.meetings_from_ledger((LEDGER.get(c['id']) or {}).get('meetings', {}),
                                              c['start_date'] or None, c['end_date'] or None)
            self.assertEqual(len(ids), total, c['id'])
        self.assertNotIn('L6', A.counted_meeting_ids(LEDGER, CAMPS[0]))

    def test_campaign_outcomes_add_up_to_meetings(self):
        out = A.campaign_meeting_outcomes(CAMPS, LEDGER, STATUSES)
        self.assertEqual(out['c1'], {'gen_done': 2, 'gen_noshow': 1, 'gen_cancelled': 1, 'gen_open': 1})
        self.assertEqual(out['c2'], {'gen_done': 0, 'gen_noshow': 0, 'gen_cancelled': 0, 'gen_open': 1})
        self.assertEqual(out['c3'], {'gen_done': 0, 'gen_noshow': 0, 'gen_cancelled': 0, 'gen_open': 0})
        for c in CAMPS:
            self.assertEqual(sum(out[c['id']].values()), len(A.counted_meeting_ids(LEDGER, c)))


class FetchStatuses(unittest.TestCase):
    def test_failure_returns_none(self):
        with mock.patch.object(A, 'soql', return_value=None):
            self.assertIsNone(A.fetch_meeting_statuses(['L1']))

    def test_batches_and_maps(self):
        def fake(q, paginate=True):
            ids = [x.strip("'") for x in q.split('IN (')[1].rstrip(')').split(',')]
            return {'records': [{'Id': i, 'Meeting_Status__c': 'Meeting No Show', 'Status': 'X'} for i in ids]}
        ids = [f'L{i}' for i in range(1, 1201)]
        with mock.patch.object(A, 'soql', side_effect=fake) as m:
            got = A.fetch_meeting_statuses(ids + ids[:10])
        self.assertEqual(len(got), 1200)
        self.assertEqual(m.call_count, 3)       # 500 + 500 + 200


class FilterModal(unittest.TestCase):
    def test_modal_keeps_only_that_outcome(self):
        leads = [{'id': 'L1'}, {'id': 'L3'}, {'id': 'L5'}, {'id': 'L7'}]
        with mock.patch.object(A, 'fetch_meeting_statuses', return_value=STATUSES):
            self.assertEqual([l['id'] for l in A._filter_meetings_by_outcome(leads, 'done')], ['L1'])
            self.assertEqual([l['id'] for l in A._filter_meetings_by_outcome(leads, 'noshow')], ['L3'])
            opn = A._filter_meetings_by_outcome(leads, 'open')
            self.assertEqual([(l['id'], l['meeting_status']) for l in opn],
                             [('L5', 'Lead not in Salesforce'), ('L7', 'Status blank')])
            self.assertEqual(A._filter_meetings_by_outcome(leads, 'bogus'), [])
        with mock.patch.object(A, 'fetch_meeting_statuses', return_value=None):
            self.assertEqual(A._filter_meetings_by_outcome(leads, 'done'), [])


class SlackLine(unittest.TestCase):
    def test_rate(self):
        self.assertEqual(A.no_show_rate(267, 249), 48)
        self.assertEqual(A.no_show_rate(0, 0), 0)

    def test_line_uses_generated_basis(self):
        camps = [{'meetings': 600}, {'meetings': 94}]
        line = A._slack_meetings_line(camps, {'gen_done': 267, 'gen_noshow': 249, 'meeting_done': 680})
        self.assertIn('Mtgs Generated: *694*', line)
        self.assertIn('Done: *267*', line)
        self.assertIn('No-Show: *249*', line)
        self.assertIn('48% no-show rate', line)

    def test_line_falls_back_before_first_sync(self):
        line = A._slack_meetings_line([], {'meeting_done': 680, 'meeting_noshow': 476})
        self.assertIn('Meetings Done: *680*', line)


if __name__ == '__main__':
    unittest.main()
