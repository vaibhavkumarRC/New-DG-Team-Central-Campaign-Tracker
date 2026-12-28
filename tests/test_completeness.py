"""completeness.py: every Salesforce meeting + MQL/SQL lead reaches dg-campaign-history, whether or not a campaign holds it."""
import os, sys, unittest
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE); sys.path.insert(0, ROOT); sys.path.insert(0, HERE)
os.environ.setdefault('SUPABASE_SERVICE_KEY', 'x')
import completeness as CP, history as H, health

def lead(i, on=None, **k):
    r = {'Id': i, 'Name': f'Person {i}', 'Title': 'CFO', 'Company': 'Acme', 'Status': 'New', 'Meeting_Generated_on__c': on, 'Meeting_Generated_by__c': 'Matt', 'Meeting_Status__c': None}
    r.update(k); return r

class DB:
    """In-memory Salesforce + Supabase standing in for the history module's helpers."""
    LEAD_FIELDS = 'Id'
    def __init__(self, sf, meetings=(), leads=(), opps=None, drop=False):
        self.sf = sf; self.t = {'meetings': [dict(m) for m in meetings], 'leads': [dict(l) for l in leads], 'meeting_status_history': [], 'dq_findings': []}
        self.o = opps or {}; self.drop = drop; self._state = {'meetings': {}, 'primary': {}}; self.writes = 0
        self._deps = {'norm_sdr': lambda n: {'Matt Bates': 'Matt'}.get(n, n), 'soql': self.soql}
        for f in ('_norm_seniority', '_norm_function', '_ist_date_from_utc', '_state_from_lead', '_lead_row', '_hash', '_iso'): setattr(self, f, getattr(H, f))
    def soql(self, q, paginate=False):
        if self.sf is None: return None
        return {'records': [dict(r) for r in self.sf if (r['Status'] in ('MQL', 'SQL') if 'Status IN' in q else r.get('Meeting_Generated_on__c'))]}
    def _fetch_leads(self, ids): return {r['Id']: r for r in self.sf if r['Id'] in ids}
    def _fetch_opps(self, ids): return {k: v for k, v in self.o.items() if k in ids}
    def _get_all(self, t, p, order=None):
        return [dict(x) for x in self.t[t] if t != 'leads' or (x['current_status'] in ('MQL', 'SQL'))]
    def _http(self, m, t, p=None, *a, **k): return [dict(x) for x in self.t[t] if x['lead_id'] in p['lead_id']]
    def _insert(self, t, rows, on_conflict=None, prefer='resolution=ignore-duplicates', **k):
        self.writes += len(rows)
        if self.drop and t == 'meetings': return 0
        for r in rows:
            old = next((x for x in self.t[t] if on_conflict and all(x.get(c) == r.get(c) for c in on_conflict.split(','))), None)
            if old is None: self.t[t].append(dict(r))
            elif 'merge' in prefer: old.update(r)
    def _patch(self, t, p, body):
        self.writes += 1
        for x in self.t[t]:
            if x['meeting_id'] == p['meeting_id'][3:]: x.update(body)
        return True
    def m(self, mid): return next(x for x in self.t['meetings'] if x['meeting_id'] == mid)

def stored(i, on, **k):
    d = {c: None for c in CP.STATE_KEYS + CP.DETAIL_KEYS + CP.FILL_ONLY_KEYS + CP.CONF_KEYS}
    d.update(meeting_id=f'{i}:{on}', lead_id=i, generated_on=on, booked_via='sfdc_field', name_at_meeting=f'Person {i}', superseded_by=None, is_done=False, is_noshow=False, is_sql=False, lead_status='New', generated_by='Matt'); d.update(k); return d

class Completeness(unittest.TestCase):
    def go(self, db, **k): s = {}; CP.run(9, s, db, **k); return s

    def test_meeting_with_no_campaign_is_saved_and_not_flagged(self):
        db = DB([lead('A', '2026-11-02', Meeting_Source__c='Conference List', Meeting_Generated_by__c='Matt Bates')]); self.go(db)
        self.assertEqual(db.m('A:2026-11-02')['generated_by'], 'Matt'); self.assertEqual((CP.status['saved'], CP.status['missing']), (1, 0))
        f = db.t['dq_findings'][0]; self.assertEqual((f['check_name'], f['severity']), ('unattributed_meeting', 'info')); self.assertTrue(f['resolved_at'])
        self.assertIn('A:2026-11-02', db._state['meetings'])

    def test_second_run_writes_nothing(self):
        db = DB([lead('A', '2026-11-02', Status='MQL', Meeting_Scheduled_on__c='2026-11-03T10:00:00.000+0000')]); self.go(db); n = db.writes; self.go(db); self.assertEqual(db.writes, n)

    def test_old_status_and_details_are_refreshed_at_any_age_but_never_blanked(self):
        db = DB([lead('A', '2026-01-10', Meeting_Status__c='Meeting No Show', Seller_Name__c='Lisa', Meeting_Source__c=None)], [stored('A', '2026-01-10', meeting_status='Meeting Scheduled', source='Events')]); self.go(db)
        m = db.m('A:2026-01-10'); self.assertEqual((m['meeting_status'], m['is_noshow'], m['seller'], m['source']), ('Meeting No Show', True, 'Lisa', 'Events')); self.assertEqual(len(db.t['meeting_status_history']), 1)

    def test_small_date_move_is_the_same_meeting_big_move_is_a_rebooking(self):
        db = DB([lead('A', '2026-10-05'), lead('B', '2026-10-05')], [stored('A', '2026-10-01'), stored('B', '2026-08-01')]); self.go(db)
        self.assertEqual(sorted(x['meeting_id'] for x in db.t['meetings']), ['A:2026-10-01', 'B:2026-08-01', 'B:2026-10-05']); self.assertEqual(db.m('B:2026-08-01')['superseded_by'], 'B:2026-10-05')

    def test_second_copy_of_the_same_person_and_time_is_not_counted_twice(self):
        t = '2026-10-27T03:30:00.000+0000'; db = DB([lead('A', '2026-10-27', Name='Jen A', Meeting_Scheduled_on__c=t, Meeting_Generated_by__c=None), lead('B', '2026-10-27', Name='Jen A', Meeting_Scheduled_on__c=t)]); self.go(db)
        self.assertEqual([x['lead_id'] for x in db.t['meetings']], ['B']); self.assertEqual((CP.status['missing'], len(CP.status['copies'])), (0, 1))

    def test_done_on_arrival_gets_no_history_row(self):
        db = DB([lead('A', '2026-11-02', Meeting_Status__c='Meeting Done-SQL')]); self.go(db); self.assertTrue(db.m('A:2026-11-02')['is_done']); self.assertEqual(db.t['meeting_status_history'], [])

    def test_mql_sql_leads_outside_campaigns_and_leavers(self):
        db = DB([lead('A', Status='MQL'), lead('B', Status='Nurture')], leads=[{'lead_id': 'B', 'current_status': 'MQL', 'is_converted': False}]); self.go(db)
        self.assertEqual({x['lead_id']: x['current_status'] for x in db.t['leads']}, {'A': 'MQL', 'B': 'Nurture'})

    def test_unreadable_salesforce_writes_nothing(self):
        for db in (DB(None, [stored('A', '2026-10-01')]), DB([], [stored('A', '2026-10-01'), stored('B', '2026-10-01')]), DB([lead('A', '2026-10-01', ConvertedOpportunityId='O1')], [stored('A', '2026-10-01', opp_stage='S1')])):
            with self.assertRaises(RuntimeError): self.go(db)
            self.assertEqual(db.writes, 0)

    def test_failed_write_is_reported_in_health(self):
        db = DB([lead('A', '2026-11-02')], drop=True); self.go(db); self.assertEqual(CP.status['missing'], 1); self.assertTrue(any('❌ All meetings saved: 1 ' in l and 'Person A' in l for l in self.health()))
        self.go(DB([lead('A', '2026-11-02')])); self.assertTrue(any('All meetings saved 1/1' in l for l in self.health()))
        CP.status.clear(); CP.status['error'] = 'RuntimeError: x'; self.assertTrue(any('❌ All meetings saved: check failed' in l for l in self.health()))

    def health(self):
        import test_health as TH                      # every other check healthy, so only this one speaks
        h = TH.HealthBlock('test_all_ok'); h.setUp(); h.hist.CP = CP
        return h.run_()[1]

    def test_dry_run_and_kill_switch_write_nothing(self):
        db = DB([lead('A', '2026-11-02')]); self.go(db, dry_run=True); self.assertEqual(db.writes, 0); os.environ['HISTORY_COMPLETENESS'] = 'off'
        try: self.go(db); self.assertEqual(db.writes, 0); self.assertIn('skipped', CP.summary())
        finally: del os.environ['HISTORY_COMPLETENESS']

    def test_conference_name_and_basis(self):
        T, V, W = '2026 Q4 November THRIVE Conference', '2026 Q1 February VIVE Conference', '2027 Q1 January HFMA WRS Conference'
        c = lambda **k: CP.conference(dict({'Meeting_Source__c': 'Conference List'}, **k), '2026-11-02')
        self.assertEqual(c(Met_At__c=T, Attending_Event__c=V), (T, 'met_at')); self.assertEqual(c(Attending_Event__c=V), (V, 'attending_event')); self.assertEqual(c(), (None, None))
        self.assertEqual(c(Met_At__c=f'{V};{T}'), (f'{V}; {T}', 'several_met_at'))                              # listed, not guessed
        self.assertEqual(CP.conference({'Meeting_Source__c': 'Conference List', 'Met_At__c': f'{V};{T}'}, '2026-02-23'), (V, 'met_at'))   # THRIVE was 7 months later
        self.assertEqual(c(Meeting_Source__c='Cold Outreach', Met_At__c=T), (None, None))

    def test_a_later_conference_never_rewrites_an_old_meeting(self):
        T, W = '2026 Q1 February VIVE Conference', '2026 Q2 June HFMA Annual Conference'
        db = DB([lead('A', '2026-02-10', Meeting_Source__c='Conference List', Met_At__c=W), lead('B', '2026-02-10', Meeting_Source__c='Events', Met_At__c=T)],
                [stored('A', '2026-02-10', source='Conference List', conference=T, conference_basis='attending_event'), stored('B', '2026-02-10', source='Events')]); self.go(db)
        self.assertEqual((db.m('A:2026-02-10')['conference'], db.m('B:2026-02-10')['conference']), (T, T))

    def test_order_in_flush(self):
        s = open(os.path.join(ROOT, 'history.py')).read(); i = [s.index(f"('{n}', lambda") for n in ('meetings', 'completeness', 'attribution')]; self.assertEqual(i, sorted(i))

if __name__ == '__main__': unittest.main()
