import json
import os
import tempfile
import unittest

from flask import Flask

import sales_pod


def _fake_soql(q, paginate=True, **kw):
    return {'records': [{'t': 'W1', 'c': 5}, {'t': 'Abhishek', 'c': 7},
                        {'t': None, 'c': 100}, {'t': 'Z9', 'c': 1}]}


class SalesPodAccessTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.app = Flask(__name__)
        self.app.secret_key = 'test'
        sales_pod._cache.clear()
        sales_pod.init_app(self.app, soql=_fake_soql, data_dir=self.dir, admin_token='tok')

        @self.app.route('/_as/<email>')
        def _as(email):
            from flask import session
            session['user'] = email
            return 'ok'

        self.c = self.app.test_client()

    def _get(self, path, **kw):
        return self.c.get(path, **kw)

    def test_no_session_is_denied(self):
        self.assertFalse(self._get('/api/sales-pod/access').get_json()['allowed'])
        self.assertEqual(self._get('/api/sales-pod/territories').status_code, 403)

    def test_default_list_is_vaibhav_only(self):
        self._get('/_as/someone@rapidclaims.ai')
        self.assertEqual(self._get('/api/sales-pod/territories').status_code, 403)
        self._get('/_as/VaibhavKumar@rapidclaims.ai')   # case-insensitive
        r = self._get('/api/sales-pod/territories')
        self.assertEqual(r.status_code, 200)
        d = r.get_json()
        self.assertEqual(d['in_map'], 12)
        self.assertEqual(d['blank'], 100)
        self.assertEqual(d['unknown_values'], {'Z9': 1})   # reported, not dropped
        none = next(r for r in d['territories'] if r['code'] == 'none')
        self.assertEqual(none['accounts'], 100)

    def test_allow_list_file(self):
        with open(os.path.join(self.dir, 'sales_pod_access.json'), 'w') as f:
            json.dump({'viewers': ['ted@rapidclaims.ai']}, f)
        self._get('/_as/ted@rapidclaims.ai')
        self.assertTrue(self._get('/api/sales-pod/access').get_json()['allowed'])

    def test_env_viewers(self):
        os.environ['SALES_POD_VIEWERS'] = ' Second.Viewer@rapidclaims.ai ,'
        try:
            self._get('/_as/second.viewer@rapidclaims.ai')
            self.assertTrue(self._get('/api/sales-pod/access').get_json()['allowed'])
            self._get('/_as/someone@rapidclaims.ai')
            self.assertFalse(self._get('/api/sales-pod/access').get_json()['allowed'])
        finally:
            os.environ.pop('SALES_POD_VIEWERS', None)

    def test_damaged_file_falls_back_to_default_not_open(self):
        with open(os.path.join(self.dir, 'sales_pod_access.json'), 'w') as f:
            f.write('{not json')
        self._get('/_as/someone@rapidclaims.ai')
        self.assertFalse(self._get('/api/sales-pod/access').get_json()['allowed'])

    def test_admin_token(self):
        self.assertTrue(self._get('/api/sales-pod/access',
                                  headers={'X-Admin-Token': 'tok'}).get_json()['allowed'])
        self.assertFalse(self._get('/api/sales-pod/access',
                                   headers={'X-Admin-Token': 'wrong'}).get_json()['allowed'])


class SalesPodAccountsTest(unittest.TestCase):
    def setUp(self):
        def soql(q, paginate=True, **kw):
            if 'FROM Opportunity' in q:
                assert "StageName LIKE 'S_ -%'" in q   # S1-S5 only, never IsClosed
                return {'records': [{'AccountId': 'A1', 'StageName': 'S1 - Need Identified'},
                                    {'AccountId': 'A1', 'StageName': 'S3 - NDA/BAA Signed for Audit'}]}
            if 'Territory_2027__c = null' in q:
                return {'records': [{'Id': 'A9', 'Name': 'off map', 'Territory_2027__c': None}]}
            return {'records': [
                {'Id': 'A1', 'Name': 'b co', 'Territory_2027__c': 'W1', 'Book_Owner_2027__c': 'Ted',
                 'Owner': {'Name': 'Matt Bates'}, 'Revenue_Bucket__c': '$50-100M', 'Account_Tier__c': '1'},
                {'Id': 'A2', 'Name': 'A co', 'Territory_2027__c': 'W1', 'Book_Owner_2027__c': 'Ted',
                 'Owner': {'Name': 'Ted Lajic'}, 'Revenue_Bucket__c': 'Less than $10M'},
                {'Id': 'A3', 'Name': 'c co', 'Territory_2027__c': 'E1', 'Book_Owner_2027__c': 'Lisa',
                 'Owner': None, 'Revenue_Bucket__c': 'More than $1B'}]}
        app = Flask(__name__)
        sales_pod._cache.clear()
        sales_pod.init_app(app, soql=soql, data_dir=tempfile.mkdtemp(), admin_token='tok')
        self.c = app.test_client()

    def test_territory_filter_open_deal_and_unknowns(self):
        d = self.c.get('/api/sales-pod/accounts?territory=W1', headers={'X-Admin-Token': 'tok'}).get_json()
        self.assertEqual(d['total'], 2)
        self.assertEqual(d['open_deal_accounts'], 1)
        rows = self.c.get('/api/sales-pod/account-rows?territory=W1', headers={'X-Admin-Token': 'tok'}).get_json()['rows']
        self.assertEqual([r['name'] for r in rows], ['A co', 'b co'])
        self.assertEqual(rows[1]['open_stage'], 'S3 - NDA/BAA Signed for Audit')   # most advanced
        rev = next(b for b in d['breakdowns'] if b['key'] == 'revenue')
        self.assertEqual([i[0] for i in rev['items']], ['Less than $10M', '$50-100M'])
        tier = next(b for b in d['breakdowns'] if b['key'] == 'tier')
        self.assertEqual(tier['items'], [['1', 1], ['__unknown__', 1]])

    def test_all_and_bad_territory(self):
        h = {'X-Admin-Token': 'tok'}
        all_ = self.c.get('/api/sales-pod/accounts?territory=all', headers=h).get_json()
        self.assertEqual(all_['total'], 3)
        rev = next(b for b in all_['breakdowns'] if b['key'] == 'revenue')
        self.assertEqual(rev['items'][-1][0], 'More than $1B')
        self.assertEqual(self.c.get('/api/sales-pod/accounts?territory=ZZ', headers=h).status_code, 400)
        self.assertEqual(self.c.get('/api/sales-pod/accounts?territory=W1').status_code, 403)
        none = self.c.get('/api/sales-pod/accounts?territory=none', headers=h).get_json()
        self.assertEqual(none['total'], 1)

    def test_row_paging_and_search(self):
        h = {'X-Admin-Token': 'tok'}
        p = self.c.get('/api/sales-pod/account-rows?territory=all&limit=2', headers=h).get_json()
        self.assertEqual((p['total'], [r['name'] for r in p['rows']]), (3, ['A co', 'b co']))
        p = self.c.get('/api/sales-pod/account-rows?territory=all&q=matt', headers=h).get_json()
        self.assertEqual([r['name'] for r in p['rows']], ['b co'])


class SalesPodLeadsTest(unittest.TestCase):
    def setUp(self):
        self.queries = []
        def soql(q, paginate=True, **kw):
            self.queries.append(q)
            assert "Status != 'Reject Lead'" in q
            if ' v, ' in q:   # chart query
                return {'records': [{'t': 'W1', 'v': 'C Level', 'c': 3}, {'t': 'W1', 'v': None, 'c': 2},
                                    {'t': 'E1', 'v': 'C Level', 'c': 4}]}
            if 'DoNotCall = false' in q:
                return {'records': [{'t': 'W1', 'c': 4}, {'t': 'E1', 'c': 1}]}
            return {'records': [{'t': 'W1', 'c': 5}, {'t': 'E1', 'c': 4}]}
        app = Flask(__name__)
        sales_pod._cache.clear()
        sales_pod.init_app(app, soql=soql, data_dir=tempfile.mkdtemp(), admin_token='tok')
        self.c = app.test_client()
        self.h = {'X-Admin-Token': 'tok'}

    def test_rules_in_queries(self):
        self.c.get('/api/sales-pod/leads?territory=all', headers=self.h)
        joined = ' | '.join(self.queries)
        self.assertIn('(Phone != null OR MobilePhone != null) AND DoNotCall = false', joined)
        self.assertIn('LinkedInProfileURL__c != null', joined)
        self.assertIn('Last_Touch_Date__c < LAST_N_DAYS:60', joined)
        self.assertIn('Last_Touch_Date__c = null', joined)

    def test_territory_and_all(self):
        w1 = self.c.get('/api/sales-pod/leads?territory=W1', headers=self.h).get_json()
        tiles = {t['key']: t['n'] for t in w1['tiles']}
        self.assertEqual(tiles['total'], 5)
        self.assertEqual(tiles['phone'], 4)
        mg = next(c for c in w1['charts'] if c['key'] == 'mgmt')
        self.assertEqual(mg['items'], [['C Level', 3], ['__unknown__', 2]])
        self.assertEqual(mg['filled'], 3)
        al = self.c.get('/api/sales-pod/leads?territory=all', headers=self.h).get_json()
        self.assertEqual({t['key']: t['n'] for t in al['tiles']}['total'], 9)
        self.assertEqual(self.c.get('/api/sales-pod/leads?territory=W1').status_code, 403)


class SalesPodMeetingsTest(unittest.TestCase):
    def setUp(self):
        def soql(q, paginate=True, **kw):
            if 'FROM Opportunity' in q:
                return {'records': [
                    {'Id': 'O1', 'Name': 'd1', 'StageName': 'S1 - Need Identified', 'Amount': 100,
                     'CreatedDate': '2026-03-31T20:00:00.000+0000', 'Account': {'Territory_2027__c': 'W1'}},  # IST 1 Apr
                    {'Id': 'O2', 'Name': 'd2', 'StageName': 'Nurture', 'Amount': None,
                     'CreatedDate': '2026-04-02T10:00:00.000+0000', 'Account': None}]}
            if 'ConvertedOpportunityId' in q:
                return {'records': [{'ConvertedOpportunityId': 'O1', 'Meeting_Source__c': 'Events'}]}
            return {'records': [
                {'Id': 'L1', 'FirstName': 'A', 'LastName': 'One', 'Status': 'S1 Converted',
                 'Meeting_Status__c': 'Meeting Scheduled', 'Meeting_Generated_on__c': '2026-04-05',
                 'Meeting_Source__c': 'Cold Outreach', 'Account_Lookup__r': {'Name': 'X', 'Territory_2027__c': 'W1'}},
                {'Id': 'L2', 'FirstName': 'B', 'LastName': 'Two', 'Status': 'MQL',
                 'Meeting_Status__c': 'Meeting Done-SQL', 'Meeting_Generated_on__c': '2026-04-06',
                 'Meeting_Source__c': 'Events', 'Account_Lookup__r': {'Name': 'Y', 'Territory_2027__c': 'W1'}},
                {'Id': 'L3', 'FirstName': 'C', 'LastName': 'Three', 'Status': 'Unqualified',
                 'Meeting_Status__c': 'Meeting No Show', 'Meeting_Generated_on__c': '2026-04-07',
                 'Meeting_Source__c': None, 'Account_Lookup__r': None},
                {'Id': 'L4', 'FirstName': 'D', 'LastName': 'Four', 'Status': 'MQL',
                 'Meeting_Status__c': 'Meeting Done-SQL', 'Meeting_Generated_on__c': '2025-12-30',
                 'Meeting_Source__c': 'Cold Outreach', 'Account_Lookup__r': {'Name': 'Z', 'Territory_2027__c': 'W1'}}]}
        app = Flask(__name__)
        sales_pod._cache.clear()
        sales_pod.init_app(app, soql=soql, data_dir=tempfile.mkdtemp(), admin_token='tok', norm_sdr=lambda x: x)
        self.c = app.test_client()
        self.h = {'X-Admin-Token': 'tok'}

    def _get(self, t, frm='2026-04-01', to='2026-04-30'):
        return self.c.get(f'/api/sales-pod/meetings?territory={t}&from={frm}&to={to}', headers=self.h).get_json()

    def test_source_buckets(self):
        self.assertEqual(sales_pod.source_bucket('Cold Outreach'), 'Cold')
        self.assertEqual(sales_pod.source_bucket('Events'), 'Conference')
        self.assertEqual(sales_pod.source_bucket('Conference List'), 'Conference')
        self.assertEqual(sales_pod.source_bucket('Inbound'), 'Inbound')
        self.assertEqual(sales_pod.source_bucket(None), 'Unknown')

    def test_tiles_period_and_territory(self):
        d = self._get('W1')
        t = {x['key']: x for x in d['tiles']}
        self.assertEqual(t['booked']['n'], 2)                           # L4 is before the period
        self.assertEqual(t['done']['n'], 2)                             # S1 Converted counts as done
        self.assertEqual(t['sql']['split'], {'Cold': 0, 'Conference': 1, 'Inbound': 0, 'Unknown': 0})
        self.assertEqual(t['s1']['n'], 1)                               # created 1 Apr IST
        self.assertEqual(t['s1']['split']['Conference'], 1)             # main lead source = Events
        self.assertEqual(t['s1']['amount'], 100)
        none = {x['key']: x for x in self._get('none')['tiles']}
        self.assertEqual(none['booked']['n'], 1)                        # no Account Lookup
        self.assertEqual(none['noshow']['split']['Unknown'], 1)
        self.assertEqual(none['s1']['split']['Unknown'], 1)             # deal with no converted lead
        self.assertEqual(none['s1']['no_amount'], 1)
        self.assertEqual(self.c.get('/api/sales-pod/meetings?territory=W1&from=2026-13-01',
                                    headers=self.h).status_code, 400)


class SalesPodActivityTest(unittest.TestCase):
    def setUp(self):
        self.queries = []
        def soql(q, paginate=True, **kw):
            self.queries.append(q)
            return {'records': [{'c': 3 if 'FROM Lead' in q else 1}]}
        app = Flask(__name__)
        sales_pod._cache.clear()
        sales_pod.init_app(app, soql=soql, data_dir=tempfile.mkdtemp(), admin_token='tok')
        self.c = app.test_client()
        self.h = {'X-Admin-Token': 'tok'}

    def test_counts_leads_plus_contacts_with_ist_window(self):
        d = self.c.get('/api/sales-pod/activity?territory=W1&from=2026-11-01&to=2026-11-30', headers=self.h).get_json()
        t = {x['key']: x for x in d['tiles']}
        self.assertEqual((t['calls']['n'], t['calls']['on_leads'], t['calls']['on_contacts']), (4, 3, 1))
        q = ' | '.join(self.queries)
        self.assertIn('CreatedDate >= 2026-11-01T00:00:00+05:30', q)
        self.assertIn("Account_Lookup__r.Territory_2027__c = 'W1'", q)
        self.assertIn("Account.Territory_2027__c = 'W1'", q)
        emails = next(x for x in self.queries if 'Instantly - EMAIL_SENT' in x)
        self.assertIn('[Outreach] [Email] [Out]', emails)
        self.assertNotIn("LIKE '%Outreach%'", emails)   # opens/clicks are not "sent"

    def test_none_and_all_clauses_and_dates_required(self):
        self.c.get('/api/sales-pod/activity?territory=none&from=2026-11-01&to=2026-11-02', headers=self.h)
        self.assertTrue(any('Account_Lookup__r.Territory_2027__c = null' in q for q in self.queries))
        self.assertEqual(self.c.get('/api/sales-pod/activity?territory=W1', headers=self.h).status_code, 400)
        self.assertEqual(self.c.get('/api/sales-pod/activity?territory=W1&from=2026-11-01&to=2026-11-02').status_code, 403)


class SalesPodErrorTest(unittest.TestCase):
    def test_broken_salesforce_reply_is_502_not_400(self):
        def soql(q, paginate=True, **kw):
            return json.loads('')   # JSONDecodeError, a ValueError subclass
        app = Flask(__name__)
        sales_pod._cache.clear()
        sales_pod.init_app(app, soql=soql, data_dir=tempfile.mkdtemp(), admin_token='tok')
        r = app.test_client().get('/api/sales-pod/territories', headers={'X-Admin-Token': 'tok'})
        self.assertEqual(r.status_code, 502)
        self.assertNotIn('Expecting value', r.get_json()['error'])


if __name__ == '__main__':
    unittest.main()
