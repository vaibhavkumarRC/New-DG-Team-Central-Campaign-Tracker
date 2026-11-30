"""Slack health block: checks added with the Sales POD and Login History tabs."""
import os
import tempfile
import types
import unittest

from flask import Flask

import health
import login_history as LH
import sales_pod as SP


def _ok_probe(url, key, timeout=10):
    return None


def _build(**kw):
    return health.build(cache={}, backup_status={'local': {}, 'github': {}}, probe=_ok_probe, **kw)


class SignInGateTest(unittest.TestCase):
    def test_gate_on(self):
        ok, lines = _build(auth_mod=types.SimpleNamespace(GOOGLE_CLIENT_ID='x', ALLOWED_DOMAIN='rapidclaims.ai'))
        self.assertTrue(any('Sign-in @rapidclaims.ai' in l for l in lines) or not ok)
        self.assertFalse(any('Sign-in gate' in l for l in lines))

    def test_gate_off_is_alarm(self):
        ok, lines = _build(auth_mod=types.SimpleNamespace(GOOGLE_CLIENT_ID='', ALLOWED_DOMAIN='rapidclaims.ai'))
        self.assertFalse(ok)
        self.assertTrue(any('Sign-in gate OFF' in l for l in lines))

    def test_other_domain_is_alarm(self):
        ok, lines = _build(auth_mod=types.SimpleNamespace(GOOGLE_CLIENT_ID='x', ALLOWED_DOMAIN='gmail.com'))
        self.assertTrue(any('allows @gmail.com' in l for l in lines))

    def test_old_callers_unaffected(self):
        ok, lines = _build()
        self.assertFalse(any('Sign-in' in l or 'Sales POD' in l or 'Login History' in l for l in lines))


class SalesPodHealthTest(unittest.TestCase):
    def _init(self, records):
        SP._cache.clear()
        SP._errors.clear()
        SP.init_app(Flask(__name__), soql=lambda q, **kw: {'records': records},
                    data_dir=tempfile.mkdtemp(), admin_token='tok')

    def test_ok(self):
        self._init([{'t': 'W1', 'c': 10}, {'t': None, 'c': 5}])
        self.assertEqual(SP.health(), {'ok_text': 'Sales POD 10 accts'})

    def test_unknown_value_and_zero(self):
        self._init([{'t': 'W7', 'c': 3}])
        issues = SP.health()['issues']
        self.assertTrue(any('no Salesforce account has a 2027 Territory' in i for i in issues))
        self.assertTrue(any('W7 (3)' in i for i in issues))

    def test_query_failure(self):
        SP._cache.clear(); SP._errors.clear()
        def boom(q, **kw):
            raise RuntimeError('INVALID_SESSION_ID')
        SP.init_app(Flask(__name__), soql=boom, data_dir=tempfile.mkdtemp(), admin_token='tok')
        self.assertIn('INVALID_SESSION_ID', SP.health()['issues'][0])

    def test_recent_route_failures_reported(self):
        self._init([{'t': 'W1', 'c': 10}])
        SP._record_error('/api/sales-pod/leads', RuntimeError('timeout'))
        issues = SP.health()['issues']
        self.assertTrue(any('1 request(s) failed' in i and 'timeout' in i for i in issues))

    def test_in_build(self):
        self._init([{'t': 'W1', 'c': 10}])
        ok, lines = _build(sales_pod=SP)
        self.assertFalse(any('Sales POD' in l for l in lines))           # healthy → no issue line
        self._init([{'t': 'W7', 'c': 3}])
        ok, lines = _build(sales_pod=SP)
        self.assertFalse(ok)
        self.assertTrue(any(l.startswith('• ') and 'Sales POD tab' in l for l in lines))


class LoginHistoryHealthTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        os.environ['LOGIN_HISTORY_OWNER'] = 'owner@rapidclaims.ai'
        LH._failures.clear()
        self.app = Flask(__name__)
        LH.init_app(self.app, data_dir=self.tmp)

    def tearDown(self):
        os.environ.pop('LOGIN_HISTORY_OWNER', None)

    def test_quiet_is_ok(self):
        self.assertEqual(LH.health(), {'ok_text': 'Login History 0 active 7d'})

    def test_owner_missing(self):
        os.environ['LOGIN_HISTORY_OWNER'] = ''
        self.assertIn('LOGIN_HISTORY_OWNER not set', LH.health()['issues'][0])

    def test_security_events(self):
        with self.app.test_request_context('/x', headers={'X-Forwarded-For': '103.21.44.9'}) as ctx:
            LH.record_rejected('outsider@gmail.com', 'only @rapidclaims.ai accounts are allowed', ctx.request)
        with self.app.test_request_context('/api/sdrs', method='POST', json={'name': 'X'},
                                           headers={'X-Admin-Token': 'guess', 'X-Forwarded-For': '185.220.101.4'}) as ctx:
            LH.record_admin_action(ctx.request, 403, None, lambda t: False)
        with self.app.test_request_context('/api/sdrs', method='POST', json={'name': 'Ok'},
                                           headers={'X-Admin-Token': 'tok'}) as ctx:
            LH.record_admin_action(ctx.request, 200, None, lambda t: t == 'tok')    # allowed: not a warning
        issues = LH.health()['issues']
        self.assertTrue(any('1 rejected sign-in' in i and 'outsider@gmail.com (103.21.44.9)' in i for i in issues))
        self.assertTrue(any('1 refused admin action' in i and '185.220.101.4' in i for i in issues))

    def test_recording_failure(self):
        LH.PATH = '/nonexistent-dir/x.json'
        LH._state = None
        try:
            with self.app.test_request_context('/x') as ctx:
                LH.record_rejected('a@b.c', 'r', ctx.request)
        finally:
            LH.PATH = os.path.join(self.tmp, 'login_history.json')
            LH._state = None
        self.assertTrue(any('recording failure' in i for i in LH.health()['issues']))


if __name__ == '__main__':
    unittest.main()
