import json
import os
import tempfile
import unittest
from unittest import mock

from flask import Flask, session

import auth
import login_history as LH

OWNER = 'owner@rapidclaims.ai'
CHROME_MAC = ('Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 '
              '(KHTML, like Gecko) Chrome/131.0 Safari/537.36')
SAFARI_IPHONE = ('Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 '
                 '(KHTML, like Gecko) Version/18.0 Mobile/15E148 Safari/604.1')


def _app(tmp, owner=OWNER):
    os.environ['LOGIN_HISTORY_OWNER'] = owner
    LH._last_touch.clear()
    app = Flask(__name__)
    app.secret_key = 'test'
    LH.init_app(app, data_dir=tmp)

    @app.route('/_as/<email>')
    def _as(email):
        session['user'] = email
        return 'ok'

    @app.route('/api/sdrs', methods=['POST'])
    def add_sdr():
        return {'ok': True}

    @app.route('/api/calls-trend', methods=['POST'])
    def trend():
        return {'ok': True}

    @app.after_request
    def _audit(resp):
        LH.record_admin_action(__import__('flask').request, resp.status_code,
                               session.get('user'), lambda t: t == 'tok')
        return resp
    return app


class AccessTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        os.environ.pop('LOGIN_HISTORY_OWNER', None)

    def test_owner_only(self):
        c = _app(self.tmp).test_client()
        self.assertFalse(c.get('/api/login-history/access').get_json()['allowed'])
        self.assertEqual(c.get('/api/login-history').status_code, 403)
        c.get('/_as/someone@rapidclaims.ai')
        self.assertEqual(c.get('/api/login-history').status_code, 403)
        c.get('/_as/Owner@RapidClaims.ai')                   # case-insensitive
        self.assertEqual(c.get('/api/login-history').status_code, 200)

    def test_admin_token_does_not_open_it(self):
        c = _app(self.tmp).test_client()
        self.assertEqual(c.get('/api/login-history', headers={'X-Admin-Token': 'tok'}).status_code, 403)

    def test_unset_owner_hides_from_everyone(self):
        c = _app(self.tmp, owner='').test_client()
        c.get('/_as/' + OWNER)
        self.assertFalse(c.get('/api/login-history/access').get_json()['allowed'])
        self.assertEqual(c.get('/api/login-history').status_code, 403)

    def test_file_created_at_boot(self):
        _app(self.tmp)
        self.assertTrue(os.path.exists(os.path.join(self.tmp, 'login_history.json')))


class RecordingTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.app = _app(self.tmp)

    def tearDown(self):
        os.environ.pop('LOGIN_HISTORY_OWNER', None)

    def _req(self, ua=CHROME_MAC, ip='1.2.3.4', **kw):
        return self.app.test_request_context('/x', headers={'User-Agent': ua, 'X-Forwarded-For': f'{ip}, 10.0.0.1'}, **kw)

    def test_signin_new_device_and_people(self):
        with self._req() as ctx:
            LH.record_signin('a@rapidclaims.ai', 'A Person', ctx.request)
        with self._req() as ctx:
            LH.record_signin('a@rapidclaims.ai', '', ctx.request)
        with self._req(ua=SAFARI_IPHONE, ip='5.6.7.8') as ctx:
            LH.record_signin('a@rapidclaims.ai', '', ctx.request)
        d = LH.payload()
        self.assertEqual([s['new_device'] for s in d['signins']], [True, False, True])   # newest first
        self.assertEqual(d['signins'][0]['device'], 'Safari on iPhone')
        self.assertEqual(d['signins'][1]['device'], 'Chrome on Mac')
        self.assertEqual(d['signins'][0]['ip'], '5.6.7.8')                               # first XFF hop
        p = d['people'][0]
        self.assertEqual((p['email'], p['name']), ('a@rapidclaims.ai', 'A Person'))    # name kept
        self.assertEqual(d['tiles']['active_today'], 1)

    def test_rejected_and_month_tile(self):
        with self._req() as ctx:
            LH.record_rejected('x@gmail.com', 'only @rapidclaims.ai accounts are allowed', ctx.request)
        d = LH.payload()
        self.assertEqual(d['rejected'][0]['email'], 'x@gmail.com')
        self.assertEqual(d['tiles']['rejected_month'], 1)

    def test_touch_is_throttled_and_adds_people(self):
        writes = []
        real = LH._save
        with mock.patch.object(LH, '_save', side_effect=lambda st: (writes.append(1), real(st))):
            LH.touch('b@rapidclaims.ai')
            LH.touch('b@rapidclaims.ai')
        self.assertEqual(len(writes), 1)
        p = LH.payload()['people'][0]
        self.assertEqual((p['email'], p['last_signin']), ('b@rapidclaims.ai', ''))

    def test_retention_drops_old_rows(self):
        st = LH._load()
        st['signins'].append({'at': '2020-01-01T00:00:00Z', 'email': 'old@rapidclaims.ai'})
        st['people']['old@rapidclaims.ai'] = {'first_seen': '2020-01-01T00:00:00Z', 'last_seen': '2020-01-01T00:00:00Z'}
        with self._req() as ctx:
            LH.record_signin('a@rapidclaims.ai', '', ctx.request)
        d = LH.payload()
        self.assertEqual([s['email'] for s in d['signins']], ['a@rapidclaims.ai'])
        self.assertNotIn('old@rapidclaims.ai', [p['email'] for p in d['people']])

    def test_admin_actions(self):
        c = self.app.test_client()
        c.post('/api/sdrs', json={'name': 'New SDR'}, headers={'X-Admin-Token': 'tok'})
        c.post('/api/sdrs', json={'name': 'Bad'}, headers={'X-Admin-Token': 'nope'})
        c.post('/api/calls-trend', json={})                       # read-only POST: skipped
        c.get('/api/login-history')                                # GET: skipped
        acts = LH.payload()['admin_actions']
        self.assertEqual([(a['what'], a['who']) for a in acts],
                         [('Added SDR Bad', 'wrong admin token'), ('Added SDR New SDR', 'admin token')])

    def test_check_admin_only_wrong_tokens_and_never_stores_token(self):
        with self.app.test_request_context('/api/check-admin', method='POST', json={'token': 'tok'}) as ctx:
            LH.record_admin_action(ctx.request, 200, None, lambda t: t == 'tok')       # accepted: not recorded
        self.assertEqual(LH.payload()['admin_actions'], [])
        with self.app.test_request_context('/api/check-admin', method='POST', json={'token': 'guess-xyz'}) as ctx:
            LH.record_admin_action(ctx.request, 200, None, lambda t: t == 'tok')
        raw = open(os.path.join(self.tmp, 'login_history.json')).read()
        self.assertNotIn('guess-xyz', raw)
        self.assertEqual(LH.payload()['admin_actions'][0]['what'], 'Admin mode check: wrong token')

    def test_damaged_file_is_kept_aside(self):
        path = os.path.join(self.tmp, 'login_history.json')
        with open(path, 'w') as f:
            f.write('{broken')
        LH._state = None
        self.assertEqual(LH.payload()['people'], [])
        self.assertTrue(os.path.exists(path + '.bad'))

    def test_recording_never_raises(self):
        LH.PATH = '/nonexistent-dir/x.json'
        try:
            with self._req() as ctx:
                LH.record_signin('a@rapidclaims.ai', '', ctx.request)   # must not raise
        finally:
            LH.PATH = os.path.join(self.tmp, 'login_history.json')

    def test_describe(self):
        self.assertEqual(LH.describe('POST', '/api/campaigns', {'name': 'C1'}), 'Added campaign C1')
        self.assertEqual(LH.describe('DELETE', '/api/campaigns/abc', None), 'Deleted campaign abc')
        self.assertEqual(LH.describe('POST', '/api/campaigns/abc/sync', None), 'Synced campaign abc')
        self.assertEqual(LH.describe('POST', '/api/campaigns/import', None), 'Imported campaigns')
        self.assertEqual(LH.describe('POST', '/api/sync', None), 'Sync Now (full Salesforce sync)')


class AuthHookTest(unittest.TestCase):
    """auth.py reports sign-ins, rejections and visits; sign-in itself unchanged."""
    def setUp(self):
        self.events = mock.Mock()
        self.app = Flask(__name__)
        with mock.patch.object(auth, 'GOOGLE_CLIENT_ID', 'test-client'):
            auth.init_app(self.app, admin_token='tok', events=self.events)

        @self.app.route('/api/ping')
        def ping():
            return {'ok': True}
        self.c = self.app.test_client()

    def test_signin_recorded(self):
        with mock.patch.object(auth, '_verify_google_token_info', return_value=('a@rapidclaims.ai', 'A')):
            r = self.c.post('/auth/session', json={'credential': 'x'})
        self.assertEqual(r.status_code, 200)
        args = self.events.record_signin.call_args[0]
        self.assertEqual(args[:2], ('a@rapidclaims.ai', 'A'))
        self.c.get('/api/ping')
        self.events.touch.assert_called_with('a@rapidclaims.ai')

    def test_rejection_recorded_with_email_tried(self):
        err = auth._rejection('only @rapidclaims.ai accounts are allowed', 'x@gmail.com')
        with mock.patch.object(auth, '_verify_google_token_info', side_effect=err):
            r = self.c.post('/auth/session', json={'credential': 'x'})
        self.assertEqual(r.status_code, 403)
        args = self.events.record_rejected.call_args[0]
        self.assertEqual(args[:2], ('x@gmail.com', 'only @rapidclaims.ai accounts are allowed'))

    def test_recorder_failure_does_not_block_signin(self):
        self.events.record_signin.side_effect = RuntimeError('disk full')
        with mock.patch.object(auth, '_verify_google_token_info', return_value=('a@rapidclaims.ai', '')):
            r = self.c.post('/auth/session', json={'credential': 'x'})
        self.assertEqual(r.status_code, 200)

    def test_gate_unchanged(self):
        self.assertEqual(self.c.get('/api/ping').status_code, 401)
        self.events.touch.assert_not_called()


if __name__ == '__main__':
    unittest.main()
