"""Weekly Google re-check (30 Nov 2026): a browser pass older than 7 days since
its last Google sign-in is dropped and the person must sign in again."""
import unittest
from unittest import mock

from flask import Flask

import auth

DAY = 24 * 3600


class WeeklyRecheckTest(unittest.TestCase):
    def setUp(self):
        self.events = mock.Mock()
        self.app = Flask(__name__)
        with mock.patch.object(auth, 'GOOGLE_CLIENT_ID', 'test-client'):
            auth.init_app(self.app, admin_token='tok', events=self.events)

        @self.app.route('/api/ping')
        def ping():
            return {'ok': True}

        @self.app.route('/page')
        def page():
            return 'dashboard'
        self.c = self.app.test_client()
        self.t0 = 1_800_000_000

    def _sign_in(self):
        with mock.patch.object(auth, '_verify_google_token_info', return_value=('a@rapidclaims.ai', 'A')), \
             mock.patch.object(auth.time, 'time', return_value=self.t0):
            self.assertEqual(self.c.post('/auth/session', json={'credential': 'x'}).status_code, 200)

    def _get(self, path, days_later, **kw):
        with mock.patch.object(auth.time, 'time', return_value=self.t0 + days_later * DAY):
            return self.c.get(path, **kw)

    def test_within_7_days_stays_signed_in(self):
        self._sign_in()
        self.assertEqual(self._get('/api/ping', 6.9).status_code, 200)
        self.assertEqual(self._get('/page', 6.9).get_data(as_text=True), 'dashboard')

    def test_after_7_days_must_sign_in_again(self):
        self._sign_in()
        self.assertEqual(self._get('/api/ping', 7.1).status_code, 401)
        # The pass is dropped for good, not just for one request.
        self.assertEqual(self._get('/api/ping', 7.2).status_code, 401)
        self.assertIn('Sign in', self._get('/page', 7.2).get_data(as_text=True))

    def test_daily_use_does_not_extend_the_7_days(self):
        self._sign_in()
        for d in range(1, 7):
            self.assertEqual(self._get('/api/ping', d).status_code, 200)
        self.assertEqual(self._get('/api/ping', 7.5).status_code, 401)

    def test_signing_in_again_restarts_the_clock(self):
        self._sign_in()
        self.assertEqual(self._get('/api/ping', 8).status_code, 401)
        self.t0 += 8 * DAY
        self._sign_in()
        self.assertEqual(self._get('/api/ping', 1).status_code, 200)

    def test_old_pass_without_signin_time_is_dropped(self):
        with self.c.session_transaction() as s:
            s['user'] = 'a@rapidclaims.ai'          # pass issued before this rule
        self.assertEqual(self._get('/api/ping', 0).status_code, 401)

    def test_whoami_after_expiry_is_signed_out(self):
        self._sign_in()
        self.assertIsNone(self._get('/auth/whoami', 8).get_json()['user'])

    def test_admin_token_scripts_unaffected(self):
        self.assertEqual(self._get('/api/ping', 30, headers={'X-Admin-Token': 'tok'}).status_code, 200)

    def test_expired_visit_not_counted_as_seen(self):
        self._sign_in()
        self.events.touch.reset_mock()
        self._get('/api/ping', 8)
        self.events.touch.assert_not_called()


if __name__ == '__main__':
    unittest.main()
