"""IP guard (7 Dec 2026): 5 wrong admin tokens within an hour from one IP blocks it
for 24 h; signed-in people are never blocked; instant Slack alert on block."""
import json
import os
import tempfile
import unittest
from unittest import mock

from flask import Flask, jsonify, session

import ip_guard as G


def _app(tmp):
    app = Flask(__name__)
    app.secret_key = 'test'
    G._fails.clear()

    def require_admin(f):
        from functools import wraps
        from flask import request

        @wraps(f)
        def d(*a, **k):
            if (request.headers.get('X-Admin-Token') or '') != 'real-token':
                return jsonify({'error': 'no'}), 403
            return f(*a, **k)
        return d

    G.init_app(app, data_dir=tmp, admin_token='real-token', require_admin=require_admin)

    @app.route('/api/sync', methods=['POST'])
    def sync():
        return jsonify({'ok': True})

    @app.route('/api/check-admin', methods=['POST'])
    def check_admin():
        return jsonify({'ok': False})

    @app.route('/auth/session', methods=['POST'])
    def auth_session():
        return jsonify({'ok': True})

    @app.route('/_as/<email>')
    def _as(email):
        session['user'] = email
        return 'ok'
    return app


ATTACKER = {'X-Forwarded-For': '191.124.248.11, 10.0.0.1', 'User-Agent': 'python-requests/2.31'}


class IpGuardTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        os.environ.pop('IP_GUARD_ALLOW', None)
        self.alerts = []
        self.p = mock.patch.object(G, '_alert', side_effect=lambda t: self.alerts.append(t))
        self.p.start()
        self.app = _app(self.tmp)
        self.c = self.app.test_client()

    def tearDown(self):
        self.p.stop()

    def _bad(self, n, headers=ATTACKER):
        return [self.c.post('/api/sync', headers={**headers, 'X-Admin-Token': f'guess{i}'}).status_code
                for i in range(n)]

    def test_blocks_on_fifth_wrong_token_and_alerts_once(self):
        codes = self._bad(4)
        self.assertEqual(codes, [200] * 4)          # gate not present in this test app: route answers
        self.assertEqual(self.c.post('/api/sync', headers={**ATTACKER, 'X-Admin-Token': 'x'}).status_code, 403)
        self.assertEqual(len(self.alerts), 1)
        self.assertIn('191.124.248.11', self.alerts[0])
        # now even a request with no token from that IP is refused
        self.assertEqual(self.c.post('/api/sync', headers=ATTACKER).status_code, 403)
        self._bad(3)
        self.assertEqual(len(self.alerts), 1)        # no repeat alert while blocked

    def test_wrong_token_in_check_admin_body_counts(self):
        for _ in range(5):
            r = self.c.post('/api/check-admin', headers=ATTACKER, json={'token': 'guess'})
        self.assertEqual(r.status_code, 403)

    def test_other_ip_and_correct_token_unaffected(self):
        self._bad(5)
        other = {'X-Forwarded-For': '8.8.8.8'}
        self.assertEqual(self.c.post('/api/sync', headers=other).status_code, 200)
        self.assertEqual(self.c.post('/api/sync', headers={**other, 'X-Admin-Token': 'real-token'}).status_code, 200)

    def test_valid_token_never_counts(self):
        for _ in range(10):
            self.c.post('/api/sync', headers={**ATTACKER, 'X-Admin-Token': 'real-token'})
        self.assertFalse(G.is_blocked('191.124.248.11'))

    def test_signed_in_person_never_blocked(self):
        self._bad(5)
        with self.c.session_transaction() as s:
            s['user'] = 'someone@rapidclaims.ai'
        self.assertEqual(self.c.post('/api/sync', headers=ATTACKER).status_code, 200)

    def test_sign_in_still_reachable_from_blocked_ip(self):
        self._bad(5)
        self.assertEqual(self.c.post('/auth/session', headers=ATTACKER).status_code, 200)
        self.assertEqual(self.c.post('/api/sync', headers=ATTACKER).status_code, 403)

    def test_local_addresses_never_counted(self):
        for _ in range(8):
            self.c.post('/api/sync', headers={'X-Admin-Token': 'guess'})   # 127.0.0.1, no XFF
        self.assertFalse(G.is_blocked('127.0.0.1'))

    def test_window_and_expiry(self):
        t0 = 1_900_000_000
        for i in range(4):
            G.record_failure('1.2.3.4', 'x', 'ua', now=t0 + i)
        self.assertFalse(G.record_failure('1.2.3.4', 'x', 'ua', now=t0 + 3700))   # first 4 fell out of the hour
        for i in range(4):
            G.record_failure('1.2.3.4', 'x', 'ua', now=t0 + 3701 + i)
        self.assertTrue(G.is_blocked('1.2.3.4', now=t0 + 3710))
        self.assertFalse(G.is_blocked('1.2.3.4', now=t0 + 3710 + 24 * 3600 + 5))  # 24 h later

    def test_block_survives_restart(self):
        self._bad(5)
        self.app2 = _app(self.tmp)                  # re-init = restart, reads ip_blocks.json
        self.assertEqual(self.app2.test_client().post('/api/sync', headers=ATTACKER).status_code, 403)

    def test_allow_list(self):
        os.environ['IP_GUARD_ALLOW'] = '191.124.248.11'
        self.assertEqual(self._bad(6)[-1], 200)
        os.environ.pop('IP_GUARD_ALLOW')

    def test_admin_list_and_unblock(self):
        self._bad(5)
        admin = {'X-Forwarded-For': '8.8.8.8', 'X-Admin-Token': 'real-token'}
        lst = self.c.get('/api/ip-guard', headers=admin).get_json()
        self.assertEqual([b['ip'] for b in lst['blocks'] if b['active']], ['191.124.248.11'])
        r = self.c.post('/api/ip-guard/unblock', headers=admin, json={'ip': '191.124.248.11'}).get_json()
        self.assertTrue(r['ok'])
        self.assertEqual(self.c.post('/api/sync', headers=ATTACKER).status_code, 200)

    def test_health(self):
        self.assertEqual(G.health(), {'ok_text': 'IP guard 0 blocked'})
        self._bad(5)
        h = G.health()
        self.assertIn('auto-blocked', h['issues'][0])
        self.assertIn('191.124.248.11', h['issues'][0])


if __name__ == '__main__':
    unittest.main()
