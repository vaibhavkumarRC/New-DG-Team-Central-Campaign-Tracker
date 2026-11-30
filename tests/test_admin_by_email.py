"""Admin by email (30 Nov 2026): in a signed-in browser only ADMIN_EMAILS are
admins, whatever token they hold; scripts without a session keep the token."""
import json, os, sys, tempfile, unittest
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE); sys.path.insert(0, ROOT)
os.environ.setdefault('SUPABASE_SERVICE_KEY', 'x'); os.environ.pop('HISTORY_SUPABASE_URL', None); os.environ.pop('SLACK_WEBHOOK', None)
os.environ.setdefault('ADMIN_TOKEN', '  test-admin-token \n')
import app as A
import sales_pod

ADMIN_A = 'admin.one@rapidclaims.ai'
ADMIN_B = 'admin.two@rapidclaims.ai'
OTHER = 'someone@rapidclaims.ai'
JSON = {'Content-Type': 'application/json'}


class AdminByEmail(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        A.CAMPS_FILE = os.path.join(self.tmp, 'campaigns.json')
        A.SDRS_FILE = os.path.join(self.tmp, 'sdrs.json')
        with open(A.CAMPS_FILE, 'w') as f:
            json.dump([], f)
        with open(A.SDRS_FILE, 'w') as f:
            json.dump([], f)
        os.environ['ADMIN_EMAILS'] = f' {ADMIN_A.upper()} , {ADMIN_B} '
        A.app.config['TESTING'] = True
        if not A.app.secret_key:
            A.app.secret_key = 'test'
        self.c = A.app.test_client()

    def tearDown(self):
        os.environ.pop('ADMIN_EMAILS', None)

    def _as(self, email):
        with self.c.session_transaction() as s:
            s['user'] = email
            s['google_signed_in_at'] = 2_000_000_000   # far future: never "expired" in tests

    def _add_sdr(self, name, token=None):
        h = dict(JSON)
        if token:
            h['X-Admin-Token'] = token
        return self.c.post('/api/sdrs', data=json.dumps({'name': name}), headers=h)

    def test_listed_emails_are_admin_without_token(self):
        for who in (ADMIN_A.lower(), ADMIN_B):
            self._as(who)
            self.assertEqual(self._add_sdr('X ' + who).status_code, 200)
            chk = self.c.post('/api/check-admin', data='{}', headers=JSON).get_json()
            self.assertEqual(chk, {'ok': True, 'user': who})

    def test_other_signed_in_user_refused_even_with_token(self):
        self._as(OTHER)
        self.assertEqual(self._add_sdr('Y', token='test-admin-token').status_code, 403)
        chk = self.c.post('/api/check-admin', data=json.dumps({'token': 'test-admin-token'}), headers=JSON).get_json()
        self.assertFalse(chk['ok'])

    def test_scripts_without_session_keep_token(self):
        self.assertEqual(self._add_sdr('Z', token='test-admin-token').status_code, 200)
        self.assertEqual(self._add_sdr('Z2').status_code, 403)

    def test_unset_admin_emails_fails_closed_for_browsers(self):
        os.environ['ADMIN_EMAILS'] = ''
        self._as(ADMIN_A)
        self.assertEqual(self._add_sdr('W').status_code, 403)
        self.assertFalse(self.c.post('/api/check-admin', data='{}', headers=JSON).get_json()['ok'])

    def test_admin_does_not_open_sales_pod(self):
        self._as(ADMIN_B)                                    # admin, not a Sales POD viewer
        r = self.c.get('/api/sales-pod/access', headers={'X-Admin-Token': 'test-admin-token'})
        self.assertFalse(r.get_json()['allowed'])

    def test_health_line(self):
        import health
        ok, lines = health.build(cache={}, backup_status={'local': {}, 'github': {}},
                                 probe=lambda u, k, timeout=10: None, admin_emails=A.admin_emails)
        self.assertFalse(any('ADMIN_EMAILS' in l for l in lines))
        os.environ['ADMIN_EMAILS'] = ''
        ok, lines = health.build(cache={}, backup_status={'local': {}, 'github': {}},
                                 probe=lambda u, k, timeout=10: None, admin_emails=A.admin_emails)
        self.assertTrue(any('ADMIN_EMAILS not set' in l for l in lines))


if __name__ == '__main__':
    unittest.main()
