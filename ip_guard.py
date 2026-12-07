"""IP guard: auto-block an address that keeps guessing the admin token.

Added 7 Dec 2026 on Vaibhav's word, after a script from one VPN address made
27 wrong admin-token attempts on 6 Dec (all refused by the sign-in gate).

Rule: a request WITHOUT a signed-in session that carries a wrong admin token
(X-Admin-Token header, or the token in a /api/check-admin body) counts as one
failure for its IP. FAIL_LIMIT failures within WINDOW seconds blocks that IP
for BLOCK_SECONDS: every later session-less request from it gets 403 before
anything else runs. An instant Slack alert goes to SLACK_WEBHOOK_URL when an IP
is blocked (the twice-daily sync message also lists it).

Never blocks a signed-in person: a request with a valid Google session passes
even from a blocked IP (a session proves an @rapidclaims.ai account, so a
teammate behind a shared office IP is never locked out), and the sign-in page
and /auth/* stay reachable so such a teammate can still sign in. Local
addresses and those in the Railway variable IP_GUARD_ALLOW (comma-separated)
are never counted.

Blocks survive restarts (ip_blocks.json on the data volume). An admin can list
them (GET /api/ip-guard) and lift one (POST /api/ip-guard/unblock {"ip": ...}).
Nothing here ever raises into a request.
"""
import json
import os
import threading
import time
import urllib.request

FAIL_LIMIT = 5
WINDOW = 3600               # seconds
BLOCK_SECONDS = 24 * 3600

PATH = None
_lock = threading.Lock()
_fails = {}                 # ip -> [epoch, ...] within WINDOW
_blocks = None              # ip -> {"until", "since", "count", "last", "ua"}
_deps = {}


def client_ip(request):
    xff = (request.headers.get('X-Forwarded-For') or '').split(',')[0].strip()
    return xff or (request.remote_addr or '')


LOCAL = {'127.0.0.1', '::1', 'localhost'}   # local dev and tests are never counted
# Always reachable, even from a blocked IP: the sign-in page and the Google
# sign-in call (Google verifies every attempt, and the weekly re-check means a
# teammate behind a blocked shared IP must still be able to sign in).
OPEN_PATHS = ('/auth/', '/static/')


def _allow_list():
    raw = os.environ.get('IP_GUARD_ALLOW') or ''
    return {x.strip() for x in raw.split(',') if x.strip()} | LOCAL


def _load():
    global _blocks
    if _blocks is not None:
        return _blocks
    try:
        with open(PATH) as f:
            _blocks = json.load(f) or {}
    except Exception:
        _blocks = {}
    return _blocks


def _save():
    try:
        tmp = PATH + '.tmp'
        with open(tmp, 'w') as f:
            json.dump(_blocks, f)
        os.replace(tmp, PATH)
    except Exception as e:
        print(f'[ip-guard] could not save blocks: {e}', flush=True)


def is_blocked(ip, now=None):
    now = now or time.time()
    with _lock:
        b = _load().get(ip)
        if b and b.get('until', 0) > now:
            return True
        if b:                                   # expired: forget it
            _blocks.pop(ip, None)
            _save()
    return False


def _alert(text):
    url = (os.environ.get('SLACK_WEBHOOK_URL') or '').strip()
    if not url:
        return
    def send():
        try:
            req = urllib.request.Request(url, data=json.dumps({'text': text}).encode(),
                                         headers={'Content-Type': 'application/json'})
            urllib.request.urlopen(req, timeout=10).read()
        except Exception as e:
            print(f'[ip-guard] Slack alert failed: {e}', flush=True)
    threading.Thread(target=send, daemon=True).start()


def record_failure(ip, what, ua, now=None):
    """Count one wrong-token attempt; block the IP when it reaches the limit.
    Returns True if the IP is (now) blocked."""
    if not ip or ip in _allow_list():
        return False
    now = now or time.time()
    with _lock:
        recent = [t for t in _fails.get(ip, []) if now - t < WINDOW] + [now]
        _fails[ip] = recent
        if len(recent) < FAIL_LIMIT:
            return False
        blocks = _load()
        if blocks.get(ip, {}).get('until', 0) > now:
            return True
        blocks[ip] = {'until': now + BLOCK_SECONDS, 'since': now, 'count': len(recent),
                      'last': what[:120], 'ua': (ua or '')[:80]}
        _save()
        _fails.pop(ip, None)
    ist = time.strftime('%d %b %H:%M', time.gmtime(now + 19800))
    _alert(f"🚨 *DG dashboard: blocked IP {ip} for 24 h* ({ist} IST)\n"
           f"• {len(recent)} wrong admin-token attempts within 1 hour, none got in\n"
           f"• last attempt: {what[:120]}\n• client: {(ua or 'unknown')[:80]}\n"
           f"Copy this message to Claude.")
    print(f'[ip-guard] BLOCKED {ip} after {len(recent)} wrong admin tokens', flush=True)
    return True


def health(window_h=12, now=None):
    """For health.py: blocks placed in the last window_h hours are a Security
    warning; otherwise an ok text with the active block count."""
    now = now or time.time()
    try:
        with _lock:
            blocks = dict(_load())
        active = {ip: b for ip, b in blocks.items() if b.get('until', 0) > now}
        fresh = {ip: b for ip, b in active.items() if now - b.get('since', 0) <= window_h * 3600}
        if fresh:
            who = '; '.join(f"{ip} ({b.get('count')} wrong tokens, last: {b.get('last')})" for ip, b in list(fresh.items())[:3])
            return {'issues': [f'⚠️ Security: {len(fresh)} IP(s) auto-blocked in the last {window_h} h — {who}'[:340]]}
        return {'ok_text': f'IP guard {len(active)} blocked'}
    except Exception as e:
        return {'issues': [f'⚠️ health check (ip guard) crashed: {e}']}


def init_app(app, data_dir, admin_token, require_admin):
    global PATH, _blocks
    PATH = os.path.join(data_dir, 'ip_blocks.json')
    _blocks = None
    _deps['admin_token'] = admin_token

    from flask import jsonify, request, session

    def _wrong_token_attempt():
        """What this session-less request tried, if it carried a wrong token."""
        tok = _deps.get('admin_token')
        hdr = (request.headers.get('X-Admin-Token') or '').strip()
        if hdr and hdr != tok:
            return f'{request.method} {request.path}'
        if request.path == '/api/check-admin' and request.method == 'POST':
            body = request.get_json(silent=True)
            t = ((body if isinstance(body, dict) else {}).get('token') or '').strip()
            if t and t != tok:
                return 'admin mode check with a wrong token'
        return None

    @app.before_request
    def _ip_guard():
        try:
            if session.get('user'):
                return None                      # signed-in people are never blocked
            p = request.path
            if p == '/' or p == '/favicon.ico' or p.startswith(OPEN_PATHS):
                return None                      # sign-in must always be possible
            ip = client_ip(request)
            if is_blocked(ip):
                return jsonify({'error': 'blocked'}), 403
            what = _wrong_token_attempt()
            if what and record_failure(ip, what, request.headers.get('User-Agent')):
                return jsonify({'error': 'blocked'}), 403
        except Exception as e:
            print(f'[ip-guard] check failed (request allowed through to the gate): {e}', flush=True)
        return None

    @app.route('/api/ip-guard')
    @require_admin
    def api_ip_guard():
        now = time.time()
        with _lock:
            blocks = dict(_load())
        return jsonify({'blocks': [{'ip': ip, **b, 'active': b.get('until', 0) > now}
                                   for ip, b in blocks.items()],
                        'fail_limit': FAIL_LIMIT, 'window_s': WINDOW, 'block_s': BLOCK_SECONDS})

    @app.route('/api/ip-guard/unblock', methods=['POST'])
    @require_admin
    def api_ip_guard_unblock():
        ip = ((request.get_json(silent=True) or {}).get('ip') or '').strip()
        with _lock:
            gone = _load().pop(ip, None)
            _fails.pop(ip, None)
            _save()
        return jsonify({'ok': bool(gone), 'ip': ip})
