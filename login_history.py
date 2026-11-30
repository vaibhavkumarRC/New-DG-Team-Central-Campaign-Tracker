"""Login History tab: who uses the dashboard, visible ONLY to the owner.

Built 30 Nov 2026 on Vaibhav's field choices:
  People        email, Google name, first seen, last sign-in, last seen (IST)
  Sign-in log   email, time, IP, browser + device, "new device" flag
  Rejected      email tried, time, IP, browser + device, reason
  Admin actions every write to /api/* (what, when, who, IP, result)
  Tiles         active people today / 7d / 30d, rejected this month
No tab tracking (his call). "Last seen" = the latest signed-in request,
written at most once every 5 minutes per person.

Storage: login_history.json on the data volume (backed up with the other
files after each sync). Rows older than RETENTION_DAYS are dropped.

Access: the owner's signed-in Google session only. The owner email(s) come
from the Railway variable LOGIN_HISTORY_OWNER (comma-separated); unset means
NOBODY sees the tab (fail closed). Not the admin token, not an allow-list:
this page lists other people's IPs and devices.

Every recording function swallows its own errors: a logging problem must never
block a sign-in or a dashboard request.
"""
import json
import os
import re
import threading
import time
from datetime import datetime, timedelta, timezone

RETENTION_DAYS = 365
LAST_SEEN_EVERY = 300          # seconds between "last seen" writes per person
IST = timezone(timedelta(hours=5, minutes=30))

PATH = None
_lock = threading.Lock()
_state = None                  # loaded lazily
_last_touch = {}               # email → epoch of the last "last seen" write


def owner_emails():
    raw = os.environ.get('LOGIN_HISTORY_OWNER') or ''
    return {e.strip().lower() for e in raw.split(',') if e.strip()}


def _now():
    return datetime.now(timezone.utc)


def _iso(dt):
    return dt.strftime('%Y-%m-%dT%H:%M:%SZ')


def _empty():
    return {'people': {}, 'signins': [], 'rejected': [], 'admin_actions': []}


def _load():
    global _state
    if _state is not None:
        return _state
    try:
        with open(PATH) as f:
            data = json.load(f)
        _state = {k: data.get(k, v) for k, v in _empty().items()}
    except FileNotFoundError:
        _state = _empty()
    except Exception as e:
        # Never overwrite a file we could not read: keep it aside, start fresh.
        print(f'[login-history] could not read {PATH} ({e}); keeping it as .bad and starting empty', flush=True)
        try:
            os.replace(PATH, PATH + '.bad')
        except Exception:
            pass
        _state = _empty()
    return _state


def _prune(st):
    cut = _iso(_now() - timedelta(days=RETENTION_DAYS))
    for k in ('signins', 'rejected', 'admin_actions'):
        st[k] = [r for r in st[k] if r.get('at', '') >= cut]
    st['people'] = {e: p for e, p in st['people'].items()
                    if max(p.get('last_seen') or '', p.get('last_signin') or '') >= cut}


def _save(st):
    _prune(st)
    tmp = PATH + '.tmp'
    with open(tmp, 'w') as f:
        json.dump(st, f, separators=(',', ':'))
    os.replace(tmp, PATH)


def client_ip(request):
    """Real caller address behind Railway's proxy (first X-Forwarded-For hop)."""
    xff = (request.headers.get('X-Forwarded-For') or '').split(',')[0].strip()
    return xff or (request.remote_addr or '')


def device(user_agent):
    """'Chrome on Mac' style label from a User-Agent string. Rough by design."""
    ua = user_agent or ''
    if 'Edg/' in ua:
        browser = 'Edge'
    elif 'OPR/' in ua or 'Opera' in ua:
        browser = 'Opera'
    elif 'Firefox/' in ua or 'FxiOS' in ua:
        browser = 'Firefox'
    elif 'Chrome/' in ua or 'CriOS' in ua:
        browser = 'Chrome'
    elif 'Safari/' in ua:
        browser = 'Safari'
    elif 'curl/' in ua:
        browser = 'curl'
    elif 'python' in ua.lower():
        browser = 'Python script'
    else:
        browser = 'Other browser'
    if 'iPhone' in ua:
        os_name = 'iPhone'
    elif 'iPad' in ua:
        os_name = 'iPad'
    elif 'Android' in ua:
        os_name = 'Android'
    elif 'Windows' in ua:
        os_name = 'Windows'
    elif 'Mac OS X' in ua or 'Macintosh' in ua:
        os_name = 'Mac'
    elif 'Linux' in ua:
        os_name = 'Linux'
    else:
        os_name = ''
    return f'{browser} on {os_name}' if os_name else browser


_failures = []   # recent recorder failures: {'at': epoch, 'what': str, 'error': str}


def _safe(fn):
    def wrapper(*a, **kw):
        try:
            return fn(*a, **kw)
        except Exception as e:
            print(f'[login-history] {fn.__name__} failed: {e}', flush=True)
            _failures.append({'at': time.time(), 'what': fn.__name__, 'error': str(e)[:200]})
            del _failures[:-50]
    wrapper.__name__ = fn.__name__
    return wrapper


@_safe
def record_signin(email, name, request):
    email = (email or '').strip().lower()
    dev = device(request.headers.get('User-Agent'))
    at = _iso(_now())
    with _lock:
        st = _load()
        p = st['people'].setdefault(email, {'first_seen': at, 'devices': []})
        new_device = dev not in p.setdefault('devices', [])
        if new_device:
            p['devices'].append(dev)
        if name:
            p['name'] = name
        p['last_signin'] = at
        p['last_seen'] = at
        st['signins'].append({'at': at, 'email': email, 'ip': client_ip(request),
                              'device': dev, 'new_device': new_device})
        _save(st)
    _last_touch[email] = time.time()


@_safe
def record_rejected(email_tried, reason, request):
    with _lock:
        st = _load()
        st['rejected'].append({'at': _iso(_now()), 'email': (email_tried or '').strip().lower(),
                               'ip': client_ip(request),
                               'device': device(request.headers.get('User-Agent')),
                               'reason': str(reason)[:200]})
        _save(st)


@_safe
def touch(email):
    """'Last seen' for a signed-in request; written at most every 5 minutes."""
    email = (email or '').strip().lower()
    if not email or time.time() - _last_touch.get(email, 0) < LAST_SEEN_EVERY:
        return
    _last_touch[email] = time.time()
    at = _iso(_now())
    with _lock:
        st = _load()
        # People signed in before this tab existed appear on their first visit.
        p = st['people'].setdefault(email, {'first_seen': at, 'devices': []})
        p['last_seen'] = at
        _save(st)


# ── Admin actions ────────────────────────────────────────────────────────────
# POST routes that only READ data (chart and drill-down queries) are not changes.
_READ_ONLY_POSTS = re.compile(r'^/api/(calls-trend|emails-trend|linkedin-[a-z-]+-trend|linkedin-leads|meeting-outcomes)$')


def describe(method, path, body):
    b = body if isinstance(body, dict) else {}
    name = str(b.get('name') or b.get('new') or '').strip()[:120]
    m = re.match(r'^/api/campaigns/([^/]+)(/(sync|complete))?$', path)
    if path == '/api/sync':
        return 'Sync Now (full Salesforce sync)'
    if path == '/api/campaigns' and method == 'POST':
        return f'Added campaign {name}'.strip()
    if path == '/api/campaigns/import':
        return 'Imported campaigns'
    if path == '/api/campaigns/bulk-status':
        return f"Bulk status change to {str(b.get('status') or '')[:40]}".strip()
    if m and not m.group(2):
        return {'PUT': 'Edited campaign', 'DELETE': 'Deleted campaign'}.get(method, f'{method} campaign') + f' {m.group(1)}'
    if m and m.group(3) == 'sync':
        return f'Synced campaign {m.group(1)}'
    if m and m.group(3) == 'complete':
        return f'Marked campaign {m.group(1)} completed'
    if path == '/api/sdrs' and method == 'POST':
        return f'Added SDR {name}'.strip()
    if path.startswith('/api/sdrs/') and method == 'DELETE':
        return 'Removed SDR ' + path.split('/api/sdrs/', 1)[1][:120]
    if path == '/api/segments' and method == 'POST':
        return f'Added segment {name}'.strip()
    if path == '/api/segments/rename':
        return f"Renamed segment {str(b.get('old') or '')[:80]} → {name}"
    if path.startswith('/api/segments/') and method == 'DELETE':
        return 'Deleted segment ' + path.split('/api/segments/', 1)[1][:120]
    if path == '/api/cold-calls/refresh':
        return 'Refreshed Nooks Cold Calls'
    if path == '/api/weekly/refresh':
        return 'Refreshed Weekly Review'
    if path.startswith('/api/weekly/meeting/') and path.endswith('/summary'):
        return 'Generated a meeting summary'
    if path == '/api/history/flush':
        return 'Flushed campaign history'
    return f'{method} {path}'


@_safe
def record_admin_action(request, status, session_user, token_ok):
    """token_ok(str) -> bool tells whether a token is the real admin token."""
    method, path = request.method, request.path
    if method not in ('POST', 'PUT', 'PATCH', 'DELETE') or not path.startswith('/api/'):
        return
    if _READ_ONLY_POSTS.match(path):
        return
    body = request.get_json(silent=True)
    if path == '/api/check-admin':
        # The page re-checks the saved admin token on EVERY load in Admin View,
        # so accepted checks are noise (Vaibhav, 30 Nov 2026): record only a
        # wrong token. Never store the token itself.
        # Since 30 Nov 2026 a signed-in browser is an admin by EMAIL and asks
        # without a token on every load, so only a token-based attempt from
        # outside a browser session can be "wrong".
        tok = ((body if isinstance(body, dict) else {}).get('token') or '').strip()
        if session_user or not tok or token_ok(tok):
            return
        what = 'Admin mode check: wrong token'
    else:
        what = describe(method, path, body)
    hdr = (request.headers.get('X-Admin-Token') or '').strip()
    if session_user:
        who = session_user
    elif hdr:
        who = 'admin token' if token_ok(hdr) else 'wrong admin token'
    else:
        who = 'not signed in'
    with _lock:
        st = _load()
        st['admin_actions'].append({'at': _iso(_now()), 'what': what, 'who': who,
                                    'ip': client_ip(request), 'status': int(status)})
        _save(st)


# ── Page payload ─────────────────────────────────────────────────────────────
def payload():
    now = _now()
    with _lock:
        st = json.loads(json.dumps(_load()))   # copy under the lock
    today_ist = now.astimezone(IST).replace(hour=0, minute=0, second=0, microsecond=0)
    month_ist = today_ist.replace(day=1)
    t_today = _iso(today_ist.astimezone(timezone.utc))
    t_month = _iso(month_ist.astimezone(timezone.utc))
    people = [{'email': e, 'name': p.get('name', ''), 'first_seen': p.get('first_seen', ''),
               'last_signin': p.get('last_signin', ''), 'last_seen': p.get('last_seen', '')}
              for e, p in st['people'].items()]
    people.sort(key=lambda r: r['last_seen'] or '', reverse=True)
    seen = [p['last_seen'] for p in people if p['last_seen']]
    return {
        'tiles': {
            'active_today': sum(1 for s in seen if s >= t_today),
            'active_7d': sum(1 for s in seen if s >= _iso(now - timedelta(days=7))),
            'active_30d': sum(1 for s in seen if s >= _iso(now - timedelta(days=30))),
            'rejected_month': sum(1 for r in st['rejected'] if r['at'] >= t_month),
        },
        'people': people,
        'signins': list(reversed(st['signins']))[:1000],
        'rejected': list(reversed(st['rejected']))[:1000],
        'admin_actions': list(reversed(st['admin_actions']))[:1000],
        'counts': {k: len(st[k]) for k in ('signins', 'rejected', 'admin_actions')},
        'retention_days': RETENTION_DAYS,
    }


def health(window_h=12):
    """For health.py (Slack sync message). Returns {'ok_text': str} or
    {'issues': [...]}. Security events of the last window_h hours (rejected
    sign-ins, refused admin actions) are reported as warnings. Never raises."""
    issues = []
    try:
        if not owner_emails():
            issues.append('⚠️ Login History: LOGIN_HISTORY_OWNER not set in Railway — the tab is hidden from everyone')
        cut_epoch = time.time() - window_h * 3600
        recent_fail = [f for f in _failures if f['at'] >= cut_epoch]
        if recent_fail:
            last = recent_fail[-1]
            issues.append(f"❌ Login History: {len(recent_fail)} recording failure(s) in the last {window_h} h — last: {last['what']}: {last['error']}")
        if PATH and os.path.exists(PATH + '.bad'):
            issues.append('⚠️ Login History: an unreadable login_history.json was set aside as .bad (history restarted from empty)')
        cut = _iso(_now() - timedelta(hours=window_h))
        with _lock:
            st = _load()
            rej = [r for r in st['rejected'] if r.get('at', '') >= cut]
            refused = [a for a in st['admin_actions'] if a.get('at', '') >= cut and (
                       int(a.get('status') or 0) in (401, 403)          # not signed in / wrong token
                       or 'wrong token' in a.get('what', ''))]          # failed admin-mode check
            active_7d = sum(1 for p in st['people'].values()
                            if (p.get('last_seen') or '') >= _iso(_now() - timedelta(days=7)))
        if rej:
            who = '; '.join(f"{r.get('email') or 'unknown'} ({r.get('ip') or '?'})" for r in rej[-3:])
            issues.append(f'⚠️ Security: {len(rej)} rejected sign-in(s) in the last {window_h} h — {who}')
        if refused:
            who = '; '.join(f"{a.get('what')} by {a.get('who')} ({a.get('ip') or '?'})" for a in refused[-3:])
            issues.append(f'⚠️ Security: {len(refused)} refused admin action(s) in the last {window_h} h — {who}'[:340])
        ok_text = f'Login History {active_7d} active 7d'
    except Exception as e:
        issues.append(f'⚠️ health check (login history) crashed: {e}')
        ok_text = ''
    return {'issues': issues} if issues else {'ok_text': ok_text}


def is_owner(session):
    user = (session.get('user') or '').strip().lower()
    return bool(user) and user in owner_emails()


def init_app(app, data_dir):
    global PATH, _state
    PATH = os.path.join(data_dir, 'login_history.json')
    _state = None
    with _lock:
        st = _load()
        if not os.path.exists(PATH):
            _save(st)     # create it so the backup step finds a file
    if not owner_emails():
        print('[login-history] LOGIN_HISTORY_OWNER not set — the tab is hidden from everyone', flush=True)

    from flask import jsonify, session

    @app.route('/api/login-history/access')
    def api_login_history_access():
        return jsonify({'allowed': is_owner(session)})

    @app.route('/api/login-history')
    def api_login_history():
        if not is_owner(session):
            return jsonify({'error': 'not allowed'}), 403
        return jsonify(payload())
