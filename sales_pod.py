"""Sales POD Dashboard tab — restricted to an email allow-list.

Replaces the old public Vercel site (sales-pod-dashboard.vercel.app, switched
off 30 Nov 2026). Built step by step on Vaibhav's instruction; every data point
uses the Salesforce field he chose for it (30 Nov 2026).

PODs = the Account field Territory_2027__c ("2027 Territory"): W1–W6, E1–E6,
VP-Ted, VP-Lisa, Abhishek, Out. Anything whose account has no 2027 Territory
(or a lead with no Account Lookup at all) is the extra code 'none', shown as
"Not in 2027 map" so nothing silently disappears. 'all' = every 2027 territory
(the map only, not 'none').

Access: only the emails in sales_pod_access.json (on the data volume) see the
tab or get data. Default list = Vaibhav only. Every /api/sales-pod/* data route
re-checks on the server; hiding the tab button is cosmetic. A valid
X-Admin-Token is accepted only without a browser session (headless scripts).

Sections and his rules:
  Accounts   charts Revenue_Bucket__c, Organization_Type__c, Account_Tier__c,
             Sub_Type__c, Speciality_Type__c, Current_EHR_System__c, State__c.
             Table: account, 2027 Territory, Book_Owner_2027__c, Owner.Name,
             those fields, Open deal = an Opportunity in stage S1–S5 (NOT
             Nurture; Salesforce marks Closed Lost as IsClosed=false, so
             IsClosed is never used).
  Leads      every Lead except Status 'Reject Lead'; territory via
             Account_Lookup__r. Has phone = (Phone or MobilePhone) and not
             DoNotCall · Has email = Email · Has LinkedIn = LinkedInProfileURL__c
             · no touch 60+ days / never touched by Last_Touch_Date__c. Charts
             Management_Level__c, Job_Function__c, Status. No lead table.
  Meetings   leads with Meeting_Generated_on__c in the period, territory via
             Account_Lookup__r, split by Meeting_Source__c: Cold = Cold Outreach,
             Conference = Conference List + Events, Inbound, Unknown = anything
             else. Booked · Done (Meeting Done… or lead S1 Converted, DG's rule)
             · No-show · Upcoming (Meeting_Scheduled_on__c today or later, IST)
             · Cancelled · SQL = Meeting_Status__c 'Meeting Done-SQL'.
  Pipeline   S1 = Opportunities CREATED in the period (IST date) on the
             territory's accounts, with SUM(Amount). Source split = the Meeting
             Source of the opp's main converted lead (ConvertedOpportunityId);
             deals with no converted lead count as Unknown.
  Activity   Tasks created in the period (IST) on Leads in the territory + on
             Contacts whose Account is in it. Calls/connects/LinkedIn = DG's
             definitions.py rules; Emails sent = SENT events of Instantly,
             Outreach ([Email] [Out]) and Smartlead only.
"""
import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone

_deps = {}
ACCESS_PATH = None
DEFAULT_VIEWERS = ['vaibhavkumar@rapidclaims.ai']

# 2027 territory map (27 Nov 2026 build). Names only; reps are still draft.
TERRITORIES = [
    ('W1', 'West', 'Southern California, Nevada & Hawaii'),
    ('W2', 'West', 'Northern California & Northwest'),
    ('W3', 'West', 'Mountain & Plains'),
    ('W4', 'West', 'Texas, Oklahoma & New Mexico'),
    ('W5', 'West', 'Tennessee & Illinois'),
    ('W6', 'West', 'Deep South'),
    ('VP-Ted', 'West', 'VP named list, Ted ($10B+ systems)'),
    ('E1', 'East', 'New England & Upstate New York'),
    ('E2', 'East', 'NYC Metro, New Jersey, Delaware & Maryland'),
    ('E3', 'East', 'Pennsylvania, Virginia, West Virginia & DC'),
    ('E4', 'East', 'Great Lakes'),
    ('E5', 'East', 'Ohio Valley & North Carolina'),
    ('E6', 'East', 'Florida, South Carolina & Puerto Rico'),
    ('VP-Lisa', 'East', 'VP named list, Lisa ($10B+ systems)'),
    ('Abhishek', 'National', "Abhishek's named mid-market list"),
    ('Out', 'Out', 'Out of both books (federal, non-providers)'),
    ('none', 'None', 'Not in 2027 map (no 2027 Territory on the account)'),
]
TERRITORY_CODES = [t[0] for t in TERRITORIES]
MAP_CODES = [c for c in TERRITORY_CODES if c != 'none']

_CACHE_TTL = 900   # 15 min
_lock = threading.Lock()
_cache = {}        # name → (payload, fetched_epoch)

IST = timezone(timedelta(hours=5, minutes=30))


class BadRequest(ValueError):
    """A caller mistake (bad territory/date) → HTTP 400. Only this class maps to
    400: a JSONDecodeError from a broken Salesforce reply is also a ValueError
    and must surface as 502, not as the caller's fault."""


def _tcode(v):
    return v if v else 'none'


def _cached(name, force, build):
    with _lock:
        hit = _cache.get(name)
        if hit and not force and time.time() - hit[1] < _CACHE_TTL:
            return hit[0]
    val = build()
    now = time.time()
    with _lock:
        for k in [k for k, v in _cache.items() if now - v[1] > _CACHE_TTL]:
            del _cache[k]   # per-period activity entries would otherwise pile up
        _cache[name] = (val, now)
    return val


def _fetched_at(name):
    hit = _cache.get(name)
    return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(hit[1])) if hit else ''


def _records(res, what):
    if not res or 'records' not in res:
        raise RuntimeError(f'Salesforce query failed ({what})')
    return res['records']


def _in_territory(code, territory):
    if territory == 'all':
        return code in MAP_CODES
    return code == territory


# ── Access ───────────────────────────────────────────────────────────────────
def _env_viewers():
    """Railway variable SALES_POD_VIEWERS (comma-separated) — added 30 Nov 2026
    so viewers can be granted without a code change (on Vaibhav's word)."""
    raw = os.environ.get('SALES_POD_VIEWERS') or ''
    return [e.strip().lower() for e in raw.split(',') if e.strip()]


def _viewers():
    """Default viewer + SALES_POD_VIEWERS + sales_pod_access.json (if any)."""
    base = list(DEFAULT_VIEWERS) + _env_viewers()
    try:
        with open(ACCESS_PATH) as f:
            data = json.load(f)
        emails = [str(e).strip().lower() for e in data.get('viewers', []) if str(e).strip()]
        return sorted(set(emails + base))
    except FileNotFoundError:
        return sorted(set(base))
    except Exception as e:
        # A damaged file must not open the tab to everyone: fall back to the
        # default + the Railway variable, never to "allow all".
        print(f'[sales-pod] access file unreadable ({e}); using default viewers')
        return sorted(set(base))


def is_allowed(session, request):
    """Signed-in browser → the viewer list only (being an admin or holding the
    admin token does NOT open this tab, 30 Nov 2026). No session (scripts,
    health checks) → the admin token."""
    user = (session.get('user') or '').strip().lower()
    if user:
        return user in _viewers()
    token = (request.headers.get('X-Admin-Token') or '').strip()
    admin = _deps.get('admin_token')
    return bool(admin and token and token == admin)


# ── Territory chips ──────────────────────────────────────────────────────────
def territory_counts(force=False):
    def build():
        res = _deps['soql']('SELECT Territory_2027__c t, COUNT(Id) c FROM Account '
                            'GROUP BY Territory_2027__c', paginate=False)
        counts = {r.get('t'): int(r.get('c') or 0) for r in _records(res, 'territories')}
        rows = [{'code': c, 'side': s, 'name': n,
                 'accounts': counts.get(None if c == 'none' else c, 0)}
                for c, s, n in TERRITORIES]
        return {
            'field': 'Account.Territory_2027__c',
            'territories': rows,
            'in_map': sum(r['accounts'] for r in rows if r['code'] != 'none'),
            'blank': counts.get(None, 0),
            # A value Salesforce has that this list does not know (a new
            # picklist value) is reported, never silently dropped.
            'unknown_values': {k: v for k, v in counts.items()
                               if k is not None and k not in MAP_CODES},
        }
    p = dict(_cached('territories', force, build))
    p['fetched_at'] = _fetched_at('territories')
    return p


# ── Accounts ─────────────────────────────────────────────────────────────────
ACCOUNT_FIELDS = [   # (key, Salesforce field, label)
    ('revenue',   'Revenue_Bucket__c',      'Revenue bucket'),
    ('org_type',  'Organization_Type__c',   'Org type'),
    ('tier',      'Account_Tier__c',        'Account tier'),
    ('sub_type',  'Sub_Type__c',            'Sub type'),
    ('specialty', 'Speciality_Type__c',     'Specialty'),
    ('ehr',       'Current_EHR_System__c',  'EHR system'),
    ('state',     'State__c',               'State'),
]
OPEN_DEAL_STAGE_SOQL = "StageName LIKE 'S_ -%'"   # S1 - … through S5 - …
ROW_KEYS = ['name', 'territory', 'book_owner', 'sf_owner'] + [k for k, _, _ in ACCOUNT_FIELDS] + ['open_stage']


def _revenue_key(v):
    """Order revenue buckets small → large ('Less than $10M', '$10-50M', …)."""
    import re
    if not v:
        return 1e18
    if v.lower().startswith('less'):
        return 0
    m = re.search(r'\$?\s*([\d.]+)\s*([MB])?', v)
    if not m:
        return 1e17
    n = float(m.group(1))
    unit = m.group(2) or ('B' if 'B' in v.split('-')[0] else 'M')
    return n * (1000 if unit == 'B' else 1)


def _open_stages(force=False):
    def build():
        best = {}   # account → most advanced S1–S5 stage
        res = _deps['soql'](f'SELECT AccountId, StageName FROM Opportunity WHERE {OPEN_DEAL_STAGE_SOQL}')
        for o in _records(res, 'open opportunities'):
            a, st = o.get('AccountId'), o.get('StageName') or ''
            if a and st > best.get(a, ''):
                best[a] = st
        return best
    return _cached('open_stages', force, build)


def load_accounts(scope, force=False):
    """scope 'map' = accounts with a 2027 Territory (~8.8k); 'none' = the rest
    (~35k, loaded only when the Not-in-map chip is opened)."""
    def build():
        fields = ', '.join(f for _, f, _ in ACCOUNT_FIELDS)
        where = 'Territory_2027__c != null' if scope == 'map' else 'Territory_2027__c = null'
        res = _deps['soql'](f'SELECT Id, Name, Territory_2027__c, Book_Owner_2027__c, Owner.Name, '
                            f'{fields} FROM Account WHERE {where}')
        best = _open_stages(force)
        rows = []
        for r in _records(res, 'accounts'):
            row = {'id': r['Id'], 'name': r.get('Name') or '',
                   'territory': _tcode(r.get('Territory_2027__c')),
                   'book_owner': r.get('Book_Owner_2027__c') or '',
                   'sf_owner': (r.get('Owner') or {}).get('Name') or '',
                   'open_stage': best.get(r['Id'], '')}
            for key, f, _ in ACCOUNT_FIELDS:
                row[key] = r.get(f) or ''
            rows.append(row)
        rows.sort(key=lambda x: x['name'].lower())
        return rows
    return _cached(f'accounts_{scope}', force, build)


def _account_rows(territory, force=False):
    rows = load_accounts('none' if territory == 'none' else 'map', force)
    if territory in ('all', 'none'):
        return rows
    return [r for r in rows if r['territory'] == territory]


def accounts_payload(territory, force=False):
    rows = _account_rows(territory, force)
    breakdowns = []
    for key, f, label in ACCOUNT_FIELDS:
        counts = {}
        for r in rows:
            counts[r[key]] = counts.get(r[key], 0) + 1
        items = [[k or '__unknown__', n] for k, n in counts.items()]
        if key == 'revenue':
            items.sort(key=lambda x: _revenue_key(None if x[0] == '__unknown__' else x[0]))
        elif key == 'tier':
            items.sort(key=lambda x: (x[0] == '__unknown__', x[0]))
        else:
            items.sort(key=lambda x: (x[0] == '__unknown__', -x[1], x[0]))
        breakdowns.append({'key': key, 'field': f, 'label': label,
                           'filled': len(rows) - counts.get('', 0), 'items': items})
    return {
        'territory': territory,
        'total': len(rows),
        'open_deal_accounts': sum(1 for r in rows if r['open_stage']),
        'breakdowns': breakdowns,
        'fetched_at': _fetched_at('accounts_none' if territory == 'none' else 'accounts_map'),
    }


def account_rows_page(territory, q='', offset=0, limit=100):
    """Server-side search + paging (Not-in-map alone is ~35k accounts)."""
    rows = _account_rows(territory)
    t = (q or '').strip().lower()
    if t:
        rows = [r for r in rows if any(t in (r.get(k) or '').lower() for k in ROW_KEYS)]
    offset = max(0, offset)
    limit = max(1, min(limit, 500))
    return {'total': len(rows), 'offset': offset,
            'rows': [{k: r.get(k, '') for k in ROW_KEYS} for r in rows[offset:offset + limit]]}


# ── Leads + contact coverage ─────────────────────────────────────────────────
LEAD_T = 'Account_Lookup__r.Territory_2027__c'
LEAD_BASE = "Status != 'Reject Lead'"
LEAD_TILES = [   # (key, label, extra WHERE)
    ('total',    'Leads',                          None),
    ('phone',    'Has phone (dialable, not DNC)',  '(Phone != null OR MobilePhone != null) AND DoNotCall = false'),
    ('email',    'Has email',                      'Email != null'),
    ('linkedin', 'Has LinkedIn',                   'LinkedInProfileURL__c != null'),
    ('stale60',  'No touch in 60+ days',           'Last_Touch_Date__c < LAST_N_DAYS:60'),
    ('never',    'Never touched',                  'Last_Touch_Date__c = null'),
]
LEAD_CHARTS = [  # (key, Salesforce field, label)
    ('mgmt',     'Management_Level__c', 'Management level'),
    ('function', 'Job_Function__c',     'Job function'),
    ('status',   'Status',              'Lead status'),
]


def load_lead_stats(force=False):
    """{territory code: {'tiles': {key: n}, 'charts': {key: {value: n}}}} from
    grouped SOQL counts (no lead rows are pulled). Leads with no Account
    Lookup, or whose account has no 2027 Territory, land in 'none'."""
    def build():
        from concurrent.futures import ThreadPoolExecutor
        soql = _deps['soql']
        jobs = {}
        for key, _, extra in LEAD_TILES:
            where = LEAD_BASE + (f' AND {extra}' if extra else '')
            jobs[('tile', key)] = f'SELECT {LEAD_T} t, COUNT(Id) c FROM Lead WHERE {where} GROUP BY {LEAD_T}'
        for key, f, _ in LEAD_CHARTS:
            jobs[('chart', key)] = (f'SELECT {LEAD_T} t, {f} v, COUNT(Id) c FROM Lead '
                                    f'WHERE {LEAD_BASE} GROUP BY {LEAD_T}, {f}')
        with ThreadPoolExecutor(max_workers=4) as ex:
            futs = {k: ex.submit(soql, q, paginate=False) for k, q in jobs.items()}
            results = {k: f.result() for k, f in futs.items()}
        data = {}
        def slot(t):
            return data.setdefault(_tcode(t), {'tiles': {k: 0 for k, _, _ in LEAD_TILES},
                                               'charts': {k: {} for k, _, _ in LEAD_CHARTS}})
        for (kind, key), res in results.items():
            for r in _records(res, f'leads {key}'):
                t, n = r.get('t'), int(r.get('c') or 0)
                if kind == 'tile':
                    s = slot(t)['tiles']
                    s[key] = s[key] + n
                else:
                    v = r.get('v') or ''
                    ch = slot(t)['charts'][key]
                    ch[v] = ch.get(v, 0) + n
        return data
    return _cached('leads', force, build)


def leads_payload(territory, force=False):
    data = load_lead_stats(force)
    picked = [v for t, v in data.items() if _in_territory(t, territory)]
    tiles = {k: sum(p['tiles'][k] for p in picked) for k, _, _ in LEAD_TILES}
    charts = []
    for key, f, label in LEAD_CHARTS:
        merged = {}
        for p in picked:
            for v, n in p['charts'][key].items():
                merged[v] = merged.get(v, 0) + n
        items = sorted(([v or '__unknown__', n] for v, n in merged.items()),
                       key=lambda x: (x[0] == '__unknown__', -x[1], x[0]))
        charts.append({'key': key, 'field': f, 'label': label,
                       'filled': tiles['total'] - merged.get('', 0), 'items': items})
    return {
        'territory': territory,
        'tiles': [{'key': k, 'label': lbl, 'n': tiles[k]} for k, lbl, _ in LEAD_TILES],
        'charts': charts,
        'fetched_at': _fetched_at('leads'),
    }


# ── Meetings + pipeline ──────────────────────────────────────────────────────
SOURCE_BUCKETS = ['Cold', 'Conference', 'Inbound', 'Unknown']


def source_bucket(meeting_source):
    s = (meeting_source or '').strip()
    if s == 'Cold Outreach':
        return 'Cold'
    if s in ('Conference List', 'Events'):
        return 'Conference'
    if s == 'Inbound':
        return 'Inbound'
    return 'Unknown'


def _ist_date(dt):
    """Salesforce UTC datetime string → IST calendar date 'YYYY-MM-DD'."""
    if not dt:
        return ''
    try:
        d = datetime.strptime(dt[:19], '%Y-%m-%dT%H:%M:%S').replace(tzinfo=timezone.utc)
        return d.astimezone(IST).strftime('%Y-%m-%d')
    except Exception:
        return dt[:10]


def is_done(meeting_status, lead_status):
    return (meeting_status or '').startswith('Meeting Done') or lead_status == 'S1 Converted'


def load_meetings(force=False):
    def build():
        norm = _deps.get('norm_sdr') or (lambda x: x)
        res = _deps['soql'](
            'SELECT Id, FirstName, LastName, Title, Company, Status, Meeting_Status__c, '
            'Meeting_Generated_on__c, Meeting_Scheduled_on__c, Meeting_Generated_by__c, '
            'Meeting_Source__c, Seller_Name__c, Account_Lookup__r.Name, '
            'Account_Lookup__r.Territory_2027__c '
            'FROM Lead WHERE Meeting_Generated_on__c != null')
        rows = []
        for r in _records(res, 'meetings'):
            acc = r.get('Account_Lookup__r') or {}
            rows.append({
                'id': r['Id'],
                'name': f"{r.get('FirstName') or ''} {r.get('LastName') or ''}".strip(),
                'title': r.get('Title') or '',
                'company': acc.get('Name') or r.get('Company') or '',
                'territory': _tcode(acc.get('Territory_2027__c')),
                'source_raw': r.get('Meeting_Source__c') or '',
                'source': source_bucket(r.get('Meeting_Source__c')),
                'booked_by': norm(r.get('Meeting_Generated_by__c') or '') or '',
                'seller': r.get('Seller_Name__c') or '',
                'booked_on': (r.get('Meeting_Generated_on__c') or '')[:10],
                'meeting_on': _ist_date(r.get('Meeting_Scheduled_on__c')),
                'status': r.get('Meeting_Status__c') or '',
                'lead_status': r.get('Status') or '',
            })
        rows.sort(key=lambda x: x['booked_on'], reverse=True)
        return rows
    return _cached('meetings', force, build)


def load_opps(force=False):
    def build():
        soql = _deps['soql']
        opps = _records(soql('SELECT Id, Name, StageName, Amount, CreatedDate, AccountId, '
                             'Account.Territory_2027__c FROM Opportunity'), 'opportunities')
        main = _records(soql('SELECT ConvertedOpportunityId, Meeting_Source__c FROM Lead '
                             'WHERE IsConverted = true AND ConvertedOpportunityId != null'),
                        'converted leads')
        src = {m['ConvertedOpportunityId']: m.get('Meeting_Source__c') for m in main}
        rows = []
        for o in opps:
            rows.append({
                'id': o['Id'], 'name': o.get('Name') or '', 'stage': o.get('StageName') or '',
                'amount': o.get('Amount'),
                'created_on': _ist_date(o.get('CreatedDate')),
                'territory': _tcode((o.get('Account') or {}).get('Territory_2027__c')),
                # No converted lead (deal created from the Account) → Unknown.
                'source': source_bucket(src.get(o['Id'])) if o['Id'] in src else 'Unknown',
            })
        return rows
    return _cached('opps', force, build)


def _split():
    return {b: 0 for b in SOURCE_BUCKETS}


def meetings_payload(territory, frm, to, force=False):
    today = datetime.now(IST).strftime('%Y-%m-%d')
    in_period = lambda d: bool(d) and (not frm or d >= frm) and (not to or d <= to)
    mts = [m for m in load_meetings(force)
           if _in_territory(m['territory'], territory) and in_period(m['booked_on'])]
    tiles = [
        ('booked',    'Booked',     lambda m: True),
        ('done',      'Done',       lambda m: is_done(m['status'], m['lead_status'])),
        ('noshow',    'No-show',    lambda m: m['status'] == 'Meeting No Show'),
        ('upcoming',  'Upcoming',   lambda m: (m['meeting_on'] or '') >= today),
        ('cancelled', 'Cancelled',  lambda m: m['status'] == 'Meeting Cancelled/Declined'),
        ('sql',       'SQL',        lambda m: m['status'] == 'Meeting Done-SQL'),
    ]
    out = []
    for key, label, pred in tiles:
        split = _split()
        for m in mts:
            if pred(m):
                split[m['source']] += 1
        out.append({'key': key, 'label': label, 'n': sum(split.values()), 'split': split})
    opps = [o for o in load_opps(force)
            if _in_territory(o['territory'], territory) and in_period(o['created_on'])]
    s1_split, amt = _split(), 0.0
    for o in opps:
        s1_split[o['source']] += 1
        amt += float(o['amount'] or 0)
    out.append({'key': 's1', 'label': 'S1 (opportunities created)', 'n': len(opps),
                'split': s1_split, 'amount': amt,
                'no_amount': sum(1 for o in opps if o['amount'] in (None, ''))})
    return {
        'territory': territory, 'from': frm, 'to': to, 'today_ist': today,
        'tiles': out,
        'rows': mts,
        'fetched_at': _fetched_at('meetings'),
    }


# ── Activity (Step 5, his choices 30 Nov 2026) ───────────────────────────────
# Tasks created in the period (IST dates) on Leads whose Account Lookup is in
# the territory, PLUS tasks on Contacts whose Account is in the territory
# (converted people). Calls / connects / LinkedIn use DG's own definitions.py
# rules so the numbers line up with the main Dashboard. Emails sent = SENT
# events only from every tool (Instantly + Outreach + Smartlead); DG's own
# email tile matches any 'Outreach' subject, so it also counts opens/clicks.
def _activity_metrics():
    import definitions as D
    return [   # (key, label, Task WHERE)
        ('calls',    'Calls',                       f'({D.CALL_SUBJ})'),
        ('connects', 'Connects',                    f'({D.CALL_SUBJ}) AND CallDisposition IN ({D.CONNECT_DISPOSITIONS})'),
        ('emails',   'Emails sent',                 "(Subject LIKE '%Instantly - EMAIL_SENT%' OR Subject LIKE '[Outreach] [Email] [Out]%' "
                                                    "OR Subject LIKE '%Smartlead Email Sent%' OR Subject LIKE '%Smartlead - EMAIL_SENT%')"),
        ('li_sent',  'LinkedIn requests sent',      f'({D.LI_SENT_SUBJ})'),
        ('li_acc',   'LinkedIn requests accepted',  f'({D.LI_ACC_SUBJ})'),
        ('li_msg',   'LinkedIn messages sent',      f'({D.LI_MSG_SUBJ})'),
        ('li_reply', 'LinkedIn replies',            f'({D.LI_REPLY_SUBJ})'),
    ]


def _territory_clause(field, territory):
    if territory == 'all':
        return f'{field} != null'
    if territory == 'none':
        return f'{field} = null'
    if territory not in MAP_CODES:
        raise BadRequest('unknown territory')
    return f"{field} = '{territory}'"   # value checked against the fixed list above


def activity_payload(territory, frm, to, force=False):
    if not (frm and to):
        raise BadRequest('activity needs a from and a to date')
    def build():
        from concurrent.futures import ThreadPoolExecutor
        soql = _deps['soql']
        when = f'CreatedDate >= {frm}T00:00:00+05:30 AND CreatedDate <= {to}T23:59:59+05:30'
        lead_in = f"WhoId IN (SELECT Id FROM Lead WHERE {_territory_clause('Account_Lookup__r.Territory_2027__c', territory)})"
        cont_in = f"WhoId IN (SELECT Id FROM Contact WHERE {_territory_clause('Account.Territory_2027__c', territory)})"
        jobs = {}
        for key, _, where in _activity_metrics():
            for who, semi in (('lead', lead_in), ('contact', cont_in)):
                jobs[(key, who)] = f'SELECT COUNT(Id) c FROM Task WHERE {when} AND {where} AND {semi}'
        with ThreadPoolExecutor(max_workers=6) as ex:
            futs = {k: ex.submit(soql, q, paginate=False) for k, q in jobs.items()}
            res = {k: f.result() for k, f in futs.items()}
        tiles = []
        for key, label, _ in _activity_metrics():
            n = {who: int((_records(res[(key, who)], f'activity {key}')[0] or {}).get('c') or 0)
                 for who in ('lead', 'contact')}
            tiles.append({'key': key, 'label': label, 'n': n['lead'] + n['contact'],
                          'on_leads': n['lead'], 'on_contacts': n['contact']})
        return tiles
    tiles = _cached(f'activity|{territory}|{frm}|{to}', force, build)
    return {'territory': territory, 'from': frm, 'to': to, 'tiles': tiles,
            'fetched_at': _fetched_at(f'activity|{territory}|{frm}|{to}')}


# ── Health (Slack sync message) ──────────────────────────────────────────────
_errors = []   # recent route failures: {'at': epoch, 'path': str, 'error': str}


def _record_error(path, err):
    with _lock:
        _errors.append({'at': time.time(), 'path': path, 'error': str(err)[:200]})
        del _errors[:-50]


def health(window_h=12):
    """For health.py: one live Salesforce query plus what went wrong recently.
    Returns {'ok_text': str} or {'issues': [str, ...]}. Never raises."""
    issues = []
    try:
        t = territory_counts(force=True)
        if t['in_map'] == 0:
            issues.append('❌ Sales POD tab: no Salesforce account has a 2027 Territory — every territory will show 0')
        if t['unknown_values']:
            vals = ', '.join(f'{k} ({v})' for k, v in t['unknown_values'].items())
            issues.append(f'⚠️ Sales POD tab: new 2027 Territory value(s) in Salesforce the tab does not show: {vals}')
        ok_text = f"Sales POD {t['in_map']:,} accts"
    except Exception as e:
        issues.append(f'❌ Sales POD tab: Salesforce test query failed — {str(e)[:220]}')
        ok_text = ''
    cut = time.time() - window_h * 3600
    with _lock:
        recent = [e for e in _errors if e['at'] >= cut]
    if recent:
        last = recent[-1]
        issues.append(f"⚠️ Sales POD tab: {len(recent)} request(s) failed in the last {window_h} h — last: {last['path']}: {last['error']}")
    if ACCESS_PATH and os.path.exists(ACCESS_PATH):
        try:
            with open(ACCESS_PATH) as f:
                json.load(f)
        except Exception as e:
            issues.append(f'⚠️ Sales POD tab: viewer list sales_pod_access.json unreadable ({str(e)[:120]}) — only the default viewer can see the tab')
    return {'issues': issues} if issues else {'ok_text': ok_text}


# ── Routes ───────────────────────────────────────────────────────────────────
def _valid_date(s):
    try:
        datetime.strptime(s, '%Y-%m-%d')
        return True
    except Exception:
        return False


def init_app(app, soql, data_dir, admin_token=None, norm_sdr=None):
    global ACCESS_PATH
    _deps.update(soql=soql, admin_token=admin_token, norm_sdr=norm_sdr)
    ACCESS_PATH = os.path.join(data_dir, 'sales_pod_access.json')

    from flask import jsonify, request, session

    def _guarded(fn):
        """Allow-list check, territory validation, and a JSON 502 when
        Salesforce fails (never a stack trace)."""
        def wrapper():
            if not is_allowed(session, request):
                return jsonify({'error': 'not allowed'}), 403
            t = (request.args.get('territory') or 'all').strip()
            if t != 'all' and t not in TERRITORY_CODES:
                return jsonify({'error': 'unknown territory'}), 400
            try:
                return jsonify(fn(t, request.args.get('refresh') == '1'))
            except BadRequest as e:
                return jsonify({'error': str(e)}), 400
            except Exception as e:
                print(f'[sales-pod] {request.path} failed: {e}')
                _record_error(request.path, e)
                return jsonify({'error': 'Salesforce query failed, try again'}), 502
        wrapper.__name__ = 'sales_pod_' + fn.__name__
        return wrapper

    @app.route('/api/sales-pod/access')
    def api_sales_pod_access():
        # Always 200 so the page can decide whether to show the tab button.
        return jsonify({'allowed': is_allowed(session, request)})

    def territories(t, force):
        return territory_counts(force)

    def accounts(t, force):
        return accounts_payload(t, force)

    def account_rows(t, force):
        try:
            off = int(request.args.get('offset') or 0)
            lim = int(request.args.get('limit') or 100)
        except ValueError:
            raise BadRequest('bad offset/limit')
        return account_rows_page(t, request.args.get('q') or '', off, lim)

    def leads(t, force):
        return leads_payload(t, force)

    def meetings(t, force):
        frm = (request.args.get('from') or '').strip()
        to = (request.args.get('to') or '').strip()
        if (frm and not _valid_date(frm)) or (to and not _valid_date(to)):
            raise BadRequest('dates must be YYYY-MM-DD')
        return meetings_payload(t, frm, to, force)

    def activity(t, force):
        frm = (request.args.get('from') or '').strip()
        to = (request.args.get('to') or '').strip()
        if not (_valid_date(frm) and _valid_date(to)):
            raise BadRequest('dates must be YYYY-MM-DD')
        return activity_payload(t, frm, to, force)

    for path, fn in (('/api/sales-pod/territories', territories),
                     ('/api/sales-pod/activity', activity),
                     ('/api/sales-pod/accounts', accounts),
                     ('/api/sales-pod/account-rows', account_rows),
                     ('/api/sales-pod/leads', leads),
                     ('/api/sales-pod/meetings', meetings)):
        app.add_url_rule(path, view_func=_guarded(fn))
