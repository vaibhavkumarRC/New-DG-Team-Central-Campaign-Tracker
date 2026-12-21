"""Salesforce → dg-campaign-history completeness (21 Dec 2026). Runs inside every history flush, right after `meetings`.

WHY: the `meetings` step only sees meetings that reach a dashboard campaign's ledger. A lead with no campaign, a booking outside
the campaign's dates, or a booking typed into Salesforce after the campaign settled never arrived. The dashboard-vs-history
reconciliation could not notice, because both sides lacked them.

WHAT: compares EVERY Salesforce lead that has a "Meeting Generated on" date with the `meetings` table and
  1. adds the ones that are missing (no campaign is guessed; the grace rule in attribution.py still applies),
  2. refreshes status and details that changed, whatever the meeting's age,
     and records which conference or event a meeting came from (Met At, else Attending Event, with the basis stored beside it),
  3. adds / refreshes leads that are MQL or SQL (also outside campaigns),
  4. re-reads the table and reports Salesforce count vs saved count for the Slack health line.

Salesforce is read-only here. Rows are never deleted. Dashboard numbers do not use this step.
Kill switch: env HISTORY_COMPLETENESS=off
"""
import os, re, time
from datetime import date, datetime

status = {}
SAME_BOOKING_DAYS = 14                 # same rule as history._sync_meetings: a move of ≤14 days is one booking, more is a re-booking
STATE_KEYS = ('meeting_status', 'lead_status', 'is_done', 'is_noshow', 'is_sql', 'sql_converted_on', 'converted_on', 'converted_opp_id', 'opp_stage', 'opp_amount')
DETAIL_KEYS = ('scheduled_at', 'scheduled_on_ist', 'generated_by', 'seller', 'source', 'channel', 'meeting_type', 'zoom_url')   # refreshed, never blanked
FILL_ONLY_KEYS = ('account_sf_id', 'rc_account_id')                                                                            # filled when blank, never changed
LEAD_KEYS = ('current_status', 'is_converted', 'converted_on', 'converted_opp_id', 'converted_account_id', 'contact_id')
CONF_KEYS = ('conference', 'conference_basis')
BASE_KEYS = ('meeting_id', 'lead_id', 'generated_on', 'booked_via')                                                            # NOT NULL columns an upsert must carry


def _days(a, b): return abs((date.fromisoformat(a) - date.fromisoformat(b)).days)
def _name(s): return re.sub(r'[^a-z]', '', (s or '').lower())
def _epoch(v):
    if not v: return None
    try: return datetime.fromisoformat(re.sub(r'([+-]\d\d)(\d\d)$', r'\1:\2', str(v).replace('Z', '+00:00'))).timestamp()
    except ValueError: return str(v)
def _same(key, a, b):
    if key == 'scheduled_at': return _epoch(a) == _epoch(b)
    if key == 'opp_amount': return (None if a in (None, '') else float(a)) == (None if b in (None, '') else float(b))
    if isinstance(a, bool) or isinstance(b, bool): return bool(a) == bool(b)
    return (a or None) == (b or None)


CONF_SOURCES = ('Conference List', 'Events'); CONF_OPEN_DAYS = 60

def _tags(v, on):
    """Conference tags that can belong to a meeting booked on `on`: a lead keeps collecting tags, so events that start long after the booking are not this meeting's."""
    out = []
    for t in (x.strip() for x in (v or '').split(';')):
        m = re.match(r'(20\d\d) Q([1-4])', t)
        if t and not (m and (date(int(m[1]), 3 * int(m[2]) - 2, 1) - date.fromisoformat(on)).days > CONF_OPEN_DAYS): out.append(t)
    return out

def conference(r, on):
    """(name, basis) for a conference / event meeting. Met At first, then Attending Event; several possible events are listed, never picked from."""
    if r.get('Meeting_Source__c') not in CONF_SOURCES: return None, None
    for field, basis in (('Met_At__c', 'met_at'), ('Attending_Event__c', 'attending_event')):
        t = _tags(r.get(field), on)
        if t: return '; '.join(t), basis if len(t) == 1 else 'several_' + basis
    return None, None

def _conf_change(old, new, today):
    """Fill when blank. Improve (Met At replacing Attending Event, one replacing several) only while the meeting is recent; later tags belong to later events."""
    if not new['conference'] or (old.get('conference'), old.get('conference_basis')) == (new['conference'], new['conference_basis']): return {}
    rank = {'met_at': 0, 'attending_event': 1, 'several_met_at': 2, 'several_attending_event': 3}
    better = rank[new['conference_basis']] < rank.get(old.get('conference_basis'), 9)
    return {k: new[k] for k in CONF_KEYS} if not old.get('conference') or (better and _days(old['generated_on'], today) <= CONF_OPEN_DAYS) else {}


def _row(r, on, H, opps):
    """One `meetings` row from a Salesforce Lead: same columns and rules as history._sync_meetings."""
    ns = H._deps['norm_sdr']; title = r.get('Title')
    sen, _ = H._norm_seniority(r.get('Management_Level__c'), title); fn, _ = H._norm_function(r.get('Job_Function__c'), title)
    return {'meeting_id': f"{r['Id']}:{on}", 'lead_id': r['Id'], 'generated_on': on, 'booked_via': 'sfdc_field',
            'scheduled_at': r.get('Meeting_Scheduled_on__c'), 'scheduled_on_ist': H._ist_date_from_utc(r.get('Meeting_Scheduled_on__c')),
            'generated_by': ns(r.get('Meeting_Generated_by__c') or '') or None, 'seller': ns(r.get('Seller_Name__c') or '') or None,
            'source': r.get('Meeting_Source__c'), 'channel': r.get('Meeting_Channel__c'), 'meeting_type': r.get('Meeting_Type__c'), 'zoom_url': r.get('Zoom_Meeting_Link_URL__c'),
            'name_at_meeting': r.get('Name'), 'title_at_meeting': title, 'company_at_meeting': r.get('Company'),
            'account_sf_id': r.get('Account_Lookup__c') or None, 'rc_account_id': (r.get('RC_Account_ID__c') or '').strip() or None,
            **dict(zip(CONF_KEYS, conference(r, on))),
            'seniority_norm': sen, 'function_norm': fn, 'lead_type_sfdc': r.get('Lead_Type__c'), **H._state_from_lead(r, on, opps)}


def _match(rows, on):
    """The stored row for this booking, or None when Salesforce holds a booking the table does not have."""
    near = [x for x in rows if _days(x['generated_on'], on) <= SAME_BOOKING_DAYS]
    return max(near, key=lambda x: (x['generated_on'] == on, x['generated_on'])) if near else None


def plan_meetings(sf, db, opps, H):
    """Pure: what to add, update, link, and what looks like a second copy of the same meeting."""
    by_lead, by_slot = {}, {}
    for x in db:
        by_lead.setdefault(x['lead_id'], []).append(x)
        if x.get('scheduled_at'): by_slot.setdefault((_name(x.get('name_at_meeting')), _epoch(x['scheduled_at'])), set()).add(x['lead_id'])
    add, update, links, copies = [], [], [], []
    for r in sorted(sf, key=lambda r: (not r.get('Meeting_Generated_by__c'), r['Id'])):       # the record that names its booker wins over a bare copy
        on = (r.get('Meeting_Generated_on__c') or '')[:10]
        if not on: continue
        rows = by_lead.get(r['Id'], []); new = _row(r, on, H, opps); old = _match(rows, on)
        if old:
            ch = {k: new[k] for k in STATE_KEYS if not _same(k, old.get(k), new[k])}
            ch.update({k: new[k] for k in DETAIL_KEYS if new[k] and not _same(k, old.get(k), new[k])})
            ch.update({k: new[k] for k in FILL_ONLY_KEYS if new[k] and not old.get(k)})
            ch.update(_conf_change(old, new, date.today().isoformat()))
            if ch: update.append({'old': old, 'changed': ch})
            continue
        slot = (_name(r.get('Name')), _epoch(r.get('Meeting_Scheduled_on__c')))
        if slot[0] and slot[1] and by_slot.get(slot, set()) - {r['Id']}:
            copies.append(new); continue
        add.append(new)
        if slot[1]: by_slot.setdefault(slot, set()).add(r['Id'])
        for x in rows:                                                                        # re-booked lead: same superseding rule as the writer
            if x['generated_on'] < on and not x.get('superseded_by'): links.append((x['meeting_id'], new['meeting_id']))
    return add, update, links, copies


def _query(H, soql):
    res = H._deps['soql'](soql, paginate=True)
    if res is None: raise RuntimeError('Salesforce query failed (soql returned None)')
    return res.get('records') or []


def run(run_id, stats, H, dry_run=False):
    status.clear(); t0 = time.time()
    if os.environ.get('HISTORY_COMPLETENESS', '').lower() == 'off':
        status['skipped'] = 'switched off by HISTORY_COMPLETENESS'; return
    cols = ','.join(BASE_KEYS + STATE_KEYS + DETAIL_KEYS + FILL_ONLY_KEYS + CONF_KEYS + ('name_at_meeting', 'superseded_by'))
    sf = _query(H, f'SELECT {H.LEAD_FIELDS}, Met_At__c, Attending_Event__c FROM Lead WHERE Meeting_Generated_on__c != null')
    db = H._get_all('meetings', {'select': cols}, order='meeting_id.asc')
    if db and len(sf) < 0.5 * len({x['lead_id'] for x in db}):
        raise RuntimeError(f'Salesforce returned only {len(sf)} meetings for {len(db)} stored rows; nothing written')
    want_opps = {r['ConvertedOpportunityId'] for r in sf if r.get('ConvertedOpportunityId')}
    opps = H._fetch_opps(sorted(want_opps))
    if len(opps) < 0.9 * len(want_opps): raise RuntimeError(f'only {len(opps)} of {len(want_opps)} deals could be read; nothing written')
    for r in sf:                                                                              # a deal that could not be read must not blank a stored stage
        if r.get('ConvertedOpportunityId') and r['ConvertedOpportunityId'] not in opps: r['_no_opp'] = True
    add, update, links, copies = plan_meetings(sf, db, opps, H)
    skip = {r['Id'] for r in sf if r.get('_no_opp')}
    for u in update:
        if u['old']['lead_id'] in skip: u['changed'].pop('opp_stage', None); u['changed'].pop('opp_amount', None)
    update = [u for u in update if u['changed']]
    # leads: MQL/SQL in Salesforce now + the ones the table still calls MQL/SQL + the leads of the meetings being added
    want = {r['Id']: r for r in _query(H, f"SELECT {H.LEAD_FIELDS} FROM Lead WHERE Status IN ('MQL','SQL')")}
    n_ms = len(want); sel = 'lead_id,' + ','.join(LEAD_KEYS)
    have = {x['lead_id']: x for x in H._get_all('leads', {'select': sel, 'current_status': 'in.(MQL,SQL)', 'is_deleted': 'is.false'}, order='lead_id.asc')}
    want.update(H._fetch_leads(sorted(set(have) - set(want))))
    addl = {m['lead_id'] for m in add}; want.update({r['Id']: r for r in sf if r['Id'] in addl})
    rest = sorted(set(want) - set(have))
    for i in range(0, len(rest), 150):
        for x in H._http('GET', 'leads', {'select': sel, 'lead_id': f"in.({','.join(rest[i:i + 150])})"}): have[x['lead_id']] = x
    now = H._iso(); lead_new, lead_upd = [], []
    for lid, r in want.items():
        row = H._lead_row(r, now)
        if lid not in have: lead_new.append(dict(row, created_at_sfdc=r.get('CreatedDate')))
        elif any(not _same(k, have[lid].get(k), row[k]) for k in LEAD_KEYS): lead_upd.append(row)
    status.update({'sf': len(sf), 'added': len(add), 'updated': len(update), 'copies': [f"{m['name_at_meeting']} ({m['generated_on']})" for m in copies],
                   'leads_added': len(lead_new), 'leads_updated': len(lead_upd), 'mql_sql': n_ms, 'added_rows': [(m['name_at_meeting'], m['generated_on']) for m in add][:50]})
    if dry_run: return {'add': add, 'update': update, 'links': links, 'copies': copies, 'lead_new': lead_new, 'lead_upd': lead_upd}
    H._insert('leads', lead_new + lead_upd, on_conflict='lead_id', prefer='resolution=merge-duplicates')
    H._insert('meetings', [dict(m, first_seen_at=now, sync_run_id=run_id) for m in add], on_conflict='meeting_id')
    keys = STATE_KEYS + DETAIL_KEYS + FILL_ONLY_KEYS + CONF_KEYS
    H._insert('meetings', [dict({k: u['old'].get(k) for k in BASE_KEYS + keys}, **u['changed'], state_updated_at=now) for u in update], on_conflict='meeting_id', prefer='resolution=merge-duplicates')
    for old_id, new_id in links: H._patch('meetings', {'meeting_id': f'eq.{old_id}', 'superseded_by': 'is.null'}, {'superseded_by': new_id})
    # status history: transitions only. A meeting that arrives already done gets no row, otherwise done_on would become today's date.
    snap = lambda m, u=None: {'meeting_id': m['meeting_id'], 'observed_at': now, 'sync_run_id': run_id, **{k: (u or {}).get(k, m.get(k)) for k in ('meeting_status', 'lead_status', 'opp_stage', 'opp_amount')}}
    H._insert('meeting_status_history', [snap(m) for m in add if not m['is_done']] + [snap(u['old'], u['changed']) for u in update if set(u['changed']) & {'meeting_status', 'lead_status', 'opp_stage', 'opp_amount'}])
    # these are saved as "no campaign", which the 📣 line counts; a closed finding keeps the attribution step from raising one ⚠ per meeting
    H._insert('dq_findings', [{'sync_run_id': run_id, 'check_name': 'unattributed_meeting', 'severity': 'info', 'subject_type': 'meeting', 'subject_id': m['meeting_id'],
                               'detail': 'saved by the completeness step: not in any dashboard campaign ledger', 'resolved_at': now} for m in add], on_conflict='check_name,subject_type,subject_id')
    # check what is really in the table, and teach the writer's memory every stored meeting so its own refresh covers them
    after = H._get_all('meetings', {'select': 'meeting_id,lead_id,generated_on,meeting_status,lead_status,opp_stage,opp_amount'}, order='meeting_id.asc'); by = {}
    st = H._state.setdefault('meetings', {}); upd_ids = {u['old']['meeting_id'] for u in update}
    for x in after:
        by.setdefault(x['lead_id'], []).append(x)
        if x['meeting_id'] not in st or x['meeting_id'] in upd_ids:
            st[x['meeting_id']] = {'lead_id': x['lead_id'], 'on': x['generated_on'],
                                   'h': H._hash([x.get('meeting_status'), x.get('lead_status'), x.get('opp_stage'), float(x['opp_amount']) if x.get('opp_amount') is not None else None])}
    dup = {m['lead_id'] for m in copies}
    miss = [r for r in sf if r['Id'] not in dup and not _match(by.get(r['Id'], []), r['Meeting_Generated_on__c'][:10])]
    status.update({'missing': len(miss), 'missing_names': [f"{r.get('Name')} ({r['Meeting_Generated_on__c'][:10]})" for r in miss[:5]], 'saved': len(sf) - len(dup) - len(miss),
                   'seconds': round(time.time() - t0, 1), 'last_ok_at': H._iso()})
    stats['meetings_backfilled'] = len(add); stats['meetings_refreshed'] = len(update); stats['meetings_missing'] = len(miss); stats['leads_mql_sql'] = len(lead_new) + len(lead_upd)


def summary():
    if status.get('error'): return f"all-meetings check ERROR {status['error'][:120]}"
    if status.get('skipped'): return f"all-meetings check skipped ({status['skipped'][:80]})"
    if 'saved' not in status: return 'all-meetings check not run'
    return f"all meetings saved {status['saved']} of {status['sf'] - len(status['copies'])} (+{status['added']} added, {status['updated']} refreshed), MQL/SQL leads +{status['leads_added']} new, {status['leads_updated']} updated"
