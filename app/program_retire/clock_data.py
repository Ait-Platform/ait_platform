"""Clocking projections; no confidential care content and no payroll calculations."""
from datetime import datetime,date,time,timedelta,timezone
from flask import abort,g
from app.extensions import db
from .payment_storage import sql
from . import care_access as access
TABLES=('retirement_clock_policy','retirement_staff_shift','retirement_staff_clock','retirement_clock_correction')

def ready():
    if hasattr(g,'rcm_clock_ready'):return g.rcm_clock_ready
    required={TABLES[0]:{'organisation_id','time_zone','gps_required','latitude','longitude','radius_m','max_accuracy_m','tolerance_minutes','revision'},
      TABLES[1]:{'id','organisation_id','staff_id','source_assignment_id','duty','first_due','time_zone','duration_minutes','frequency_unit','frequency_value','end_date','closed_at'},
      TABLES[2]:{'id','organisation_id','staff_id','user_id','shift_id','scheduled_at','clocked_in_at','clocked_out_at','finalised_at','capture_key','in_proximity','out_proximity'},
      TABLES[3]:{'id','organisation_id','staff_id','clock_id','shift_id','scheduled_at','user_id','staff_name','professional_kind','effective_in','effective_out','reason','approved_by_user_id','approved_at','capture_key'}}
    found={t:set() for t in required}
    for t,c in db.session.execute(sql("SELECT table_name,column_name FROM information_schema.columns WHERE table_schema='public' AND table_name=ANY(:tables)"),dict(tables=list(required))):found[t].add(c)
    value=access.ready() and all(required[t]<=found[t] for t in required)
    if value:
        names=['rcm_clock_policy_guard','rcm_staff_shift_guard','rcm_staff_clock_guard','rcm_clock_correction_history','rcm_clock_correction_scope_guard']
        value=db.session.scalar(sql("SELECT count(*) FROM pg_trigger WHERE NOT tgisinternal AND tgenabled='O' AND tgname=ANY(:names) AND tgrelid IN (SELECT oid FROM pg_class WHERE relnamespace='public'::regnamespace AND relname=ANY(:tables))"),dict(names=names,tables=list(required)))==5
    g.rcm_clock_ready=value;return value

def require_ready():
    if not ready():abort(503,description='Clocking awaits separately approved migrations 017 then 018. No clocking record was changed.')

def policy(home_id):
    row=db.session.execute(sql('SELECT * FROM {schema}.retirement_clock_policy WHERE organisation_id=:home'),dict(home=home_id)).mappings().one_or_none()
    return dict(row) if row else dict(organisation_id=home_id,time_zone='UTC',gps_required=False,latitude=None,longitude=None,radius_m=100,max_accuracy_m=50,tolerance_minutes=15,revision=0)

def shifts(home_id,staff_id=None):
    return [dict(r) for r in db.session.execute(sql('SELECT sh.*,s.name AS staff_name,p.professional_kind FROM {schema}.retirement_staff_shift sh JOIN {schema}.retirement_staff s ON s.id=sh.staff_id AND s.organisation_id=sh.organisation_id JOIN {schema}.retirement_staff_profile p ON p.staff_id=s.id AND p.organisation_id=s.organisation_id WHERE sh.organisation_id=:home'+(' AND sh.staff_id=:staff' if staff_id else '')+' ORDER BY sh.first_due,sh.id'),dict(home=home_id,staff=staff_id)).mappings()]

def sessions(home_id,staff_id=None):
    rows=[dict(r) for r in db.session.execute(sql('''SELECT c.*,COALESCE(x.effective_in,c.clocked_in_at) AS effective_in,
     COALESCE(x.effective_out,c.clocked_out_at) AS effective_out,x.id AS correction_id,x.reason AS correction_reason,
     x.approved_at AS corrected_at,x.approved_by_user_id AS corrected_by,NULL::bigint AS manual_shift_id
     FROM {schema}.retirement_staff_clock c LEFT JOIN LATERAL(SELECT * FROM {schema}.retirement_clock_correction x
      WHERE x.clock_id=c.id AND x.organisation_id=c.organisation_id ORDER BY x.id DESC LIMIT 1) x ON true
     WHERE c.organisation_id=:home'''+(' AND c.staff_id=:staff' if staff_id else '')+' ORDER BY c.clocked_in_at,c.id'),dict(home=home_id,staff=staff_id)).mappings()]
    manual=db.session.execute(sql('''SELECT DISTINCT ON(x.shift_id,x.scheduled_at) x.*,sh.time_zone
     FROM {schema}.retirement_clock_correction x JOIN {schema}.retirement_staff_shift sh ON sh.id=x.shift_id AND sh.organisation_id=x.organisation_id
     WHERE x.clock_id IS NULL AND x.organisation_id=:home'''+(' AND x.staff_id=:staff' if staff_id else '')+' ORDER BY x.shift_id,x.scheduled_at,x.id DESC'),dict(home=home_id,staff=staff_id)).mappings()
    for x in manual:
        rows.append(dict(id=-x['id'],organisation_id=home_id,staff_id=x['staff_id'],user_id=x['user_id'],staff_name=x['staff_name'],professional_kind=x['professional_kind'],
          shift_id=x['shift_id'],scheduled_at=x['scheduled_at'],time_zone=x['time_zone'],clocked_in_at=None,clocked_out_at=None,finalised_at=x['approved_at'],
          effective_in=x['effective_in'],effective_out=x['effective_out'],correction_id=x['id'],correction_reason=x['reason'],corrected_at=x['approved_at'],corrected_by=x['approved_by_user_id'],
          manual_shift_id=x['shift_id'],gps_required=False,in_proximity='operator_attested',out_proximity='operator_attested'))
    return sorted(rows,key=lambda r:(r['effective_in'],r['id']))

def occurrences(home_id,start,end,staff_id=None):
    result=[];through=datetime.combine(end+timedelta(days=2),time(),timezone.utc)
    for sh in shifts(home_id,staff_id):
        for due in access.scheduled(sh,through):
            day=due.astimezone(access.zone(sh['time_zone'])).date()
            if day>end:break
            if day>=start:result.append(dict(shift=sh,due=due,ends=due+timedelta(minutes=sh['duration_minutes'])))
    return result

def report(home,start,end,profession='all',staff_id=None):
    pol=policy(home.id);tz=access.zone(pol['time_zone']);now=datetime.now(timezone.utc)
    lower=datetime.combine(start,time(),tz).astimezone(timezone.utc);upper=datetime.combine(end+timedelta(days=1),time(),tz).astimezone(timezone.utc)
    saved=sessions(home.id,staff_id);all_shifts={s['id']:s for s in shifts(home.id,staff_id)};shift_rows=occurrences(home.id,start-timedelta(days=1),end,staff_id)
    by_due={(r['shift_id'],r['scheduled_at']):r for r in saved if r['shift_id']};rows=[];seconds=0
    for occurrence in shift_rows:
        sh=occurrence['shift'];due=occurrence['due'];done=by_due.get((sh['id'],due));flags=[]
        if profession!='all':
            if not matches(done['professional_kind'] if done else sh['professional_kind'],profession):continue
        if due>=upper or occurrence['ends']<=lower:continue
        if not done:
            if due+timedelta(minutes=pol['tolerance_minutes'])<now:flags.append('Missed clock-in')
            rows.append(dict(staff=sh['staff_name'],staff_id=sh['staff_id'],date=due.astimezone(tz).date().isoformat(),scheduled=due.astimezone(tz).strftime('%Y-%m-%d %H:%M'),clock_in='',clock_out='',hours='',flags=', '.join(flags) or 'Scheduled',clock_id=None,correction_id=None,shift_id=sh['id'],due=due.isoformat(),manual=False,frequency=frequency(sh)))
            continue
        # Sessions are added once below; shifts supply their discrepancy context.
    shift_lookup={(r['shift']['id'],r['due']):r for r in shift_rows}
    for done in saved:
        if not matches(done['professional_kind'],profession):continue
        a,b=done['effective_in'],done['effective_out']
        if a>=upper or (b and b<=lower):continue
        if not b and a<lower: # retain unresolved earlier open punches; hours remain unknown
            day=start
        else:day=max(start,a.astimezone(tz).date())
        shift=shift_lookup.get((done['shift_id'],done['scheduled_at']));flags=[]
        if shift is None and done['shift_id'] in all_shifts:
            sh=all_shifts[done['shift_id']];shift=dict(shift=sh,due=done['scheduled_at'],ends=done['scheduled_at']+timedelta(minutes=sh['duration_minutes']))
        if not done['shift_id']:flags.append('Unscheduled')
        if done['correction_id']:flags.append('Operator corrected')
        if not b:flags.append('Missing clock-out' if shift and now>shift['ends']+timedelta(minutes=pol['tolerance_minutes']) else 'Clocked in')
        if shift:
            tol=timedelta(minutes=pol['tolerance_minutes'])
            if a<shift['due']-tol:flags.append('Early clock-in')
            if a>shift['due']+tol:flags.append('Late clock-in')
            if b and b<shift['ends']-tol:flags.append('Early clock-out')
            if b and b>shift['ends']+tol:flags.append('Late clock-out')
        flags.append('Operator attested - no original punches' if done['manual_shift_id'] else 'In: '+done['in_proximity']+' / Out: '+(done['out_proximity'] or 'not recorded'))
        while day<=end and (not b or day<=b.astimezone(tz).date()):
            day_start=datetime.combine(day,time(),tz).astimezone(timezone.utc);day_end=datetime.combine(day+timedelta(days=1),time(),tz).astimezone(timezone.utc)
            duration=max(0,(min(b,day_end,upper)-max(a,day_start,lower)).total_seconds()) if b else None
            if duration is None or duration>0:
                seconds+=duration or 0
                rows.append(dict(staff=done['staff_name'],staff_id=done['staff_id'],date=day.isoformat(),scheduled=done['scheduled_at'].astimezone(tz).strftime('%Y-%m-%d %H:%M') if done['scheduled_at'] else '',clock_in=a.astimezone(tz).strftime('%Y-%m-%d %H:%M'),clock_out=b.astimezone(tz).strftime('%Y-%m-%d %H:%M') if b else '',hours=format(duration/3600,'.2f') if duration is not None else '',flags=', '.join(flags),clock_id=done['id'],correction_id=done['correction_id'],shift_id=done['shift_id'],due=done['scheduled_at'].isoformat() if done['scheduled_at'] else '',manual=bool(done['manual_shift_id']),frequency=frequency(shift['shift']) if shift else 'Unscheduled'))
            if not b:break
            day+=timedelta(days=1)
    rows.sort(key=lambda r:(r['date'],r['staff'],r['clock_in'],r['scheduled']))
    return dict(title='Staff Attendance',home_id=home.id,home_name=home.name,start=start.isoformat(),end=end.isoformat(),time_zone=pol['time_zone'],rows=rows,total_hours=format(seconds/3600,'.2f'),profession=profession,session_count=len({r['clock_id'] for r in rows if r['clock_id']}))

def frequency(shift):
    return 'Once' if shift['frequency_unit']=='once' else 'Every '+str(shift['frequency_value'])+' '+shift['frequency_unit']


def matches(kind,selection):return selection=='all' or (selection=='clinical' and kind in ('nurse','social_worker')) or kind==selection
