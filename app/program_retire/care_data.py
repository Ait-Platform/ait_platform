"""Operational scheduling projection; clinical ciphertext is never selected here."""
from datetime import date,datetime,time,timedelta,timezone
from flask import abort
from app.extensions import db
from .payment_storage import sql
from . import care_access as access


def dates(start,end):
    try:start=date.fromisoformat(start);end=date.fromisoformat(end)
    except (ValueError,TypeError):abort(400,description='Select valid report dates.')
    if start>end or (end-start).days>366 or start.year<2000 or end.year>2100:abort(400,description='Select an ordered period of no more than 366 days.')
    return start,end


def assignments(home_id,staff_id=None):
    return [dict(row) for row in db.session.execute(sql('''SELECT a.*,s.name AS staff_name,s.ait_user_id,p.professional_kind,
      p.professional_capacity,p.registration_number,r.reference AS resident_reference,
      trim(r.first_names||' '||COALESCE(r.surname,'')) AS resident_name
      FROM {schema}.retirement_care_assignment a JOIN {schema}.retirement_staff s ON s.id=a.staff_id AND s.organisation_id=a.organisation_id
      JOIN {schema}.retirement_staff_profile p ON p.staff_id=a.staff_id AND p.organisation_id=a.organisation_id
      JOIN {schema}.retirement_resident r ON r.id=a.resident_id AND r.organisation_id=a.organisation_id
      WHERE a.organisation_id=:home'''+(' AND a.staff_id=:staff' if staff_id is not None else '')+' ORDER BY a.first_due,a.id'),dict(home=home_id,staff=staff_id)).mappings()]


def assignment(home_id,assignment_id,staff_id=None,lock=False):
    row=db.session.execute(sql('SELECT * FROM {schema}.retirement_care_assignment WHERE organisation_id=:home AND id=:id'+(' AND staff_id=:staff' if staff_id is not None else '')+(' FOR UPDATE' if lock else '')),dict(home=home_id,id=assignment_id,staff=staff_id)).mappings().one_or_none()
    if not row:abort(404)
    return dict(row)


def visits(home_id,staff_id=None):
    # Deliberate whitelist: no private payload or addendum narrative in a register.
    rows=db.session.execute(sql('''SELECT v.id,v.organisation_id,v.resident_id,v.staff_id,v.assignment_id,v.scheduled_at,v.actual_at,
       v.professional_user_id,v.professional_name,v.professional_capacity,v.registration_number,v.service_kind,v.clinical,
       v.operator_recommendation,v.follow_up_due,v.recorded_at,
       (SELECT a.follow_up_closed FROM {schema}.retirement_care_addendum a WHERE a.visit_id=v.id AND a.organisation_id=v.organisation_id
        AND a.follow_up_closed IS NOT NULL ORDER BY a.id DESC LIMIT 1) AS follow_up_closed
       FROM {schema}.retirement_care_visit v WHERE v.organisation_id=:home'''+(' AND v.staff_id=:staff' if staff_id is not None else '')+' ORDER BY v.actual_at,v.id'),dict(home=home_id,staff=staff_id)).mappings()
    return [dict(row) for row in rows]


def visit(home_id,visit_id,staff_id=None):
    rows=[row for row in visits(home_id,staff_id) if row['id']==visit_id]
    if not rows:abort(404)
    return rows[0]


def action_rows(home_id,staff_id=None):
    return [dict(row) for row in db.session.execute(sql('SELECT * FROM {schema}.retirement_care_action WHERE organisation_id=:home'+(' AND staff_id=:staff' if staff_id is not None else '')+' ORDER BY recorded_at,id'),dict(home=home_id,staff=staff_id)).mappings()]


def register(home_id,start,end,staff_id=None):
    people=assignments(home_id,staff_id);completed={(v['assignment_id'],v['scheduled_at']):v for v in visits(home_id,staff_id)}
    actions={}
    for action in action_rows(home_id,staff_id):actions.setdefault((action['assignment_id'],action['scheduled_at']),[]).append(action)
    now=datetime.now(timezone.utc);through=datetime.combine(end+timedelta(days=2),time(),timezone.utc);rows=[]
    for duty in people:
        tz=access.zone(duty['time_zone'])
        for due in access.scheduled(duty,through):
            local_due=due.astimezone(tz).date()
            if local_due>end:break
            key=(duty['id'],due);done=completed.get(key);actual_local=done['actual_at'].astimezone(tz).date() if done else None
            if local_due<start and not (done and start<=actual_local<=end) and not (not done and due<now):continue
            if done and actual_local<=end:status='Completed'
            elif due<min(now,through):status='Overdue'
            else:status='Scheduled'
            these=actions.get(key,[]);last=these[-1] if these else None
            followup=bool(done and done['follow_up_due'] and not done['follow_up_closed'])
            shared=bool(done and done['operator_recommendation'])
            rows.append(dict(assignment=duty,due=due,due_display=due.astimezone(tz).strftime('%Y-%m-%d %H:%M'),visit=done,status=status,
                actual_display=done['actual_at'].astimezone(tz).strftime('%Y-%m-%d %H:%M') if done else '',actions=these,
                action_status=last['status'] if last else '',recommendation_outstanding=shared and (not last or last['status']!='resolved'),
                follow_up_open=followup,follow_up_overdue=followup and done['follow_up_due']<now.astimezone(tz).date(),
                scheduled_in_period=start<=local_due<=end,completed_in_period=bool(done and start<=actual_local<=end)))
    rows.sort(key=lambda row:(row['due'],row['assignment']['staff_name'],row['assignment']['resident_reference']))
    return rows


def inspection_report(home,start,end,profession):
    if profession not in ('all','nurse','social_worker'):abort(400)
    rows=register(home.id,start,end);safe=[]
    for row in rows:
        duty=row['assignment'];visit=row['visit'];kind=visit['service_kind'] if visit else duty['service_kind']
        if kind not in ('nursing','social_work') or (profession=='nurse' and kind!='nursing') or (profession=='social_worker' and kind!='social_work'):continue
        if not row['scheduled_in_period'] and not row['completed_in_period']:continue
        safe.append(dict(resident_reference=duty['resident_reference'],professional_name=visit['professional_name'] if visit else duty['staff_name'],
            capacity=(visit['professional_capacity'] if visit else duty['professional_capacity']) or '',
            registration=(visit['registration_number'] if visit else duty['registration_number']) or '',service='Nursing service' if kind=='nursing' else 'Social work service',
            scheduled=row['due_display'],actual=row['actual_display'],time_zone=duty['time_zone'],status=row['status'],
            scheduled_in_period=row['scheduled_in_period'],completed_in_period=row['completed_in_period']))
    # Strict output whitelist. No names of residents, narratives, recommendations,
    # action text, ciphertext, diagnoses or private addenda enter the report data.
    from . import clock_data
    attendance=clock_data.report(home,start,end,'clinical' if profession=='all' else profession) if clock_data.ready() else None
    return dict(home_id=home.id,home_name=home.name,start=start.isoformat(),end=end.isoformat(),profession=profession,attendance=attendance,
        rows=safe,scheduled_count=sum(r['scheduled_in_period'] for r in safe),completed_count=sum(r['completed_in_period'] for r in safe),
        overdue_count=sum(r['status']=='Overdue' for r in safe),title='Nurse and Social Worker Service Delivery')
