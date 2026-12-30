"""Home-wallet adapter for the shared AIT subscription dispatcher/calendar.
No startup billing, personal-wallet grants or historical backfill.
"""
from datetime import datetime,timezone
from decimal import Decimal
from flask import abort,flash,redirect,url_for,g
from flask_login import current_user
from app.extensions import db
from .payment_storage import sql
from . import retire_bp
from .home_access import home_administrator_required

PLAN=dict(code='rcm-home-50-v1',version=1,complimentary_tokens=50,monthly_tokens=50,free_months=1)
TABLES=('retirement_home_subscription','retirement_home_token_event')


def ready(session=None):
    sess=session or db.session
    required={'retirement_home_subscription':{'organisation_id','commenced_on','anniversary_day','next_due_on','monthly_tokens','policy_version'},'retirement_home_token_event':{'id','organisation_id','kind','period_start','tokens','balance_after','policy_version'}}
    found={name:set() for name in TABLES}
    for table,column in sess.execute(sql("SELECT table_name,column_name FROM information_schema.columns WHERE table_schema='public' AND table_name=ANY(:names)"),dict(names=list(TABLES))):
        found[table].add(column)
    return all(columns<=found[table] for table,columns in required.items())


def state(home_id):
    if not ready():return None
    return db.session.execute(sql('SELECT * FROM {schema}.retirement_home_subscription WHERE organisation_id=:home'),dict(home=home_id)).mappings().one_or_none()


def enrol(home_id,session=None):
    """Caller owns the transaction. One permanent grant per home, no balance reset."""
    from app.program_subscriptions import billing_today,add_calendar_month
    sess=session or db.session
    if not ready(sess):abort(503,description='Prepared RCM subscription schema 007 requires approval. No allocation made.')
    today=billing_today()
    row=sess.execute(sql("""INSERT INTO {schema}.retirement_home_subscription(organisation_id,commenced_on,anniversary_day,next_due_on,monthly_tokens,policy_version)
        VALUES(:home,:today,:day,:due,50,1) ON CONFLICT(organisation_id) DO NOTHING RETURNING organisation_id"""),
        dict(home=home_id,today=today,day=today.day,due=add_calendar_month(today,today.day))).scalar_one_or_none()
    if row is None:return False
    balance=sess.execute(sql('UPDATE {schema}.retirement_home_wallet SET balance=balance+50 WHERE organisation_id=:home RETURNING balance'),dict(home=home_id)).scalar_one()
    sess.execute(sql("""INSERT INTO {schema}.retirement_home_token_event(organisation_id,kind,period_start,tokens,balance_after,policy_version)
        VALUES(:home,'complimentary',:today,50,:balance,1)"""),dict(home=home_id,today=today,balance=balance))
    return True


@retire_bp.post('/organisations/<int:organisation_id>/subscription')
@home_administrator_required
def activate(organisation_id):
    from .routes import _require_owner
    from .home_setup import lock_name,matching_homes
    _require_owner()
    try:
        lock_name(g.retirement_organisation.name)
        if len(matching_homes(g.retirement_organisation.name))!=1:
            abort(409,description='Existing duplicate home identity requires review. No grant, charge or merge was made.')
        changed=enrol(organisation_id)
        db.session.commit()
    except Exception:
        db.session.rollback();raise
    flash('New home plan started: first month free and 50 complimentary tokens allocated.' if changed else 'This home plan is already active. No duplicate allocation was made.','success')
    return redirect(url_for('retire_bp.dashboard',organisation_id=organisation_id))


def sweep(*,as_of_date=None,now_utc=None,trigger='cli',dry_run=False,record_status=True,session=None):
    """Shared dispatcher invokes this home-scoped adapter; PM/PT are untouched."""
    from app.program_subscriptions import billing_today,add_calendar_month,_save_sweep_schedule_status
    sess=session or db.session;today=as_of_date or billing_today(now_utc)
    result=dict(program_slug='retire',program_label='Retirement Centre Management',enabled=True,
        schema_ready=ready(sess),dry_run=dry_run,trigger=trigger,as_of_date=today.isoformat(),
        executed_at_utc=(now_utc or datetime.now(timezone.utc)).strftime('%Y-%m-%dT%H:%M:%SZ'),
        examined=0,processed=0,paid=0,insufficient_balance=0,errors=0,outcome='dry_run' if dry_run else 'completed')
    if not result['schema_ready']:result['outcome']='schema_not_ready';return result
    # A session lock spans per-home commits. Row locks/unique periods also protect retries.
    locked=sess.scalar(sql("SELECT pg_try_advisory_lock(hashtextextended('ait_rcm_home_subscription_sweep',0))"))
    if not locked:result['outcome']='already_running';return result
    try:
        ids=list(sess.scalars(sql('SELECT organisation_id FROM {schema}.retirement_home_subscription WHERE next_due_on<=:today ORDER BY organisation_id'),dict(today=today)))
        for home in ids:
            try:
                sess.execute(sql("SET LOCAL lock_timeout='5s'"))
                sub=sess.execute(sql('SELECT * FROM {schema}.retirement_home_subscription WHERE organisation_id=:home FOR UPDATE'),dict(home=home)).mappings().one()
                balance=sess.scalar(sql('SELECT balance FROM {schema}.retirement_home_wallet WHERE organisation_id=:home FOR UPDATE'),dict(home=home))
                due=sub['next_due_on'];result['examined']+=1;home_paid=0;insufficient=False
                while due<=today:
                    if balance<Decimal(50):insufficient=True;break
                    next_due=add_calendar_month(due,sub['anniversary_day'])
                    if not dry_run:
                        # Existing period is an invariant violation, never a reason to debit again.
                        if sess.scalar(sql("SELECT EXISTS(SELECT 1 FROM {schema}.retirement_home_token_event WHERE organisation_id=:home AND kind='monthly' AND period_start=:due)"),dict(home=home,due=due)):
                            raise ValueError('Subscription cursor conflicts with recorded monthly period')
                        balance=sess.execute(sql('UPDATE {schema}.retirement_home_wallet SET balance=balance-50 WHERE organisation_id=:home AND balance>=50 RETURNING balance'),dict(home=home)).scalar_one()
                        sess.execute(sql("INSERT INTO {schema}.retirement_home_token_event(organisation_id,kind,period_start,tokens,balance_after,policy_version) VALUES(:home,'monthly',:due,-50,:balance,1)"),dict(home=home,due=due,balance=balance))
                        sess.execute(sql('UPDATE {schema}.retirement_home_subscription SET next_due_on=:next WHERE organisation_id=:home'),dict(next=next_due,home=home))
                    else:balance-=Decimal(50)
                    home_paid+=1;due=next_due
                if dry_run:sess.rollback()
                else:sess.commit()
                result['processed']+=1;result['paid']+=home_paid
                if insufficient:result['insufficient_balance']+=1
            except Exception:
                sess.rollback();result['errors']+=1
                import logging
                logging.getLogger(__name__).exception('RCM home subscription failed for home_id=%s',home)
        if result['errors']:result['outcome']='completed_with_errors'
        if record_status and not dry_run:
            _save_sweep_schedule_status(result,sess,settings_key='rcm_monthly_subscription_schedule_status',shared_dispatcher=True)
            sess.commit()
    finally:
        sess.rollback()  # Clear any aborted status transaction before releasing the session lock.
        sess.execute(sql("SELECT pg_advisory_unlock(hashtextextended('ait_rcm_home_subscription_sweep',0))"));sess.commit()
    return result
