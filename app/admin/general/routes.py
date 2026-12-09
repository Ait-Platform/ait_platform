from flask import flash, redirect, render_template, request, url_for
from app.models.auth import AuthSubject
from app.models.auth import DirectMessage
from app.extensions import db
from app.admin import admin_bp


@admin_bp.route("/programs", methods=["GET", "POST"])
def manage_programs():
    from app.models.auth import AuthSubject
    if request.method == "POST":
        subject_id = request.form.get("subject_id")
        is_hidden = request.form.get("is_hidden") == "1"
        req_price = request.form.get("requires_price") == "1"
        ptype = request.form.get("program_type")
        subj = AuthSubject.query.get(subject_id)
        if subj:
            subj.is_hidden_on_bridge = is_hidden
            subj.requires_price = req_price
            subj.program_type = ptype
            db.session.commit()
            flash(f"Updated {subj.name}", "success")
        return redirect(url_for("admin_bp.manage_programs"))

    subjects = AuthSubject.query.order_by(AuthSubject.name).all()
    return render_template("admin/programs.html", subjects=subjects)


@admin_bp.route('/messages', methods=['GET', 'POST'])
def view_messages():
    if request.method == 'POST':
        msg_id = request.form.get('msg_id')
        reply = request.form.get('reply')
        msg = DirectMessage.query.get(msg_id)
        if msg and reply:
            msg.reply = reply
            msg.is_read = True
            db.session.commit()
            flash('Reply sent successfully', 'success')
        return redirect(url_for('admin_bp.view_messages'))

    msgs = DirectMessage.query.order_by(DirectMessage.created_at.desc()).all()
    return render_template('admin/messages.html', messages=msgs)


@admin_bp.route('/tariffs', methods=['GET', 'POST'])
def global_tariffs():
    from app.models.billing import TokenTariff, SignupBonus
    from app.program_pricing import (
        PM_RETIRED_TARIFF_ACTIONS,
        PM_TARIFF_ACTION_LABELS,
        PT_TARIFF_ACTION_LABELS,
        ensure_programme_tier_tariffs,
    )
    from app.admin.tariff_workspace import (
        discover_tariff_workspaces,
        save_programme_workspace,
    )

    # Ensure active Property Management and ProTrade tariff rows exist without modifying any
    # existing values and without reintroducing retired legacy PM registration keys.
    ensure_programme_tier_tariffs('billing', db.session)
    ensure_programme_tier_tariffs('mechanic', db.session)
    db.session.commit()

    if request.method == 'POST':
        selected_programme = (request.form.get('programme') or '').strip()

        # Unified workspace save (saves ONLY the selected programme's settings atomically)
        if request.form.get('action') == 'save_workspace' and selected_programme:
            ok, category, message = save_programme_workspace(selected_programme, request.form, db.session)
            if not ok:
                db.session.rollback()
            flash(message, category)
            return redirect(url_for('admin_bp.global_tariffs', programme=selected_programme))

        # Backwards-compatible single-row updates (retaining all existing validation & security guards)
        tariff_id = request.form.get('tariff_id')
        if tariff_id:
            new_cost = request.form.get('base_token_cost', type=int)
            tariff = TokenTariff.query.get(tariff_id)
            if tariff and tariff.program_slug == 'protrade':
                flash('Use audited ProTrade pricing approval to change these tariffs.', 'info')
                return redirect(url_for('mechanic_bp.protrade_pricing'))
            if tariff and tariff.program_slug == 'billing' and tariff.action_name in PM_RETIRED_TARIFF_ACTIONS:
                flash('This legacy Property Management tariff key has been retired. Manage complimentary registration tokens under Property Management.', 'info')
                return redirect(url_for('admin_bp.global_tariffs', programme=selected_programme or 'billing'))
            if tariff and new_cost is not None and new_cost >= 0:
                if (
                    (tariff.program_slug == 'billing' and tariff.action_name == 'pm_commercial_qualifying_clients')
                    or (tariff.program_slug == 'mechanic' and tariff.action_name == 'pt_commercial_qualifying_clients')
                ) and new_cost < 2:
                    flash('Commercial qualifying client count must be at least 2.', 'danger')
                    return redirect(url_for('admin_bp.global_tariffs', programme=selected_programme or None))
                if (
                    (tariff.program_slug == 'billing' and tariff.action_name == 'pm_commercial_discount_pct')
                    or (tariff.program_slug == 'mechanic' and tariff.action_name == 'pt_commercial_discount_pct')
                ) and new_cost > 100:
                    flash('Commercial discount percentage must be between 0% and 100%.', 'danger')
                    return redirect(url_for('admin_bp.global_tariffs', programme=selected_programme or None))
                if (
                    (tariff.program_slug == 'billing' and tariff.action_name == 'pm_minimum_topup_tokens')
                    or (tariff.program_slug == 'mechanic' and tariff.action_name == 'pt_minimum_topup_tokens')
                ) and new_cost < 1:
                    flash('Minimum token top-up must be at least 1 token.', 'danger')
                    return redirect(url_for('admin_bp.global_tariffs', programme=selected_programme or None))
                tariff.base_token_cost = new_cost
                db.session.commit()
                label = PM_TARIFF_ACTION_LABELS.get(
                    tariff.action_name,
                    PT_TARIFF_ACTION_LABELS.get(tariff.action_name, tariff.action_name),
                )
                flash(f'Updated tariff for {label} to {new_cost}.', 'success')

        bonus_id = request.form.get('bonus_id')
        if bonus_id:
            new_bonus = request.form.get('bonus_tokens', type=int)
            bonus = SignupBonus.query.get(bonus_id)
            if bonus and new_bonus is not None and new_bonus >= 0:
                bonus.bonus_tokens = new_bonus
                db.session.commit()
                flash(f'Updated complimentary registration tokens to {new_bonus}.', 'success')

        if selected_programme:
            return redirect(url_for('admin_bp.global_tariffs', programme=selected_programme))
        return redirect(url_for('admin_bp.global_tariffs'))

    workspaces = discover_tariff_workspaces(db.session)
    programme_options = [
        {"key": ws["key"], "label": ws["label"], "is_global": ws["is_global"]}
        for ws in workspaces.values()
    ]
    selected_key = (request.args.get('programme') or '').strip()
    selected_workspace = workspaces.get(selected_key) if selected_key else None

    return render_template(
        'admin/tariffs.html',
        programme_options=programme_options,
        selected_key=selected_key if selected_workspace else '',
        selected_workspace=selected_workspace,
    )


@admin_bp.get('/pm-activity-register', endpoint='pm_activity_register')
def pm_activity_register():
    from app.program_billing.lease_core_master import require_admin
    from app.program_billing.pm_pricing import get_pm_user_tariff_breakdown, pm_admin_activity_register
    require_admin()
    reporting_month = (request.args.get('month') or '').strip() or None
    register = pm_admin_activity_register(reporting_month=reporting_month, session=db.session)
    selected_uid = request.args.get('user_id', type=int)
    valid_uids = {int(r['user_id']) for r in register['rows']}
    selected_breakdown = (
        get_pm_user_tariff_breakdown(selected_uid, session=db.session)
        if selected_uid and selected_uid in valid_uids
        else None
    )
    return render_template(
        'admin/pm_activity_register.html',
        reporting_month=register['reporting_month'],
        rows=register['rows'],
        pricing_config=register['config'],
        selected_user_id=selected_breakdown['user_id'] if selected_breakdown else None,
        selected_breakdown=selected_breakdown,
        breakdown_close_url=url_for('admin_bp.pm_activity_register', month=register['reporting_month']),
    )


@admin_bp.get('/pm-activity-register/preview', endpoint='pm_activity_register_preview')
def pm_activity_register_preview():
    from decimal import Decimal
    from app.program_billing.lease_core_master import require_admin
    from app.program_billing.pm_pricing import pm_admin_activity_register
    from app.program_pricing import format_tokens, q2
    from app.program_subscriptions import billing_now
    require_admin()
    reporting_month = (request.args.get('month') or '').strip() or None
    register = pm_admin_activity_register(reporting_month=reporting_month, session=db.session)
    rows = register['rows']
    totals = {
        'total_users': len(rows),
        'total_clients': sum(int(r.get('independent_client_count') or 0) for r in rows),
        'total_properties': sum(int(r.get('property_count') or 0) for r in rows),
        'total_monthly_tariffs_display': format_tokens(
            q2(sum((q2(r.get('monthly_tariff') or Decimal('0.00')) for r in rows), Decimal('0.00')))
        ),
    }
    return render_template(
        'admin/pm_activity_register_preview.html',
        reporting_month=register['reporting_month'],
        rows=rows,
        totals=totals,
        generated_at=billing_now(),
    )


@admin_bp.get('/pm-activity-register/pdf', endpoint='pm_activity_register_pdf')
def pm_activity_register_pdf():
    from flask import Response
    from app.program_billing.lease_core_master import require_admin
    from app.program_billing.pm_pricing import pm_admin_activity_register, render_pm_activity_register_pdf
    require_admin()
    reporting_month = (request.args.get('month') or '').strip() or None
    register = pm_admin_activity_register(reporting_month=reporting_month, session=db.session)
    pdf_bytes = render_pm_activity_register_pdf(register)
    month = register['reporting_month']
    return Response(
        pdf_bytes,
        mimetype='application/pdf',
        headers={
            'Content-Disposition': f'attachment; filename="pm-activity-register-{month}.pdf"',
            'Cache-Control': 'no-store',
        },
    )


@admin_bp.post('/pm-activity-register/email', endpoint='pm_activity_register_email')
def pm_activity_register_email():
    from flask_login import current_user
    from email_validator import EmailNotValidError, validate_email
    from app.program_billing.lease_core_master import require_admin
    from app.program_billing.pm_pricing import pm_admin_activity_register, render_pm_activity_register_pdf
    from app.utils.mailer import send_standard_report_email
    require_admin()
    reporting_month = (request.form.get('month') or '').strip() or None
    raw_email = (request.form.get('recipient_email') or '').strip()
    register = pm_admin_activity_register(reporting_month=reporting_month, session=db.session)
    month = register['reporting_month']

    try:
        validated = validate_email(raw_email, check_deliverability=False).normalized
    except (EmailNotValidError, ValueError):
        flash('Enter a valid recipient email address to send the PM Activity Register.', 'danger')
        return redirect(url_for('admin_bp.pm_activity_register', month=month))

    pdf_bytes = render_pm_activity_register_pdf(register)
    pdf_url = url_for('admin_bp.pm_activity_register_pdf', month=month, _external=True)
    subject = f'AIT Property Management Activity Register ({month})'
    filename = f'pm-activity-register-{month}.pdf'
    try:
        send_standard_report_email(
            to_email=validated,
            subject=subject,
            pdf_url=pdf_url,
            pdf_bytes=pdf_bytes,
            filename=filename,
            user_name=getattr(current_user, 'name', None) or 'Administrator',
            document_label=f'Property Management Activity Register (Municipal Bill Reporting Month: {month})',
            message='Generated from the AIT Administrative Property Management Activity Register (landscape PDF).',
        )
        flash(f'Property Management Activity Register ({month}) emailed to {validated}.', 'success')
    except Exception:
        flash('Email delivery could not be completed. Verify mail server configuration and try again.', 'danger')
    return redirect(url_for('admin_bp.pm_activity_register', month=month))


@admin_bp.route('/uip-provisioning', methods=['GET', 'POST'])
def uip_provisioning():
    from app.models.core import CoreOrganization
    from itsdangerous import URLSafeTimedSerializer
    from flask import current_app, request, flash, url_for, redirect, render_template
    from app.utils.mailer import send_email

    if request.method == 'POST':
        org_slug = request.form.get('org_slug')
        recipient_name = request.form.get('recipient_name')
        recipient_email = request.form.get('recipient_email')

        if not org_slug or not recipient_name or not recipient_email:
            flash("All fields are required.", "danger")
            return redirect(url_for('admin_bp.uip_provisioning'))

        org = CoreOrganization.query.filter_by(slug=org_slug).first()
        if not org:
            flash("Organization not found.", "danger")
            return redirect(url_for('admin_bp.uip_provisioning'))

        signer = URLSafeTimedSerializer(current_app.secret_key, salt="uip-provisioning")
        token = signer.dumps({"org_slug": org.slug, "email": recipient_email})

        link = url_for("uip_bp.provisioning", org_slug=org.slug, token=token, _external=True)

        subject = f"UIP Committee Provisioning Invitation - {org.name}"
        html = f"""
        <p>Dear {recipient_name},</p>
        <p>You have been designated to set up the initial committee provisioning for <strong>{org.name}</strong>.</p>
        <p>Please consult with the relevant committee members and then enter the agreed committee names, emails, and positions using the secure link below.</p>
        <p><a href="{link}" style="display:inline-block;padding:10px 15px;background:#2563eb;color:white;text-decoration:none;border-radius:5px;">Access Provisioning Form</a></p>
        <p>Or paste this link into your browser:<br>{link}</p>
        <p>This is a single-use link that will expire once the setup is successfully completed.</p>
        <p>Regards,<br>AIT Admin Team</p>
        """

        body = f"""Dear {recipient_name},

You have been designated to set up the initial committee provisioning for {org.name}.

Please consult with the relevant committee members and then enter the agreed committee names, emails, and positions using the secure link below:
{link}

This is a single-use link that will expire once the setup is successfully completed.

Regards,
AIT Admin Team"""

        send_email(subject=subject, recipients=[recipient_email], body=body, html=html)
        flash(f"Provisioning invitation sent to {recipient_email} for {org.name}.", "success")
        return redirect(url_for('admin_bp.uip_provisioning'))

    orgs = CoreOrganization.query.order_by(CoreOrganization.name).all()
    return render_template('admin/uip_provisioning.html', orgs=orgs)


@admin_bp.route('/user-activity-notifications', methods=['GET', 'POST'], endpoint='user_activity_notifications')
def user_activity_notifications_settings():
    from flask import jsonify
    from app.admin.user_activity_notifications import (
        get_notification_settings,
        is_authorised_platform_admin,
        save_notification_settings,
    )

    if not is_authorised_platform_admin():
        if request.method != 'GET':
            resp = jsonify({'error': 'Forbidden'})
            resp.status_code = 403
            resp.headers['Cache-Control'] = 'private, no-store, max-age=0'
            resp.vary.add('Cookie')
            return resp
        return redirect(url_for('public_bp.welcome'))

    if request.method == 'POST':
        updated = {
            'registration': request.form.get('registration') == '1',
            'login': request.form.get('login') == '1',
            'enrolment': request.form.get('enrolment') == '1',
            'sound': request.form.get('sound') == '1',
        }
        save_notification_settings(updated, session=db.session)
        flash('User activity notification settings saved.', 'success')
        return redirect(url_for('admin_bp.user_activity_notifications'))

    settings = get_notification_settings(session=db.session)
    return render_template('admin/user_activity_notifications.html', settings=settings)


@admin_bp.get('/api/user-activity', endpoint='api_user_activity')
def api_user_activity():
    from flask import jsonify
    from app.admin.user_activity_notifications import (
        current_admin_actor_key,
        fetch_activity_feed,
        is_authorised_platform_admin,
    )

    if not is_authorised_platform_admin():
        resp = jsonify({'error': 'Forbidden'})
        resp.status_code = 403
        resp.headers['Cache-Control'] = 'private, no-store, no-cache, must-revalidate, max-age=0'
        resp.headers['Pragma'] = 'no-cache'
        resp.vary.add('Cookie')
        return resp

    after_id = request.args.get('after_id', type=int)
    limit = request.args.get('limit', default=25, type=int)
    payload = fetch_activity_feed(
        current_admin_actor_key(),
        after_id=after_id,
        limit=limit,
        session=db.session,
    )
    resp = jsonify(payload)
    resp.headers['Cache-Control'] = 'private, no-store, no-cache, must-revalidate, max-age=0'
    resp.headers['Pragma'] = 'no-cache'
    resp.vary.add('Cookie')
    return resp


@admin_bp.post('/api/user-activity/mark-read', endpoint='api_user_activity_mark_read')
def api_user_activity_mark_read():
    from flask import jsonify
    from app.admin.user_activity_notifications import (
        current_admin_actor_key,
        is_authorised_platform_admin,
        mark_all_activity_read,
    )

    if not is_authorised_platform_admin():
        resp = jsonify({'error': 'Forbidden'})
        resp.status_code = 403
        resp.headers['Cache-Control'] = 'private, no-store, no-cache, must-revalidate, max-age=0'
        resp.headers['Pragma'] = 'no-cache'
        resp.vary.add('Cookie')
        return resp

    data = request.get_json(silent=True) or {}
    up_to_id = data.get('up_to_id')
    result = mark_all_activity_read(
        current_admin_actor_key(),
        up_to_id=up_to_id,
        session=db.session,
    )
    resp = jsonify({'ok': True, **result})
    resp.headers['Cache-Control'] = 'private, no-store, no-cache, must-revalidate, max-age=0'
    resp.headers['Pragma'] = 'no-cache'
    resp.vary.add('Cookie')
    return resp


@admin_bp.route('/pm-subscriptions', methods=['GET', 'POST'], endpoint='pm_subscription_control')
def pm_subscription_control():
    from flask import current_app
    from flask_login import current_user
    from app.admin.user_activity_notifications import is_authorised_platform_admin
    from app.program_subscriptions import (
        get_pm_scheduling_status,
        preview_pm_subscription_activation,
        run_pm_monthly_subscription_sweep,
        set_pm_monthly_billing_enabled,
    )

    if not is_authorised_platform_admin():
        return redirect(url_for('public_bp.welcome'))

    if request.method == 'POST':
        action = (request.form.get('action') or '').strip().lower()
        actor = getattr(current_user, 'email', None) or ''
        if action == 'enable':
            try:
                res = set_pm_monthly_billing_enabled(True, actor_email=actor, session=db.session)
                flash(
                    f"Property Management monthly subscriptions activated prospectively from "
                    f"{res.get('activated_date')}. Existing wallet balances preserved "
                    f"({res.get('prospective_initialized', 0)} existing portfolio(s) scheduled prospectively).",
                    'success',
                )
            except RuntimeError as exc:
                flash(str(exc), 'danger')
        elif action == 'disable':
            set_pm_monthly_billing_enabled(False, actor_email=actor, session=db.session)
            flash(
                'Property Management monthly subscriptions deactivated. No live deductions or read-only restrictions will apply while OFF.',
                'info',
            )
        elif action == 'dry_run':
            summary = run_pm_monthly_subscription_sweep(trigger='manual', dry_run=True, session=db.session)
            if summary.get('skipped_due_to_lock'):
                flash('Another subscription sweep is currently running. Dry-run preview skipped safely.', 'warning')
            elif not summary.get('enabled'):
                flash(
                    f"Dry Run complete ({summary['as_of_date']}): Monthly billing is OFF — 0 live deductions. "
                    f"Preview shows {summary.get('preview_eligible_count', 0)} eligible portfolio(s) "
                    f"({summary.get('preview_sufficient_count', 0)} sufficient, {summary.get('preview_shortfall_count', 0)} shortfall).",
                    'info',
                )
            else:
                flash(
                    f"Dry Run preview ({summary['as_of_date']} — no financial changes): "
                    f"{summary['examined']} examined, {summary['paid']} would renew, "
                    f"{summary['insufficient_balance']} insufficient balance "
                    f"({summary['grace_period']} grace, {summary['suspended']} suspended).",
                    'info',
                )
        elif action == 'run_sweep':
            summary = run_pm_monthly_subscription_sweep(trigger='manual', session=db.session)
            if summary.get('skipped_due_to_lock'):
                flash('Another subscription sweep is already running. Duplicate execution prevented.', 'warning')
            elif not summary.get('enabled'):
                flash('Monthly billing is currently OFF. Activate it before running renewals.', 'warning')
            else:
                flash(
                    f"Renewal sweep complete ({summary['as_of_date']}): "
                    f"{summary['examined']} examined, {summary['paid']} paid, "
                    f"{summary['insufficient_balance']} insufficient balance "
                    f"({summary['grace_period']} grace period, {summary['suspended']} suspended), "
                    f"{summary['franchise_charges_reconciled']} Franchisee client charge(s) reconciled, "
                    f"{summary['errors']} error(s).",
                    'warning' if summary.get('errors') else 'success',
                )
        return redirect(url_for('admin_bp.pm_subscription_control'))

    preview = preview_pm_subscription_activation(session=db.session)
    scheduling = get_pm_scheduling_status(app_config=current_app.config, session=db.session)
    selected_uid = request.args.get('user_id', type=int)
    valid_uids = {int(r['user_id']) for r in preview['rows']}
    from app.program_billing.pm_pricing import get_pm_user_tariff_breakdown
    selected_breakdown = (
        get_pm_user_tariff_breakdown(selected_uid, session=db.session)
        if selected_uid and selected_uid in valid_uids
        else None
    )
    return render_template(
        'admin/pm_subscription_control.html',
        preview=preview,
        scheduling=scheduling,
        selected_user_id=selected_breakdown['user_id'] if selected_breakdown else None,
        selected_breakdown=selected_breakdown,
        breakdown_close_url=url_for('admin_bp.pm_subscription_control'),
    )


@admin_bp.get('/pt-activity-register', endpoint='pt_activity_register')
def pt_activity_register():
    from app.admin.user_activity_notifications import is_authorised_platform_admin
    from app.program_mechanic.pt_activity import (
        build_pt_admin_activity_register,
        get_pt_admin_user_breakdown,
    )

    if not is_authorised_platform_admin():
        return redirect(url_for('public_bp.welcome'))

    reporting_month = (request.args.get('month') or '').strip() or None
    register = build_pt_admin_activity_register(reporting_month=reporting_month, session=db.session)
    selected_uid = request.args.get('user_id', type=int)
    valid_uids = {int(r['user_id']) for r in register['rows']}
    selected_breakdown = (
        get_pt_admin_user_breakdown(selected_uid, reporting_month=register['reporting_month'], session=db.session)
        if selected_uid and selected_uid in valid_uids
        else None
    )
    return render_template(
        'admin/pt_activity_register.html',
        reporting_month=register['reporting_month'],
        rows=register['rows'],
        totals=register['totals'],
        pricing_config=register['config'],
        selected_user_id=selected_breakdown['user_id'] if selected_breakdown else None,
        selected_breakdown=selected_breakdown,
        breakdown_close_url=url_for('admin_bp.pt_activity_register', month=register['reporting_month']),
    )


@admin_bp.get('/pt-activity-register/preview', endpoint='pt_activity_register_preview')
def pt_activity_register_preview():
    from app.admin.user_activity_notifications import is_authorised_platform_admin
    from app.program_mechanic.pt_activity import build_pt_admin_activity_register
    from app.program_subscriptions import billing_now

    if not is_authorised_platform_admin():
        return redirect(url_for('public_bp.welcome'))

    reporting_month = (request.args.get('month') or '').strip() or None
    register = build_pt_admin_activity_register(reporting_month=reporting_month, session=db.session)
    return render_template(
        'admin/pt_activity_register_preview.html',
        reporting_month=register['reporting_month'],
        rows=register['rows'],
        totals=register['totals'],
        generated_at=billing_now(),
    )


@admin_bp.get('/pt-activity-register/pdf', endpoint='pt_activity_register_pdf')
def pt_activity_register_pdf():
    from flask import Response
    from app.admin.user_activity_notifications import is_authorised_platform_admin
    from app.program_mechanic.pt_activity import (
        build_pt_admin_activity_register,
        render_pt_admin_activity_register_pdf,
    )

    if not is_authorised_platform_admin():
        return redirect(url_for('public_bp.welcome'))

    reporting_month = (request.args.get('month') or '').strip() or None
    register = build_pt_admin_activity_register(reporting_month=reporting_month, session=db.session)
    pdf_bytes = render_pt_admin_activity_register_pdf(register)
    month = register['reporting_month']
    return Response(
        pdf_bytes,
        mimetype='application/pdf',
        headers={
            'Content-Disposition': f'attachment; filename="pt-activity-register-{month}.pdf"',
            'Cache-Control': 'no-store',
        },
    )


@admin_bp.post('/pt-activity-register/email', endpoint='pt_activity_register_email')
def pt_activity_register_email():
    from flask_login import current_user
    from email_validator import EmailNotValidError, validate_email
    from app.admin.user_activity_notifications import is_authorised_platform_admin
    from app.program_mechanic.pt_activity import (
        build_pt_admin_activity_register,
        render_pt_admin_activity_register_pdf,
    )
    from app.utils.mailer import send_standard_report_email

    if not is_authorised_platform_admin():
        return redirect(url_for('public_bp.welcome'))

    reporting_month = (request.form.get('month') or '').strip() or None
    raw_email = (request.form.get('recipient_email') or '').strip()
    register = build_pt_admin_activity_register(reporting_month=reporting_month, session=db.session)
    month = register['reporting_month']

    try:
        validated = validate_email(raw_email, check_deliverability=False).normalized
    except (EmailNotValidError, ValueError):
        flash('Enter a valid recipient email address to send the ProTrade Activity Register.', 'danger')
        return redirect(url_for('admin_bp.pt_activity_register', month=month))

    pdf_bytes = render_pt_admin_activity_register_pdf(register)
    pdf_url = url_for('admin_bp.pt_activity_register_pdf', month=month, _external=True)
    subject = f'AIT ProTrade Activity Register ({month})'
    filename = f'pt-activity-register-{month}.pdf'
    try:
        send_standard_report_email(
            to_email=validated,
            subject=subject,
            pdf_url=pdf_url,
            pdf_bytes=pdf_bytes,
            filename=filename,
            user_name=getattr(current_user, 'name', None) or 'Administrator',
            document_label=f'ProTrade Activity Register (Reporting Month: {month})',
            message='Generated from the AIT Administrative ProTrade Activity Register (landscape PDF).',
        )
        flash(f'ProTrade Activity Register ({month}) emailed to {validated}.', 'success')
    except Exception:
        flash('Email delivery could not be completed. Verify mail server configuration and try again.', 'danger')
    return redirect(url_for('admin_bp.pt_activity_register', month=month))


@admin_bp.route('/pt-subscriptions', methods=['GET', 'POST'], endpoint='pt_subscription_control')
def pt_subscription_control():
    from flask import current_app
    from flask_login import current_user
    from app.admin.user_activity_notifications import is_authorised_platform_admin
    from app.franchise_client_billing import (
        get_pt_franchise_client_billing_control,
        set_pt_franchise_client_billing_enabled,
    )
    from app.program_mechanic.pt_activity import get_pt_admin_user_breakdown
    from app.program_subscriptions import (
        get_pt_scheduling_status,
        preview_pt_subscription_activation,
        run_pt_monthly_subscription_sweep,
        set_pt_monthly_billing_enabled,
    )

    if not is_authorised_platform_admin():
        return redirect(url_for('public_bp.welcome'))

    if request.method == 'POST':
        action = (request.form.get('action') or '').strip().lower()
        actor = getattr(current_user, 'email', None) or ''
        if action in ('enable', 'enable_sub'):
            try:
                res = set_pt_monthly_billing_enabled(True, actor_email=actor, session=db.session)
                flash(
                    f"ProTrade monthly subscriptions activated prospectively from "
                    f"{res.get('activated_date')}. Existing wallet balances preserved "
                    f"({res.get('prospective_initialized', 0)} existing portfolio(s) scheduled prospectively).",
                    'success',
                )
            except RuntimeError as exc:
                flash(str(exc), 'danger')
        elif action in ('disable', 'disable_sub'):
            set_pt_monthly_billing_enabled(False, actor_email=actor, session=db.session)
            flash(
                'ProTrade monthly subscriptions deactivated. No live monthly deductions or read-only restrictions will apply while OFF.',
                'info',
            )
        elif action == 'enable_franchise_billing':
            try:
                res = set_pt_franchise_client_billing_enabled(True, actor_email=actor, session=db.session)
                flash(
                    f"ProTrade Franchisee Client Billing activated prospectively from {res.get('activated_at')}. "
                    f"Zero retrospective client charges will be posted.",
                    'success',
                )
            except RuntimeError as exc:
                flash(str(exc), 'danger')
        elif action == 'disable_franchise_billing':
            set_pt_franchise_client_billing_enabled(False, actor_email=actor, session=db.session)
            flash(
                'ProTrade Franchisee Client Billing deactivated. Existing client accounts and statements remain preserved.',
                'info',
            )
        elif action == 'dry_run':
            summary = run_pt_monthly_subscription_sweep(trigger='manual', dry_run=True, session=db.session)
            if summary.get('skipped_due_to_lock'):
                flash('Another ProTrade subscription sweep is currently running. Dry-run preview skipped safely.', 'warning')
            elif not summary.get('enabled'):
                flash(
                    f"Dry Run complete ({summary['as_of_date']}): ProTrade Monthly Billing is OFF — 0 live deductions. "
                    f"Preview shows {summary.get('preview_eligible_count', 0)} eligible portfolio(s) "
                    f"({summary.get('preview_sufficient_count', 0)} sufficient, {summary.get('preview_shortfall_count', 0)} shortfall).",
                    'info',
                )
            else:
                flash(
                    f"Dry Run preview ({summary['as_of_date']} — no financial changes): "
                    f"{summary['examined']} examined, {summary['paid']} would renew, "
                    f"{summary['insufficient_balance']} insufficient balance "
                    f"({summary['grace_period']} grace, {summary['suspended']} suspended).",
                    'info',
                )
        elif action == 'run_sweep':
            summary = run_pt_monthly_subscription_sweep(trigger='manual', session=db.session)
            if summary.get('skipped_due_to_lock'):
                flash('Another ProTrade subscription sweep is already running. Duplicate execution prevented.', 'warning')
            elif not summary.get('enabled'):
                flash('ProTrade Monthly Billing is currently OFF. Activate it before running renewals.', 'warning')
            else:
                flash(
                    f"ProTrade renewal sweep complete ({summary['as_of_date']}): "
                    f"{summary['examined']} examined, {summary['paid']} paid, "
                    f"{summary['insufficient_balance']} insufficient balance "
                    f"({summary['grace_period']} grace period, {summary['suspended']} suspended), "
                    f"{summary['franchise_charges_reconciled']} Franchisee client charge(s) reconciled, "
                    f"{summary['errors']} error(s).",
                    'warning' if summary.get('errors') else 'success',
                )
        return redirect(url_for('admin_bp.pt_subscription_control'))

    preview = preview_pt_subscription_activation(session=db.session)
    scheduling = get_pt_scheduling_status(app_config=current_app.config, session=db.session)
    franchise_control = get_pt_franchise_client_billing_control(session=db.session)
    selected_uid = request.args.get('user_id', type=int)
    valid_uids = {int(r['user_id']) for r in preview['rows']}
    selected_breakdown = (
        get_pt_admin_user_breakdown(selected_uid, session=db.session)
        if selected_uid and selected_uid in valid_uids
        else None
    )
    return render_template(
        'admin/pt_subscription_control.html',
        preview=preview,
        scheduling=scheduling,
        franchise_control=franchise_control,
        selected_user_id=selected_breakdown['user_id'] if selected_breakdown else None,
        selected_breakdown=selected_breakdown,
        breakdown_close_url=url_for('admin_bp.pt_subscription_control'),
    )
