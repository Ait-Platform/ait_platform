from flask import abort, current_app, flash, redirect, render_template, request, url_for, session
from flask_login import login_required
from sqlalchemy import text

from app.admin import admin_bp
from app.admin.user_activity_notifications import is_authorised_platform_admin
from app.extensions import db


@admin_bp.route("/security", endpoint="security_dashboard")
@login_required
def security_dashboard():
    return render_template("admin/security/dashboard.html")

@admin_bp.route("/security/communication-logs", endpoint="security_communication_logs")
@login_required
def security_communication_logs():
    if not is_authorised_platform_admin():
        return redirect(url_for("public_bp.welcome"))

    from app.models.auth import InviteLog
    logs = InviteLog.query.order_by(InviteLog.sent_at.desc()).all()
    return render_template("shared/invite_logs_page.html", logs=logs, is_admin_view=True, back_url=url_for("admin_bp.index"))

@admin_bp.route("/security/paystack-logs", endpoint="paystack_payment_logs")
@login_required
def paystack_payment_logs():
    if not is_authorised_platform_admin():
        return redirect(url_for("public_bp.welcome"))

    from app.models.payment import PaystackPayment
    payments = PaystackPayment.query.order_by(PaystackPayment.created_at.desc()).all()
    return render_template("admin/security/paystack_logs.html", payments=payments)

@admin_bp.route("/security/pricing", methods=["GET", "POST"], endpoint="manage_pricing")
@login_required
def manage_pricing():
    if not is_authorised_platform_admin():
        return redirect(url_for("public_bp.welcome"))

    from app.models.auth import AuthSubject

    if request.method == "POST":
        from app.payments.country_prices import PricingError, save_supported_country_prices, admin_price_product, money_to_cents
        from sqlalchemy.exc import SQLAlchemyError
        try:
            subject_id = int(request.form.get("subject_id", ""))
            if request.form.get('action')!='bulk_set':
                raise PricingError('Set one base local amount for this programme/product. Country overrides are retired.')
            has_product = db.session.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('subject_country_price') AND attname='product_code' AND NOT attisdropped)"))
            product = admin_price_product(subject_id, request.form.get('product','programme'), has_product)
            report = save_supported_country_prices(db.session, subject_id, request.form.get('bulk_amount'), product=product)
            import json
            from datetime import datetime, timezone
            from flask_login import current_user
            key=f'global_price_base:{subject_id}:{product}'
            previous=db.session.scalar(text('SELECT value FROM system_settings WHERE key=:key'),{'key':key})
            stored=json.loads(previous) if previous else None
            base=money_to_cents(request.form.get('bulk_amount'))
            if stored is None or stored['base_local_cents']!=base:
                value=dict(version=stored['version']+1 if stored else 1,base_local_cents=base,
                    history=(stored.get('history',[])+[{k:v for k,v in stored.items() if k!='history'}]) if stored else [],
                    actor=current_user.id,at=datetime.now(timezone.utc).isoformat(),standard='local-base-fx-2026-11-30')
                db.session.execute(text('INSERT INTO system_settings(key,value) VALUES (:key,:value) ON CONFLICT(key) DO UPDATE SET value=excluded.value'),{'key':key,'value':json.dumps(value)})
            db.session.commit()
            flash(f"Country prices saved: {report['updated']} updated, {report['unchanged']} unchanged, {len(report['excluded'])} excluded for Admin review. Existing payment amounts retained.", "success")
            if report['excluded']:
                flash('Review the complete excluded-country list below. Their existing records were not changed.', 'warning')
        except (PricingError, ValueError, TypeError) as exc:
            db.session.rollback()
            flash(str(exc), "error")
        except SQLAlchemyError as exc:
            db.session.rollback()
            original=getattr(exc,'orig',None)
            code=getattr(original,'sqlstate',None) or getattr(original,'pgcode',None)
            constraint=getattr(getattr(original,'diag',None),'constraint_name',None)
            current_app.logger.warning("Country price save failed: class=%s sqlstate=%s constraint=%s", type(exc).__name__,code or 'none',constraint or 'none')
            flash("Country prices were not saved. Admin must review the database schema and constraints.", "error")
        return redirect(url_for("admin_bp.manage_pricing", subject_id=request.form.get("subject_id"), product=request.form.get("product", "programme")))

    # GET request
    subjects = AuthSubject.query.filter_by(is_active=1).order_by(AuthSubject.name).all()
    selected_subject_id = request.args.get("subject_id", type=int)
    if not selected_subject_id and subjects:
        selected_subject_id = subjects[0].id

    from app.payments.country_prices import admin_price_product, PricingError, country_settlement_register
    has_product = db.session.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('subject_country_price') AND attname='product_code' AND NOT attisdropped)"))
    try:
        product = admin_price_product(selected_subject_id, request.args.get('product','programme'), has_product)
    except PricingError as exc:
        flash(str(exc),'error'); product='programme'
    prices = []
    if selected_subject_id:
        prices = db.session.execute(
            text("""
                SELECT c.alpha2 as country_code, c.name as country_name, c.currency, p.local_amount_cents, p.zar_amount_cents, p.price_version
                FROM ref_country_currency c
                LEFT JOIN subject_country_price p ON c.alpha2 = p.country_code AND p.subject_id = :sid AND p.is_active = true AND COALESCE(to_jsonb(p)->>'product_code','programme')=:product
                WHERE c.is_active = true
                ORDER BY c.name
            """), {"sid": selected_subject_id, "product": product}
        ).mappings().all()

    import json
    base_raw=db.session.scalar(text('SELECT value FROM system_settings WHERE key=:key'),{'key':f'global_price_base:{selected_subject_id}:{product}'})
    base_local_cents=json.loads(base_raw)['base_local_cents'] if base_raw else None
    settlement_register=country_settlement_register(db.session)
    exclusions=[r for r in settlement_register if r['settlement_issue'] is not None]
    status={r['alpha2']:r['settlement_issue'] for r in settlement_register}
    prices=[dict(p,settlement_issue=status.get(p['country_code'])) for p in prices]
    return render_template(
        "admin/security/pricing.html",
        subjects=subjects,
        selected_subject_id=selected_subject_id,
        prices=prices, product=product, has_product=has_product, base_local_cents=base_local_cents, exclusions=exclusions
    )

@admin_bp.route("/settings", methods=["GET", "POST"])
def global_settings():
    if request.method == "POST":
        quote_cents = request.form.get("mechanic_quote_cents")
        invoice_cents = request.form.get("mechanic_invoice_cents")
        enquiry_cents = request.form.get("practice_enquiry_cents")
        
        hds_cents = request.form.get("hds_subscription_cents")
        adv_reg_cents = request.form.get("adv_math_registration_cents")
        adv_sub_cents = request.form.get("adv_math_subtopic_cents")
        
        bil_base = request.form.get("bil_base_price")
        bil_inc = request.form.get("bil_included_meters")
        bil_extra = request.form.get("bil_extra_meter_price")

        updates = []
        if quote_cents: updates.append(('mechanic_quote_cents', quote_cents))
        if invoice_cents: updates.append(('mechanic_invoice_cents', invoice_cents))
        if enquiry_cents: updates.append(('practice_enquiry_cents', enquiry_cents))
        if hds_cents: updates.append(('hds_subscription_cents', hds_cents))
        if adv_reg_cents: updates.append(('adv_math_registration_cents', adv_reg_cents))
        if adv_sub_cents: updates.append(('adv_math_subtopic_cents', adv_sub_cents))
        
        for key, val in updates:
            db.session.execute(text("INSERT INTO system_settings (key, value) VALUES (:k, :v) ON CONFLICT(key) DO UPDATE SET value=excluded.value"), {"k": key, "v": val})
            
        from app.models.billing import BilPlatformSettings
        bil_settings = BilPlatformSettings.query.first()
        if not bil_settings:
            bil_settings = BilPlatformSettings(base_price_cents=10000, included_meters=2, extra_meter_price_cents=1500)
            db.session.add(bil_settings)
        if bil_base: bil_settings.base_price_cents = int(float(bil_base) * 100)
        if bil_inc: bil_settings.included_meters = int(bil_inc)
        if bil_extra: bil_settings.extra_meter_price_cents = int(float(bil_extra) * 100)
            
        db.session.commit()
        flash("Global settings updated successfully", "success")
        return redirect(url_for("admin_bp.global_settings"))
        
    settings = db.session.execute(text("SELECT key, value FROM system_settings")).fetchall()
    settings_dict = {s.key: s.value for s in settings}
    
    from app.models.billing import BilPlatformSettings
    bil_settings = BilPlatformSettings.query.first()
    if not bil_settings:
        bil_settings = BilPlatformSettings(base_price_cents=10000, included_meters=2, extra_meter_price_cents=1500)
        db.session.add(bil_settings)
        db.session.commit()
        
    return render_template("admin/settings.html", settings=settings_dict, bil_settings=bil_settings)


@admin_bp.route('/security/sace-management', methods=['GET', 'POST'], endpoint='sace_management')
@login_required
def sace_management():
    from app.program_sace_home import admin_documents as publication
    from app.program_sace_home.document_storage import StorageUnavailable
    from app.models.sace_home import HomeDocument, HomeDocumentVersion
    publication.require_platform_admin()
    program = request.form.get('slug', request.args.get('program', 'reading'))
    status = 200

    from app.models.auth import User, UserEnrollment
    try:
        from app.models.subject import AuthSubject
    except ImportError:
        from app.models.auth import AuthSubject

    from app.models.sace import SaceDocument
    from werkzeug.security import generate_password_hash
    from werkzeug.utils import secure_filename
    import os

    sace_subject = AuthSubject.query.filter_by(slug='sace_endorsement').first()
    upload_folder = os.path.join(current_app.static_folder, 'uploads', 'sace')

    if request.method == 'POST':
        action = request.form.get('action')

        if action == 'upload_document':
            slug = request.form.get('slug')
            doc_type = request.form.get('document_type')
            file = request.files.get('file')

            if slug == 'home':
                try:
                    publication.publish_uploaded_pdf(doc_type, file)
                    db.session.commit()
                except (ValueError, StorageUnavailable) as exc:
                    db.session.rollback()
                    flash(str(exc), 'error')
                    status = 503 if isinstance(exc, StorageUnavailable) else 400
                except Exception:
                    db.session.rollback()
                    current_app.logger.exception('HOME admin document publication failed')
                    flash('Publication failed. Please try again.', 'error')
                    status = 503
                else:
                    flash('HOME endorsement document published.', 'success')
                    return redirect(url_for('admin_bp.sace_management', program='home'))
            else:
                if slug not in ('reading', 'cultural_fire', 'loss') or doc_type not in (
                    'application_form', 'annexure_a', 'annexure_b',
                    'annexure_c', 'annexure_d', 'annexure_e',
                ):
                    abort(400)
                os.makedirs(upload_folder, exist_ok=True)
                if not file or file.filename == '':
                    flash('No file selected.', 'error')
                else:
                    filename = secure_filename(file.filename)
                    save_path = os.path.join(upload_folder, f"{slug}_{doc_type}_{filename}")
                    file.save(save_path)

                    # Update or create document record
                    existing_doc = SaceDocument.query.filter_by(slug=slug, document_type=doc_type).first()
                    if existing_doc:
                        existing_doc.file_name = filename
                        existing_doc.file_path = f"uploads/sace/{slug}_{doc_type}_{filename}"
                        from datetime import datetime
                        existing_doc.uploaded_at = datetime.utcnow()
                    else:
                        new_doc = SaceDocument(
                            slug=slug,
                            document_type=doc_type,
                            file_name=filename,
                            file_path=f"uploads/sace/{slug}_{doc_type}_{filename}"
                        )
                        db.session.add(new_doc)
                    db.session.commit()
                    flash(f'Successfully uploaded {doc_type} for {slug}.', 'success')

    from app.program_sace.lifecycle import controller, Engagement, Appointment
    from app.models.auth import AuthSubjectAdmin
    evaluators = [u for u in User.query.join(Appointment, Appointment.user_id == User.id)
        .filter(Appointment.status == 'active').all() if controller(u)]
    engagements = Engagement.query.order_by(Engagement.id.desc()).all()
    linked = {a.operational_grant_id for a in Appointment.query.filter_by(status='active').all()}
    orphan_grants = [g.id for g in AuthSubjectAdmin.query.filter_by(subject_id=sace_subject.id).all()
                     if g.id not in linked] if sace_subject else []

    documents = SaceDocument.query.filter(SaceDocument.slug != 'home').all()
    history = {kind: HomeDocumentVersion.query.join(HomeDocument)
        .filter(HomeDocument.kind == kind)
        .order_by(HomeDocumentVersion.published_at.desc(), HomeDocumentVersion.id.desc()).all()
        for kind in publication.KINDS} if program == 'home' else {}

    response = current_app.make_response((render_template('admin/security/sace_management.html',
        evaluators=evaluators, documents=documents, engagements=engagements,
        orphan_grants=orphan_grants, program=program, home_kinds=publication.KINDS,
        home_history=history), status))
    response.headers['Cache-Control'] = 'private, no-store'
    return response




@admin_bp.get('/security/sace-home/documents/<int:version_id>', endpoint='sace_home_document_preview')
@admin_bp.get('/security/sace-home/documents/<int:version_id>/content', endpoint='sace_home_document_preview_content')
@login_required
def sace_home_document_preview(version_id):
    from io import BytesIO
    from flask import send_file
    from app.program_sace_home import admin_documents as publication, service as home
    from app.models.sace_home import HomeDocument, HomeDocumentVersion
    publication.require_platform_admin()
    version = db.session.get(HomeDocumentVersion, version_id)
    if version is None:
        abort(404)
    document = db.session.get(HomeDocument, version.document_id)
    if document is None or document.kind not in publication.KINDS:
        abort(404)
    if (version.source_manifest.get('subject') != home.SUBJECT
            or version.source_manifest.get('kind') != document.kind):
        abort(409, description='The HOME publication provenance does not match this document.')
    pdf_bytes = home.document_content(version)
    if request.endpoint == 'admin_bp.sace_home_document_preview_content':
        response = send_file(BytesIO(pdf_bytes), mimetype='application/pdf', as_attachment=False,
            download_name='HOME-' + str(version.id) + '.pdf', conditional=False, etag=False)
    else:
        response = current_app.make_response(render_template('program_sace_home/material.html',
            title=document.title, version=version, kind=document.kind, hide_navbar=True,
            content_url=url_for('admin_bp.sace_home_document_preview_content', version_id=version.id),
            back=url_for('admin_bp.sace_management', program='home')))
    response.headers['Cache-Control'] = 'private, no-store'
    response.headers['Referrer-Policy'] = 'same-origin'
    response.headers['X-Content-Type-Options'] = 'nosniff'
    return response


@admin_bp.get('/security/sace-engagement/<int:engagement_id>')
@login_required
def sace_engagement_history(engagement_id):
    if not is_authorised_platform_admin():
        abort(403)
    from app.program_sace.lifecycle import Engagement, Appointment, AssignmentContext, Interaction
    engagement = db.session.get(Engagement, engagement_id)
    if not engagement:
        abort(404)
    appointments = Appointment.query.filter_by(engagement_id=engagement_id).all()
    links = AssignmentContext.query.filter_by(engagement_id=engagement_id).all()
    rooms = [f'endorsement-{row.invitation_event_id}' for row in links] + [f'reading-engagement-{engagement_id}']
    ids = [i for a in appointments for i in (a.pledge_event_id, a.provisioning_event_id)]
    events = Interaction.query.filter(db.or_(Interaction.workshop_session_id.in_(rooms), Interaction.id.in_(ids))).order_by(Interaction.id).all()
    return render_template('admin/security/sace_engagement_history.html', engagement=engagement,
        appointments=appointments, links=links, events=events)


def _extract_security_audit_filters() -> dict:
    raw_uid = (request.args.get('user_id') or '').strip()
    uid = int(raw_uid) if raw_uid.isdigit() else None
    raw_status = (request.args.get('http_status') or '').strip()
    http_status = int(raw_status) if raw_status.isdigit() else None
    return {
        'date_from': (request.args.get('date_from') or '').strip() or None,
        'date_to': (request.args.get('date_to') or '').strip() or None,
        'user_id': uid,
        'programme': (request.args.get('programme') or '').strip().lower() or None,
        'event_category': (request.args.get('event_category') or '').strip() or None,
        'auth_outcome': (request.args.get('auth_outcome') or '').strip().lower() or None,
        'http_status': http_status,
    }


@admin_bp.get('/security/audit-log', endpoint='security_audit_log')
@login_required
def security_audit_log():
    if not is_authorised_platform_admin():
        abort(403)
    from app.admin.security_audit import (
        PROGRAMME_LABELS,
        SECURITY_EVENT_LABELS,
        query_security_audit_log,
    )

    filters = _extract_security_audit_filters()
    page = request.args.get('page', default=1, type=int) or 1
    result = query_security_audit_log(
        **filters,
        page=page,
        per_page=50,
        session=db.session,
    )
    resp = current_app.make_response(
        render_template(
            'admin/security/audit_log.html',
            result=result,
            filters=filters,
            programme_labels=PROGRAMME_LABELS,
            event_labels=SECURITY_EVENT_LABELS,
        )
    )
    resp.headers['Cache-Control'] = 'private, no-store, no-cache, must-revalidate, max-age=0'
    resp.vary.add('Cookie')
    return resp


@admin_bp.get('/security/audit-log/preview', endpoint='security_audit_log_preview')
@login_required
def security_audit_log_preview():
    if not is_authorised_platform_admin():
        abort(403)
    from datetime import datetime, timezone
    from app.admin.security_audit import (
        PROGRAMME_LABELS,
        SECURITY_EVENT_LABELS,
        query_security_audit_log,
    )

    filters = _extract_security_audit_filters()
    result = query_security_audit_log(
        **filters,
        max_rows=500,
        session=db.session,
    )
    resp = current_app.make_response(
        render_template(
            'admin/security/audit_log_preview.html',
            result=result,
            filters=filters,
            programme_labels=PROGRAMME_LABELS,
            event_labels=SECURITY_EVENT_LABELS,
            generated_at=datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC'),
        )
    )
    resp.headers['Cache-Control'] = 'private, no-store, no-cache, must-revalidate, max-age=0'
    resp.vary.add('Cookie')
    return resp


@admin_bp.get('/security/audit-log/pdf', endpoint='security_audit_log_pdf')
@login_required
def security_audit_log_pdf():
    if not is_authorised_platform_admin():
        abort(403)
    from datetime import datetime, timezone
    from flask import Response
    from app.admin.security_audit import (
        query_security_audit_log,
        render_security_audit_pdf,
    )

    filters = _extract_security_audit_filters()
    result = query_security_audit_log(
        **filters,
        max_rows=500,
        session=db.session,
    )
    pdf_bytes = render_security_audit_pdf(result, filters=filters)
    stamp = datetime.now(timezone.utc).strftime('%Y%m%d')
    resp = Response(
        pdf_bytes,
        mimetype='application/pdf',
        headers={
            'Content-Disposition': f'attachment; filename="security-audit-log-{stamp}.pdf"',
            'Cache-Control': 'private, no-store, max-age=0',
        },
    )
    resp.vary.add('Cookie')
    return resp
