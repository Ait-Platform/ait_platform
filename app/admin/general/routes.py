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
    if request.method == 'POST':
        # Handle Token Tariff Update
        tariff_id = request.form.get('tariff_id')
        if tariff_id:
            new_cost = request.form.get('base_token_cost', type=int)
            tariff = TokenTariff.query.get(tariff_id)
            if tariff and tariff.program_slug == 'protrade':
                flash('Use audited ProTrade pricing approval to change these tariffs.', 'info')
                return redirect(url_for('mechanic_bp.protrade_pricing'))
            if tariff and new_cost is not None and new_cost >= 0:
                tariff.base_token_cost = new_cost
                db.session.commit()
                flash(f'Updated token cost for {tariff.action_name} to {new_cost}.', 'success')
                
        # Handle Signup Bonus Update
        bonus_id = request.form.get('bonus_id')
        if bonus_id:
            new_bonus = request.form.get('bonus_tokens', type=int)
            bonus = SignupBonus.query.get(bonus_id)
            if bonus and new_bonus is not None and new_bonus >= 0:
                bonus.bonus_tokens = new_bonus
                db.session.commit()
                flash(f'Updated signup bonus for {bonus.program_slug} to {new_bonus}.', 'success')
        
        return redirect(url_for('admin_bp.global_tariffs'))
        
    # Auto-seed PM Utilities central tariffs so Admin can review and update them
    from app.program_billing.utilities_tokens import ensure_central_tariffs
    ensure_central_tariffs(db.session)
    db.session.commit()

    tariffs = TokenTariff.query.order_by(TokenTariff.program_slug, TokenTariff.action_name).all()
    
    # Auto-seed core modules so they show up in the admin Token Tile
    core_modules = ['practice_crm', 'cultural_fire', 'debtors', 'mechanic', 'budget', 'billing']
    for slug in core_modules:
        if not SignupBonus.query.filter_by(program_slug=slug).first():
            db.session.add(SignupBonus(program_slug=slug, bonus_tokens=100))
    db.session.commit()
    
    bonuses = SignupBonus.query.order_by(SignupBonus.program_slug).all()
    return render_template('admin/tariffs.html', tariffs=tariffs, bonuses=bonuses)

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
