#app/admin/security/modules_control.py
import uuid
from flask import abort, flash, redirect, render_template, request, url_for, jsonify
from app.models.auth import AuthSubject
from app.models.payment import VoucherToken
from app.extensions import db
from app.utils.roles import is_admin
from app.admin import admin_bp
from flask_login import current_user

@admin_bp.route("/modules_control", methods=["GET", "POST"], endpoint="modules_control")
def modules_control():
    from sqlalchemy import text
    from app.extensions import db
    from app.models.auth import AuthSubject

    if request.method == "POST":

        # Update every active subject
        subjects = (
            AuthSubject.query
            .filter_by(is_active=1)
            .all()
        )

        for subject in subjects:

            # Welcome page visibility
            subject.show_on_welcome = (
                #request.form.get(f"show_on_welcome_{subject.slug}") == "on"
                f"show_on_welcome_{subject.slug}" in request.form
            )
        
            # Paystack Mode (still stored in system_settings)
            Paystack_mode = request.form.get(
                f"Paystack_mode_{subject.slug}",
                "sandbox"
            )

            db.session.execute(
                text("""
                    INSERT INTO system_settings (key, value)
                    VALUES (:k, :v)
                    ON CONFLICT (key)
                    DO UPDATE SET value = EXCLUDED.value
                """),
                {
                    "k": f"Paystack_mode_{subject.slug}",
                    "v": Paystack_mode
                }
            )

        db.session.commit()

        flash("Platform Module Control updated successfully.", "success")
        return redirect(url_for("admin_bp.modules_control"))

    # Read settings
    # Read settings
    settings = db.session.execute(
        text("SELECT key, value FROM system_settings")
    ).fetchall()

    settings_dict = {row.key: row.value for row in settings}

    print("=" * 60)
    print("SYSTEM SETTINGS:", len(settings_dict))
    print(settings_dict)
    print("=" * 60)

    # --------------------------------------------------
    # RAW SQL TEST
    # --------------------------------------------------
    rows = db.session.execute(text("""
        SELECT *
        FROM auth_subject
        ORDER BY name
    """)).mappings().all()

    print("RAW ROWS:", len(rows))

    subjects = rows

    for r in rows:
        print(r)

    print("=" * 60)

    # --------------------------------------------------
    # ORM TEST
    # --------------------------------------------------

    subjects = (
        AuthSubject.query
        .order_by(AuthSubject.name)
        .all()
    )

    print("ORM SUBJECT COUNT:", len(subjects))

    for s in subjects:
        print(
            s.id,
            s.name,
            s.slug,
            s.show_on_welcome
        )

    print("=" * 60)

    return render_template(
        "admin/modules_control.html",
        settings=settings_dict,
        subjects=subjects
    )

@admin_bp.route("/vouchers", methods=["GET", "POST"], endpoint="manage_vouchers")
def manage_vouchers():
    if not is_admin():
        abort(403)
        
    if request.method == "POST":
        subject_id = request.form.get("subject_id", type=int)
        value_amount = request.form.get("value_amount", type=int)
        code = request.form.get("code")
        
        if not subject_id or not value_amount:
            flash("Subject and Value Amount are required.", "danger")
        else:
            if not code:
                # Generate a random 8-character uppercase code
                code = str(uuid.uuid4()).upper()[:8]
            
            # Check if code exists
            exists = VoucherToken.query.filter_by(code=code).first()
            if exists:
                flash("That voucher code already exists!", "danger")
            else:
                v = VoucherToken(
                    code=code, 
                    value_amount=value_amount, 
                    subject_id=subject_id,
                    created_by_user_id=current_user.id
                )
                db.session.add(v)
                db.session.commit()
                flash(f"Voucher {code} generated successfully!", "success")
        return redirect(url_for("admin_bp.manage_vouchers"))

    # GET request
    vouchers = VoucherToken.query.order_by(VoucherToken.created_at.desc()).all()
    subjects = AuthSubject.query.order_by(AuthSubject.name.asc()).all()
    
    # Pass contacts for the dropdown
    from app.models.auth import PromoContact
    contacts = PromoContact.query.filter_by(admin_id=current_user.id).order_by(PromoContact.name.asc()).all()
    
    return render_template("admin/vouchers.html", vouchers=vouchers, subjects=subjects, contacts=contacts)

@admin_bp.route("/promo-contacts", methods=["GET", "POST"])
def manage_promo_contacts():
    if not is_admin():
        abort(403)
    
    from app.models.auth import PromoContact
    if request.method == "POST":
        name = request.form.get("name")
        whatsapp_number = request.form.get("whatsapp_number")
        preferred_slug = request.form.get("preferred_slug")
        
        if name and whatsapp_number:
            contact = PromoContact(
                admin_id=current_user.id,
                name=name,
                whatsapp_number=whatsapp_number,
                preferred_slug=preferred_slug
            )
            db.session.add(contact)
            db.session.commit()
            flash("Promo Contact added successfully!", "success")
        return redirect(url_for("admin_bp.manage_promo_contacts"))
        
    contacts = PromoContact.query.filter_by(admin_id=current_user.id).order_by(PromoContact.created_at.desc()).all()
    subjects = AuthSubject.query.order_by(AuthSubject.name.asc()).all()
    return render_template("admin/promo_contacts.html", contacts=contacts, subjects=subjects)

@admin_bp.route("/promo-contacts/delete/<int:contact_id>", methods=["POST"])
def delete_promo_contact(contact_id):
    if not is_admin():
        abort(403)
    from app.models.auth import PromoContact
    contact = PromoContact.query.filter_by(id=contact_id, admin_id=current_user.id).first_or_404()
    db.session.delete(contact)
    db.session.commit()
    flash("Promo Contact deleted.", "success")
    return redirect(url_for("admin_bp.manage_promo_contacts"))

@admin_bp.route("/promo-contacts/log-voucher", methods=["POST"])
def log_promo_contact_voucher():
    if not is_admin():
        return jsonify({"success": False, "message": "Unauthorized"}), 403
    
    data = request.get_json()
    contact_id = data.get("contact_id")
    voucher_code = data.get("voucher_code")
    
    if contact_id and voucher_code:
        from app.models.auth import PromoContact, InviteLog
        contact = PromoContact.query.filter_by(id=contact_id, admin_id=current_user.id).first()
        if contact:
            contact.assigned_voucher = voucher_code
            
            # Log it in the InviteLog so it shows up on the Security Dashboard
            invite = InviteLog(
                sender_id=current_user.id,
                recipient_phone=contact.whatsapp_number,
                program_slug=contact.preferred_slug or "voucher_promo",
                invite_type=f"Voucher Promo ({voucher_code})",
                status="Sent"
            )
            db.session.add(invite)
            
            db.session.commit()
            return jsonify({"success": True})
            
    return jsonify({"success": False, "message": "Invalid data"}), 400




@admin_bp.route("/bridge_modules_control", methods=["GET", "POST"], endpoint="bridge_modules_control")
def bridge_modules_control():
    if not is_admin():
        abort(403)
    from app.extensions import db
    from app.models.auth import AuthSubject
    from app.franchisees import (
        BRIDGE_HIDDEN_SLUGS,
        franchise_programme_settings,
        is_franchise_enabled,
        is_global_franchise_bridge_visible,
        set_franchise_programme_enabled,
        set_global_franchise_bridge_visible,
    )

    if request.method == "POST":
        subjects = AuthSubject.query.filter_by(is_active=1).all()
        for subject in subjects:
            # If the checkbox is checked, it means "Show on Bridge" -> is_hidden_on_bridge = False
            # If not checked -> is_hidden_on_bridge = True
            subject.is_hidden_on_bridge = not (f"show_on_bridge_{subject.slug}" in request.form)
            if (subject.slug or "").strip().lower() not in BRIDGE_HIDDEN_SLUGS:
                set_franchise_programme_enabled(
                    subject.slug,
                    f"franchise_enabled_{subject.slug}" in request.form,
                )
        set_global_franchise_bridge_visible("show_global_franchise_on_bridge" in request.form)
        db.session.commit()
        flash("Bridge settings saved successfully.", "success")
        return redirect(url_for("admin_bp.bridge_modules_control"))

    subjects = AuthSubject.query.filter_by(is_active=1).order_by(AuthSubject.sort_order).all()
    explicit = franchise_programme_settings()
    franchise_enabled = {
        subject.slug: is_franchise_enabled(subject.slug, explicit, name=subject.name)
        for subject in subjects
        if (subject.slug or "").strip().lower() not in BRIDGE_HIDDEN_SLUGS
    }
    show_global_franchise = is_global_franchise_bridge_visible()
    return render_template(
        "admin/bridge_modules_control.html",
        subjects=subjects,
        franchise_enabled=franchise_enabled,
        show_global_franchise=show_global_franchise,
        bridge_hidden_slugs=BRIDGE_HIDDEN_SLUGS,
    )

