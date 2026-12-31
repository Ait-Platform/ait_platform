"""Explicit, atomic multi-resident capture using the existing home-scoped receipt."""
import re

from flask import abort, flash, g, redirect, render_template, request, url_for
from flask_login import current_user
from flask_wtf import FlaskForm
from sqlalchemy.exc import IntegrityError, OperationalError
from wtforms import FieldList, Form, FormField, HiddenField, StringField
from wtforms.validators import Length, Optional

from app.extensions import db
from app.models.retire import utcnow
from app.models.retire_resident import RetirementResident as Resident, RetirementResidentCapture as CaptureReceipt
from . import retire_bp
from .resident_access import resident_access
from .resident_identity import normal_name
from .residents import capture_claim, home_currency, money_value, named_reference_ready, new_capture_token, optional_schema_ready, require_schema

MAX_QUICK_ROWS = 200


class QuickResidentRow(Form):
    first_names = StringField('First Names', filters=[normal_name], validators=[Optional(), Length(max=200)])
    monthly_contribution = StringField('Monthly Contribution', validators=[Optional(), Length(max=32)])


class QuickResidentForm(FlaskForm):
    capture_token = HiddenField()
    capture_currency = HiddenField()
    rows = FieldList(FormField(QuickResidentRow), min_entries=5, max_entries=MAX_QUICK_ROWS)


@retire_bp.route('/organisations/<int:organisation_id>/residents/quick', methods=['GET', 'POST'])
@resident_access
def resident_quick(organisation_id):
    require_schema()
    home = g.retirement_organisation
    _, currency = home_currency(home)
    ready = optional_schema_ready()
    if request.method == 'POST':
        indices = set()
        for key in request.form:
            if not key.startswith('rows-'):
                continue
            match = re.fullmatch(r'rows-(0|[1-9][0-9]{0,2})-(?:first_names|monthly_contribution)', key)
            if not match or len(request.form.getlist(key)) != 1 or int(match.group(1)) >= MAX_QUICK_ROWS:
                abort(400, description='Quick Entry accepts at most 200 indexed rows per Save All. No residents were saved.')
            indices.add(int(match.group(1)))
        if len(indices) > MAX_QUICK_ROWS:
            abort(400, description='Quick Entry accepts at most 200 rows per Save All. No residents were saved.')
        if indices and indices != set(range(max(indices)+1)):
            abort(400, description='Quick Entry row numbering changed. Reload before saving; no residents were saved.')
    form = QuickResidentForm()
    message = None
    if request.method == 'GET':
        form.capture_token.data = new_capture_token(organisation_id, quick=True)
        form.capture_currency.data = currency or ''
    if form.validate_on_submit():
        if not ready:
            abort(503, description='Quick Entry requires the approved optional-resident schema. No residents were saved.')
        nonce = capture_claim(organisation_id, form.capture_token.data, quick=True)
        # resident_access already locks the selected home for POST. Concurrent
        # retries recheck this receipt after that lock; all rows and receipt commit together.
        prior = CaptureReceipt.query.filter_by(request_key=nonce, organisation_id=organisation_id, user_id=current_user.id).first()
        if prior:
            flash('This Quick Entry was already saved. No duplicate residents were created.', 'info')
            return redirect(url_for('retire_bp.resident_register', organisation_id=organisation_id))
        entries = []
        valid = True
        for row in form.rows:
            name = row.form.first_names.data or ''
            supplied = (row.form.monthly_contribution.data or '').strip()
            if not name and not supplied:
                continue
            if not name:
                row.form.first_names.errors.append('First Names is required for this row.')
                valid = False
            try:
                amount = money_value(supplied)
            except ValueError as error:
                row.form.monthly_contribution.errors.append(str(error))
                valid = False
                continue
            if amount is not None and (not currency or form.capture_currency.data != currency):
                row.form.monthly_contribution.errors.append('The home currency is unavailable or changed. Close and reopen Quick Entry before saving an amount.')
                valid = False
            entries.append((name, amount))
        if not entries:
            message = 'Enter at least one resident. Blank rows are ignored.'
            valid = False
        if valid:
            try:
                now = utcnow()
                created = []
                for name, amount in entries:
                    resident = Resident(organisation_id=organisation_id, first_names=name, surname=None,
                        identity_kind='none', demographic_digest=None, monthly_contribution=amount,
                        contribution_currency=currency, status='Active', revision=1,
                        created_at=now, updated_at=now, created_by_user_id=current_user.id, updated_by_user_id=current_user.id)
                    db.session.add(resident)
                    created.append(resident)
                db.session.flush()
                db.session.add(CaptureReceipt(request_key=nonce, organisation_id=organisation_id,
                    resident_id=created[0].id, user_id=current_user.id, created_at=now))
                db.session.commit()
                flash('Saved successfully. '+str(len(created))+' residents added.', 'success')
                return redirect(url_for('retire_bp.resident_register', organisation_id=organisation_id))
            except IntegrityError:
                db.session.rollback()
                abort(409, description='Quick Entry was not saved. Reload the register before retrying; no partial batch was committed.')
            except OperationalError as error:
                db.session.rollback()
                if getattr(error.orig, 'pgcode', None) in ('55P03', '40P01', '40001'):
                    abort(409, description='Another update is in progress. No partial batch was saved; reload and retry.')
                raise
            except Exception:
                db.session.rollback()
                raise
    return render_template('program_retire/resident_quick.html', organisation=home, form=form,
        currency=currency, ready=ready, message=message, max_rows=MAX_QUICK_ROWS,named_references=named_reference_ready())
