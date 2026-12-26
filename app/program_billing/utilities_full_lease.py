"""Utilities adapter for the existing browser Full Lease workflow; no PDF engine."""
from datetime import date
from flask import abort,request,render_template
from flask_login import current_user
from sqlalchemy import text
from app.extensions import db
from . import lease_snapshot as snapshot
from .utilities_output_reports import CATALOG,SOURCES,report_destinations


def page(property_id):
    from .metsoa_setup_safety import property_scope
    property_scope(property_id);prop=dict(snapshot.authorised_property(property_id),manager_id=current_user.id)
    if request.method!='GET':abort(400,description='Use Preview and the existing lease Email action; no report is regenerated on the server.')
    if request.args.get('format')=='pdf':abort(400,description='Preview the Full Lease first. Open, print and save use its verified stored PDF.')
    snapshot.require_particulars_schema()
    rows=db.session.execute(text("""SELECT d.id,d.updated_at,d.items->'_parties' AS parties
        FROM bil_lease_draft d JOIN bil_property p ON p.id=d.property_id AND p.manager_id=d.manager_id
        WHERE d.property_id=:p AND d.manager_id=:u AND p.is_archived=false AND d.status='draft'
        ORDER BY d.updated_at DESC,d.id DESC"""),dict(p=property_id,u=current_user.id)).mappings().all()
    from .lease_certificate import selected_tenants
    choices=[]
    for row in rows:
        parties=selected_tenants({'_parties':row['parties'] or {}})
        names=' / '.join(str(party.get('legal_name') or party.get('name') or '').strip() for party in parties).strip(' /')
        choices.append(dict(id=str(row['id']),label=(names or 'Lease')+' — '+str(row['id'])[:8]+' — '+row['updated_at'].strftime('%d %b %Y')))
    selected=request.args.get('draft_id','')
    if selected and selected not in {row['id'] for row in choices}:abort(404,description='This lease is not available for the selected property and manager.')
    if not selected and len(choices)==1:selected=choices[0]['id']
    error=None
    if request.args.get('preview')=='1' and not selected:error='Select the correct lease before Preview.'
    data=dict(property=prop,source='full_lease',report='full_lease',title='Full Lease Agreement',
        full_lease_output=True,lease_choices=choices,selected_lease=selected,previewed=bool(selected and request.args.get('preview')=='1'),
        catalog=CATALOG,source_labels=SOURCES,all_choices={key:[] for key in SOURCES},choices=[],
        by_month='',date_from='',date_to='',billing_month='',item_id='',recipient_id='',test_report='',recipients=[],
        preview_token='',email_to='',output_filters={},error=error,directory_reports=report_destinations(),save_period_end=date.today().isoformat())
    return render_template('program_billing/utilities_output.html',**data),400 if error else 200
