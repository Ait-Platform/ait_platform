"""Preview and explicit in-place SC replacement for the selected Almond MAR014 draft."""
from copy import deepcopy
from datetime import datetime,timezone
from hashlib import sha256
import json,uuid
from flask import abort,current_app,jsonify,request,url_for,flash
from flask_login import current_user
from itsdangerous import URLSafeTimedSerializer,BadSignature
from sqlalchemy import text
from . import lease_snapshot as snapshot,lease_storage as storage
from app.extensions import db


def target(property_id,draft):
    from .almond_context import is_almond
    from .lease_certificate import selected_tenants
    if not draft or not is_almond(db.session,property_id,current_user.id):return False
    parties=selected_tenants(draft['items']);ids=[int(row['tenant_id']) for row in parties if str(row.get('tenant_id','')).isdigit()]
    if not parties or len(ids)!=len(parties):return False
    records=db.session.execute(text("SELECT id,name,to_jsonb(t)->>'customer_code' AS code FROM bil_tenant t WHERE id=ANY(:ids) AND manager_id=:u"),dict(ids=ids,u=current_user.id)).mappings().all()
    return len(records)==1 and len(set(ids))==1 and records[0]['code']=='MAR014' and 'marelise' in records[0]['name'].casefold()


def editable(prop,draft):
    from .lease_kit import is_lease_finalised_or_signed
    from .lease_property_payments import signed
    if not target(prop['id'],draft):abort(404,description='Import SC is restricted to the selected Almond MAR014 lease.')
    if signed(draft) or is_lease_finalised_or_signed(draft['items']):abort(409,description='Signed/finalised conditions remain read-only. Use the existing addendum workflow.')


def handle(property_id):
    request.max_form_memory_size=20*1024*1024
    prop=snapshot.authorised_property(property_id,True);snapshot.require_particulars_schema()
    if not request.form.get('draft_id'):abort(400,description='Select and save the MAR014 lease first.')
    draft=snapshot.draft_row(property_id,request.form['draft_id'],True);editable(prop,draft)
    if request.form.get('version')!=str(draft['version']):abort(409,description='The lease changed. Reopen its SC register before importing.')
    action=request.form.get('action');file=request.files.get('source')
    if action not in ('preview','confirm') or file is None:abort(400,description='Choose a Word (.docx) or PDF source and preview it first.')
    from .lease_sc_document import word_blocks,pdf_blocks,clauses_from
    try:
        filename,extension,mime,payload,digest=storage.validate_upload(file)
        if extension=='.docx':
            from werkzeug.datastructures import FileStorage
            from io import BytesIO
            storage.validate_master(FileStorage(stream=BytesIO(payload),filename=filename))
        clauses=clauses_from(word_blocks(payload) if extension=='.docx' else pdf_blocks(payload))
    except ValueError as error:abort(400,description=str(error))
    except Exception as error:
        current_app.logger.warning('SC source extraction rejected property=%s error=%s',property_id,type(error).__name__)
        abort(400,description='The source cannot be read without potential content loss. Supply a reviewed DOCX or searchable PDF.')
    proposal_hash=sha256(json.dumps(clauses,ensure_ascii=False,sort_keys=True).encode()).hexdigest()
    selection=dict(user=current_user.id,property=property_id,draft=str(draft['id']),version=draft['version'],source=digest,proposal=proposal_hash)
    signer=URLSafeTimedSerializer(current_app.secret_key,salt='pm-almond-sc-register-import-v1')
    current_app.logger.info('SC import request action=%s property=%s draft=%s version=%s source_sha256=%s proposal_sha256=%s',action,property_id,draft['id'],draft['version'],digest,proposal_hash)
    if action=='preview':
        from .lease_supplementary_conditions import legacy_entries
        db.session.rollback()
        return jsonify(draft_id=str(draft['id']),token=signer.dumps(selection),clauses=clauses,existing=draft['items'].get('_supplementary_conditions',{}).get('clauses',[]),legacy=legacy_entries(draft['items']),version=draft['version'],filename=filename,warnings=['Review detected headings, numbering, reading order, tables and images against the source before replacement.']+(['PDF extraction is not OCR. Verify all extracted wording against the original PDF.'] if extension=='.pdf' else []))
    if request.form.get('confirmed')!='yes':abort(400,description='Confirm the reviewed replacement before saving.')
    try:verified=signer.loads(request.form.get('token',''),max_age=900)
    except BadSignature:abort(409,description='The import preview expired. Preview the source again.')
    if verified!=selection:abort(409,description='Source, lease, version or extracted content changed. Preview again.')
    return publish(prop,draft,clauses,filename,extension,mime,payload,digest,proposal_hash)


def publish(prop,draft,clauses,filename,extension,mime,payload,digest,proposal_hash):
    """One selected-row persistence path for register and historical MAR014 imports."""
    property_id=prop['id'];editable(prop,draft)
    if len(draft['items'].get('_sc_import_versions',[]))>=100:abort(409,description='SC import history limit reached. Preserve existing versions before further imports.')
    identifier=uuid.uuid4();key=storage.key_for(property_id,draft['id'],identifier,extension)
    try:storage.upload(key,payload,mime)
    except Exception:abort(503,description='Private source storage could not be confirmed. Existing SC remains unchanged.')
    current_app.logger.info('SC import private source verified property=%s draft=%s source_document=%s',property_id,draft['id'],identifier)
    items=deepcopy(draft['items']);stamp=datetime.now(timezone.utc).isoformat()
    history=dict(imported_at=stamp,base_version=draft['version'],source_sha256=digest,proposal_sha256=proposal_hash,document_id=str(identifier),filename=filename,previous_conditions=deepcopy(items.get('_supplementary_conditions')),previous_source=deepcopy(items.get('_sc_import_current')),previous_pdf=items.get('_sc_pdf_current'))
    items.setdefault('_sc_import_versions',[]).append(history)
    items['_supplementary_conditions']=dict(schema_version=1,mode='add',clauses=clauses)
    items['_sc_import_current']=dict(document_id=str(identifier),source_sha256=digest,imported_at=stamp)
    # All other lease particulars, owners, lessees, core/certificate data and financial links are preserved byte-for-JSON-value.
    db.session.execute(text("""INSERT INTO bil_lease_document(id,draft_id,property_id,manager_id,item_key,storage_key,filename,mime_type,size_bytes,sha256,state,verified_at)
        VALUES(:id,:d,:p,:u,'history-special_conditions_import',:key,:name,:mime,:size,:sha,'available',now())"""),dict(id=identifier,d=draft['id'],p=property_id,u=current_user.id,key=key,name=filename,mime=mime,size=len(payload),sha=digest))
    changed=db.session.execute(text('UPDATE bil_lease_draft SET items=CAST(:items AS jsonb),version=version+1,updated_at=now() WHERE id=:d AND property_id=:p AND manager_id=:u AND version=:v RETURNING id'),dict(items=json.dumps(items),d=draft['id'],p=property_id,u=current_user.id,v=draft['version'])).scalar_one_or_none()
    if changed is None:abort(409,description='The lease changed; no SC replacement was confirmed.')
    stored=db.session.execute(text('SELECT items FROM bil_lease_draft WHERE id=:d AND property_id=:p AND manager_id=:u'),dict(d=draft['id'],p=property_id,u=current_user.id)).scalar_one()
    if stored!=items:abort(409,description='SC persistence could not be confirmed.')
    db.session.commit()
    # A new transaction must see the committed replacement on the same selected row.
    persisted=db.session.execute(text('SELECT items,version FROM bil_lease_draft WHERE id=:d AND property_id=:p AND manager_id=:u'),dict(d=draft['id'],p=property_id,u=current_user.id)).mappings().one()
    if persisted['items'].get('_supplementary_conditions')!=items['_supplementary_conditions'] or persisted['items'].get('_sc_import_current')!=items['_sc_import_current']:
        abort(409,description='The committed SC replacement could not be verified. Reload the selected lease before retrying.')
    current_app.logger.info('SC import committed property=%s draft=%s version=%s source_document=%s proposal_sha256=%s clauses=%s',property_id,draft['id'],persisted['version'],identifier,proposal_hash,len(clauses))
    flash('Imported successfully','success')
    return jsonify(saved=True,draft_id=str(draft['id']),version=persisted['version'],proposal_sha256=proposal_hash,url=url_for('billing_bp.lease_capture_section',property_id=property_id,draft_id=draft['id'],section_key='additional'),message='Imported successfully')
