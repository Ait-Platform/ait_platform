"""Stage 1 browser-only individual PDFs. Read-only; no rendering or document writes."""
from copy import deepcopy
from functools import lru_cache
from hashlib import sha256
from io import BytesIO
import json,uuid
from pathlib import Path
from flask import abort,current_app,jsonify,request,send_file,url_for
from flask_login import current_user
from sqlalchemy import text
from app.extensions import db
from .routes import billing_bp
from . import lease_snapshot as snapshot
from .lease_management import render_pm_template

COMPONENTS={'cover','certificate','core','special_conditions','signature'}


def digest(value):
    result=sha256()
    for chunk in json.JSONEncoder(sort_keys=True,ensure_ascii=False,default=str).iterencode(value):result.update(chunk.encode())
    return result.hexdigest()


@lru_cache(maxsize=1)
def revision():
    root=Path(current_app.root_path);result=sha256()
    for path in (Path(__file__),root/'static/js/lease_browser_pdf_worker.js',root/'static/vendor/lease-pdf-stage1/NOTICE.json'):
        result.update(path.read_bytes())
    return result.hexdigest()


def unchanged_clauses(clauses,expected):
    if digest(clauses)==expected:return True
    def clean(value):
        if isinstance(value,list):return [clean(item) for item in value]
        if isinstance(value,dict):return {key:clean(item) for key,item in value.items() if not (key=='source_modified' and value.get('kind')=='table')}
        return value
    comparable=deepcopy(clauses)
    for clause in comparable:
        if clause.get('imported'):
            clause.pop('block_edits',None);clause['heading_type']='Custom'
            if 'blocks' in clause:clause['blocks']=clean(clause['blocks'])
    # Original complete proposal hash remains the proof; no wording/image/table is omitted.
    return digest(comparable)==expected


def sc_source(context):
    draft=context['lease_draft'];items=draft['items'];marker=items.get('_sc_import_current')
    if not marker:
        from .lease_sc_pdf import current
        entry=current(draft)
        return ({'kind':'filed_sc','id':entry['id'],'sha256':entry['sha256']},None,'filed_pdf') if entry else (None,None,'captured')
    if items.get('_supplementary_conditions',{}).get('mode')!='add':return None,None,'omitted'
    try:identifier=uuid.UUID(marker['document_id'])
    except (KeyError,ValueError,TypeError):abort(409,description='Current SC source identity is invalid.')
    params=dict(id=identifier,d=draft['id'],p=context['property']['id'],u=current_user.id)
    record=db.session.execute(text("""SELECT * FROM bil_lease_document WHERE id=:id AND draft_id=:d
        AND property_id=:p AND manager_id=:u AND item_key='history-special_conditions_import'
        AND state='available' AND verified_at IS NOT NULL"""),params).mappings().first()
    if not record or record['sha256']!=marker.get('source_sha256'):abort(409,description='Current SC source metadata could not be verified.')
    baselines=db.session.execute(text("""SELECT entry->>'proposal_sha256' FROM bil_lease_draft d
        CROSS JOIN LATERAL jsonb_array_elements(COALESCE(d.items->'_sc_import_versions','[]'::jsonb)) entry
        WHERE d.id=:d AND d.property_id=:p AND d.manager_id=:u
        AND entry->>'document_id'=CAST(:id AS text) AND entry->>'source_sha256'=:sha"""),dict(params,sha=record['sha256'])).scalars().all()
    if not baselines or len(set(baselines))!=1 or not baselines[0]:return None,None,'unverified_source_baseline'
    if not unchanged_clauses(items.get('_supplementary_conditions',{}).get('clauses',[]),baselines[0]):return None,None,'saved_edits'
    if record['mime_type']!='application/pdf':return None,record,'unchanged_word_source'
    return {'kind':'imported_sc','id':str(identifier),'sha256':record['sha256']},record,'unchanged_uploaded_pdf'


def conditions_data(context,source,record,reason):
    """Read-only rendering projection; saved clauses and import history stay intact."""
    state=context['states']['special_conditions']
    clauses=state.get('clauses',[])
    if reason=='unchanged_word_source':
        from .lease_storage import retrieve
        from .lease_sc_document import word_blocks,clauses_from
        from zipfile import ZipFile
        payload=retrieve(record)
        # Only the original, verified unchanged import can resolve Word alternatives.
        # No import/save endpoint is called and genuine saved edits use saved blocks.
        with ZipFile(BytesIO(payload)) as archive:
            alternate=b'AlternateContent' in archive.read('word/document.xml')
        if alternate:
            try:clauses=clauses_from(word_blocks(payload))
            except ValueError as error:abort(409,description='The original SC graphic alternatives require review: '+str(error))
    from .lease_sc_blocks import clause_title
    data=dict(omitted=bool(state.get('omitted')),title=state.get('title','SPECIAL CONDITIONS'),clauses=[])
    for index,clause in enumerate(clauses,1):
        saved=dict(clause);saved['display_heading']=clause_title(clause,index) if clause.get('heading') else ''
        data['clauses'].append(saved)
    if reason=='unchanged_word_source':data['source_sha256']=record['sha256']
    if state.get('legacy_conditions'):abort(409,description='Legacy SC requires review before browser PDF generation.')
    return data


def recipe(property_id):
    from .lease_kit import preview_context
    context=preview_context(property_id,pdf=True);key=context['selected_component']
    if key not in COMPONENTS:abort(404)
    if not context['lease_draft']:abort(409,description='Select a saved lease first.')
    state=context['states'][key]
    if not state.get('available'):abort(409,description=state.get('reason','Component unavailable.'))
    data={};source=None;record=None;reason='browser_generation'
    if key=='cover':data={name:context[name] for name in ('debtor_code','premises_name','premises_address','party_blocks')}
    elif key=='certificate':data=dict({name:context[name] for name in ('sections','signing_rows')},review_draft=not context['lease_finalised'])
    elif key=='signature':data={name:context[name] for name in ('debtor_code','signature_rows')}
    elif key=='core':
        core=context['core_master'];source={'kind':'core','sha256':core.get('sha256'),'version':core.get('version')};reason='existing_core_pdf'
    else:
        source,record,reason=sc_source(context)
        if reason=='unverified_source_baseline':abort(409,description='The original SC comparison baseline is unavailable. Existing PDFs and clause edits have been preserved; source reuse requires verification.')
        if not source:data=conditions_data(context,source,record,reason)
    scope={'user':str(current_user.id),'property':property_id,'draft':str(context['lease_draft']['id']),'component':key}
    fingerprint=digest(dict(scope,data=data,source=source,renderer=revision()))
    result=dict(scope=scope,component=key,label=context['selected_label'],fingerprint=fingerprint,data=data,source=source,reason=reason,
        worker_url=url_for('static',filename='js/lease_browser_pdf_worker.js',v=revision()),
        vendor_url=url_for('static',filename='vendor/lease-pdf-stage1/'))
    if source:result['source_url']=url_for('billing_bp.lease_browser_source',property_id=property_id,draft_id=scope['draft'],component=key,fingerprint=fingerprint)
    return context,result,record


def private(response):
    response.headers.update({'Cache-Control':'private, no-store','X-Content-Type-Options':'nosniff','Referrer-Policy':'no-referrer'})
    return response


@billing_bp.get('/billing/leases/property/<int:property_id>/component-pdf',endpoint='lease_browser_component')
@snapshot.endpoint
def component(property_id):
    context,result,_=recipe(property_id)
    context.update(title=result['label']+' — PDF review',back_url=url_for('billing_bp.lease_history',property_id=property_id,draft_id=result['scope']['draft']))
    return private(current_app.make_response(render_pm_template('program_billing/lease_browser_component.html',**context,
        recipe_url=url_for('billing_bp.lease_browser_recipe',property_id=property_id,draft_id=result['scope']['draft'],component=result['component']))))


@billing_bp.get('/billing/leases/property/<int:property_id>/component-pdf.json',endpoint='lease_browser_recipe')
@snapshot.endpoint
def component_recipe(property_id):
    _,result,_=recipe(property_id)
    return private(jsonify(result))


@billing_bp.get('/billing/leases/property/<int:property_id>/component-source.pdf',endpoint='lease_browser_source')
@snapshot.endpoint
def component_source(property_id):
    context,result,record=recipe(property_id)
    if request.args.get('fingerprint')!=result['fingerprint']:abort(409,description='This component changed. Reopen it before reviewing.')
    source=result['source']
    if not source:abort(404)
    if source['kind']=='core':
        from .lease_core_master import read_object,core_for
        core=context['core_master']
        payload=read_object(core,'pdf') if core.get('storage_key') else core_for(context['lease_draft'])
    elif source['kind']=='filed_sc':
        from .lease_sc_pdf import retrieve
        payload,_=retrieve(context['property'],context['lease_draft'])
    else:
        from .lease_storage import retrieve
        payload=retrieve(record)
    if not payload.startswith(b'%PDF-') or sha256(payload).hexdigest()!=source['sha256']:abort(409,description='Stored PDF integrity could not be verified.')
    response=send_file(BytesIO(payload),mimetype='application/pdf',download_name='AIT-Lease-'+result['component']+'.pdf',conditional=False,etag=False,max_age=0)
    response.headers['X-Lease-PDF-SHA256']=source['sha256']
    return private(response)
