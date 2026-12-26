"""Stage 3: immutable browser Full Lease storage; never renders/converts PDFs."""
from contextlib import contextmanager
from copy import deepcopy
from functools import wraps
from hashlib import sha256
from io import BytesIO
import json,re,uuid
from flask import abort,current_app,jsonify,request,send_file,url_for
from flask_login import current_user
from sqlalchemy import text
from werkzeug.exceptions import HTTPException
from app.extensions import db
from .routes import billing_bp
from . import lease_snapshot as snapshot,lease_storage as storage
from . import lease_browser_pdf as browser

ORDER=('cover','certificate','core','special_conditions','signature')
VERSION='pdf-lib-1.17.1-a4-pagination-v4'
KIND='browser_full_lease'
HASH=re.compile(r'^[0-9a-f]{64}$')


def json_errors(function):
    @wraps(function)
    def wrapped(*args,**kwargs):
        try:return function(*args,**kwargs)
        except HTTPException as error:
            db.session.rollback()
            return jsonify(error=error.description),error.code
    return wrapped


def current_manifest(property_id):
    """Mirror the verified Stage 1 input schema without changing its renderer revision."""
    from .lease_kit import preview_context
    from .lease_sc_blocks import clause_title
    if not request.values.get('draft_id'):abort(400,description='Select a saved lease first.')
    context=preview_context(property_id,pdf=True);draft=context['lease_draft']
    if not draft:abort(409,description='Select a saved lease first.')
    scope=dict(user=str(current_user.id),property=property_id,draft=str(draft['id']))
    pairs=[]
    for key in ORDER:
        state=context['states'][key]
        if not state.get('available'):abort(409,description=state.get('reason','A lease component is unavailable.'))
        source=None;data={}
        if key=='cover':data={name:context[name] for name in ('debtor_code','premises_name','premises_address','party_blocks')}
        elif key=='certificate':data={name:context[name] for name in ('sections','signing_rows')}
        elif key=='signature':data={name:context[name] for name in ('debtor_code','signature_rows')}
        elif key=='core':
            core=context['core_master'];source=dict(kind='core',sha256=core.get('sha256'),version=core.get('version'))
        else:
            source,_,reason=browser.sc_source(context)
            if reason=='unverified_source_baseline':abort(409,description='The original SC comparison baseline requires verification.')
            if not source:
                data=dict(omitted=bool(state.get('omitted')),title=state.get('title','SPECIAL CONDITIONS'),clauses=[])
                for index,clause in enumerate(state.get('clauses',[]),1):
                    saved=dict(clause);saved['display_heading']=clause_title(clause,index) if clause.get('heading') else ''
                    data['clauses'].append(saved)
                if state.get('legacy_conditions'):abort(409,description='Legacy SC requires review before PDF storage.')
        fingerprint=browser.digest(dict(scope,component=key,data=data,source=source,renderer=browser.revision()))
        pairs.append([key,fingerprint])
    fingerprint=sha256(json.dumps([VERSION,pairs],ensure_ascii=False,separators=(',',':')).encode()).hexdigest()
    return draft,dict(scope=scope,version=VERSION,components=pairs,fingerprint=fingerprint,max_bytes=storage.MAX_BYTES)


def matching(draft,fingerprint,state):
    return next((entry for entry in reversed(draft['items'].get('_lease_history',{}).get('documents',[]))
        if entry.get('kind')==KIND and entry.get('assembly_fingerprint')==fingerprint and entry.get('state')==state),None)


def record_for(draft,entry):
    return db.session.execute(text("""SELECT * FROM bil_lease_document WHERE id=:id AND draft_id=:d
        AND property_id=:p AND manager_id=:u AND item_key=:kind"""),dict(id=uuid.UUID(entry['id']),d=draft['id'],p=draft['property_id'],u=current_user.id,kind='history-'+KIND)).mappings().first()


def descriptor(draft,entry):
    record=record_for(draft,entry)
    if not record or record['state']!='available' or not record['verified_at'] or record['sha256']!=entry['sha256']:abort(503,description='Stored Full Lease metadata could not be verified. Earlier documents are unchanged.')
    from .lease_history import signer
    token=signer().dumps(dict(kind='document',draft_id=str(draft['id']),property_id=draft['property_id'],version=draft['version'],document_id=entry['id'],sha256=record['sha256'],nonce=str(uuid.uuid4())))
    return dict(id=entry['id'],sha256=record['sha256'],size=record['size_bytes'],pages=entry['pages'],sections=entry['sections'],
        file_url=url_for('billing_bp.lease_full_document_file',property_id=draft['property_id'],document_id=entry['id'],draft_id=draft['id'],component='cover',fingerprint=entry['assembly_fingerprint']),
        email_url=url_for('billing_bp.lease_document_email',property_id=draft['property_id'],draft_id=draft['id'],document_token=token))


def state_response(draft,manifest):
    entry=matching(draft,manifest['fingerprint'],'available')
    return dict(manifest,stored=bool(entry),pending=bool(matching(draft,manifest['fingerprint'],'pending')),
        document=descriptor(draft,entry) if entry else None)


@contextmanager
def upload_slot(manifest):
    """Separate transaction keeps its advisory lock across existing storage commits."""
    identity=json.dumps([manifest['scope'],manifest['fingerprint']],sort_keys=True)
    key=int.from_bytes(sha256(('ait-browser-full-lease:'+identity).encode()).digest()[:8],'big',signed=True)
    # No writes have occurred; release read/row locks before acquiring coordination.
    db.session.rollback()
    with db.engine.begin() as connection:
        if not connection.execute(text('SELECT pg_try_advisory_xact_lock(:key)'),dict(key=key)).scalar_one():
            abort(409,description='This Full Lease is being stored. Retry after the current upload finishes.')
        yield


def validate_pdf(payload,manifest):
    from pypdf import PdfReader
    try:
        reader=PdfReader(BytesIO(payload))
        if reader.is_encrypted:raise ValueError()
        count=len(reader.pages)
        if not 0<count<=1000 or type(manifest.get('pages')) is not int or count!=manifest['pages']:raise ValueError()
        sections=manifest.get('sections')
        if not isinstance(sections,list) or len(sections)!=5:raise ValueError()
        end=0
        for key,section in zip(ORDER,sections):
            if section.get('component')!=key or type(section.get('start')) is not int or type(section.get('end')) is not int or section['start']!=end+1 or section['end']<section['start'] or not HASH.fullmatch(str(section.get('sha256',''))):raise ValueError()
            end=section['end']
        if end!=count:raise ValueError()
    except Exception:abort(400,description='The uploaded PDF page count or five-component manifest is invalid. No document was published.')


def resume_pending(draft,manifest,payload=None):
    """Reconcile only this feature's scoped pending attempt, never historical originals."""
    from . import lease_history as history
    entry=matching(draft,manifest['fingerprint'],'pending')
    if not entry:return False
    record=record_for(draft,entry)
    if not record or record['state'] not in ('pending','available') or record['sha256']!=entry['sha256']:abort(409,description='The pending Full Lease metadata requires review.')
    try:verified=storage.retrieve(record)
    except Exception as error:
        code=getattr(error,'response',{}).get('Error',{}).get('Code','')
        if code not in ('NoSuchKey','404','NotFound'):
            current_app.logger.warning('Browser Full Lease pending retrieval unconfirmed error=%s',type(error).__name__)
            abort(503,description='Pending storage could not be verified. Retry without creating another document.')
        if record['state']!='pending':abort(503,description='A published document object is unavailable. Its metadata and previous PDFs were preserved.')
        if payload is None:return False
        if sha256(payload).hexdigest()!=record['sha256']:
            # A missing object and changed bytes cannot overwrite its reserved immutable key.
            # Retain the failed attempt, then permit a new immutable version.
            db.session.execute(text("UPDATE bil_lease_document SET state='failed' WHERE id=:id AND state='pending'"),dict(id=record['id']))
            items=deepcopy(draft['items'])
            next(row for row in items['_lease_history']['documents'] if row['id']==entry['id'])['state']='failed'
            history.update_locked(draft,items)
            return False
        try:
            storage.upload(record['storage_key'],payload,'application/pdf');verified=storage.retrieve(record)
        except Exception as failure:
            current_app.logger.warning('Browser Full Lease pending upload unconfirmed error=%s',type(failure).__name__)
            abort(503,description='Storage was not confirmed. The pending attempt and earlier PDFs are preserved.')
    validate_pdf(verified,entry)
    if sha256(verified).hexdigest()!=entry['sha256']:abort(409,description='The pending PDF checksum did not match.')
    items=deepcopy(draft['items'])
    next(row for row in items['_lease_history']['documents'] if row['id']==entry['id'])['state']='available'
    db.session.execute(text("UPDATE bil_lease_document SET state='available',verified_at=now() WHERE id=:id AND state IN ('pending','available')"),dict(id=record['id']))
    history.update_locked(draft,items)
    return True


@billing_bp.route('/billing/leases/property/<int:property_id>/full-lease.json',methods=['GET','POST'],endpoint='lease_full_document')
@snapshot.endpoint
@json_errors
def full_document(property_id):
    request.max_content_length=storage.MAX_BYTES+1024*1024
    draft,manifest=current_manifest(property_id)
    if request.method=='GET':return jsonify(state_response(draft,manifest))
    if request.form.get('fingerprint')!=manifest['fingerprint']:abort(409,description='The lease changed. Reopen Output before storing it.')
    payload=None;submitted=None
    upload=request.files.get('pdf')
    if upload is not None:
        if len(request.form.get('manifest',''))>65536:abort(400,description='PDF manifest exceeds the supported size.')
        try:submitted=json.loads(request.form.get('manifest',''))
        except (ValueError,TypeError):abort(400,description='The PDF manifest is invalid.')
        if not isinstance(submitted,dict) or submitted.get('version')!=VERSION or submitted.get('components')!=manifest['components'] or submitted.get('fingerprint')!=manifest['fingerprint']:abort(409,description='The uploaded PDF does not identify the current components.')
        payload=upload.stream.read(storage.MAX_BYTES+1)
        if not 0<len(payload)<=storage.MAX_BYTES:abort(413,description='The completed PDF exceeds the existing 10 MiB storage limit. No limit was increased and earlier PDFs are unchanged.')
        if not payload.startswith(b'%PDF-') or sha256(payload).hexdigest()!=request.form.get('sha256'):abort(400,description='The PDF bytes or checksum are invalid.')
        validate_pdf(payload,submitted)
    elif request.form.get('action')!='confirm_pending':abort(400,description='Choose the completed browser PDF to store.')
    from . import lease_history as history
    with upload_slot(manifest):
        # Reauthorise and recompute after waiting. Only full draft rows enter Save.
        _,fresh=current_manifest(property_id)
        if fresh['fingerprint']!=manifest['fingerprint']:abort(409,description='The lease changed before storage started.')
        draft=history.locked(property_id,manifest['scope']['draft'])
        if not matching(draft,manifest['fingerprint'],'available'):
            resumed=resume_pending(draft,manifest,payload)
            if not resumed:
                if payload is None:return jsonify(dict(manifest,stored=False,needs_upload=True))
                draft=history.locked(property_id,manifest['scope']['draft'])
                history.store(draft,KIND,'AIT-Full-Lease-Agreement.pdf','application/pdf',payload,
                    dict(assembly_fingerprint=manifest['fingerprint'],assembly_version=VERSION,components=manifest['components'],
                         pages=submitted['pages'],sections=submitted['sections'],visual_review='pending'),continuation=True)
        draft=history.locked(property_id,manifest['scope']['draft'])
        _,fresh=current_manifest(property_id)
        if fresh['fingerprint']!=manifest['fingerprint']:abort(409,description='The lease changed during storage. The saved historical PDF is preserved; reopen Output for the current document.')
        result=state_response(draft,manifest)
        if not result['stored']:abort(503,description='Storage publication was not confirmed. Earlier PDFs are unchanged.')
        return jsonify(dict(result,message='Stored successfully'))


@billing_bp.get('/billing/leases/property/<int:property_id>/full-lease/<uuid:document_id>.pdf',endpoint='lease_full_document_file')
@snapshot.endpoint
@json_errors
def full_document_file(property_id,document_id):
    draft,manifest=current_manifest(property_id)
    entry=matching(draft,manifest['fingerprint'],'available')
    if not entry or entry['id']!=str(document_id) or request.args.get('fingerprint')!=manifest['fingerprint']:abort(409,description='This stored PDF is not the current lease. Reopen Output; previous PDFs remain in history.')
    from .lease_history import document
    row,_,payload=document(draft,document_id)
    if row['item_key']!='history-'+KIND:abort(404)
    response=send_file(BytesIO(payload),mimetype='application/pdf',download_name=row['filename'],as_attachment=request.args.get('download')=='1',conditional=False,etag=False,max_age=0)
    response.headers['X-Lease-PDF-SHA256']=row['sha256']
    return response


@billing_bp.after_request
def private_full_document(response):
    if request.endpoint in ('billing_bp.lease_full_document','billing_bp.lease_full_document_file'):
        if not response.is_json and (response.status_code>=400 or 300<=response.status_code<400):
            code=401 if 300<=response.status_code<400 else response.status_code
            detail={400:'The request or security token is invalid. Reopen Output.',401:'Sign in again before opening this lease.',403:'This lease is not available to your account.',404:'The selected lease or document is unavailable.',409:'The lease or pending storage changed. Reopen Output.',413:'The completed PDF exceeds the existing 10 MiB upload limit.',503:'Document storage is unavailable or unconfirmed. Earlier PDFs are unchanged.'}
            response=current_app.make_response((jsonify(error=detail.get(code,'The document operation was not confirmed. Earlier PDFs are unchanged.')),code))
        response.headers.update({'Cache-Control':'private, no-store','X-Content-Type-Options':'nosniff','Referrer-Policy':'no-referrer'})
    return response
