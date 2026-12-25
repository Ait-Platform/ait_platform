"""Read-only, in-memory text view of the selected property's verified uploaded Word master."""
from io import BytesIO
from zipfile import ZipFile,BadZipFile
import re
from lxml import etree as ET
from flask import abort,request
from app.program_billing.routes import billing_bp
from app.program_billing import lease_snapshot as snapshot
from app.program_billing.lease_management import render_pm_template
from app.program_billing.lease_merge import W
from .lease_pdf_runtime import bounded_pdf_request


def paragraph_text(paragraph):
    parts=[]
    for node in paragraph.iter():
        if node.tag=='{'+W+'}t':parts.append(node.text or '')
        elif node.tag=='{'+W+'}tab':parts.append('\t')
        elif node.tag in ('{'+W+'}br','{'+W+'}cr'):parts.append('\n')
    return ''.join(parts)


def extract_blocks(payload):
    """Extract body paragraphs and table rows in XML order, including nested tables."""
    with ZipFile(BytesIO(payload)) as archive:
        document=ET.fromstring(archive.read('word/document.xml'),
            parser=ET.XMLParser(resolve_entities=False,no_network=True))
    body=document.find('{'+W+'}body')
    if body is None:raise ValueError('Missing Word document body.')
    def blocks(parent):
        result=[]
        for child in parent:
            if child.tag=='{'+W+'}p':
                text=paragraph_text(child)
                style=child.find('./{'+W+'}pPr/{'+W+'}pStyle')
                name=style.get('{'+W+'}val','') if style is not None else ''
                heading=bool(re.match(r'(?i)heading[1-6]$',name) or name.lower()=='title' or re.match(r'^PART [ABC]\b',text))
                before=child.find('./{'+W+'}pPr/{'+W+'}pageBreakBefore')
                if before is not None and before.get('{'+W+'}val','1') not in ('0','false','off'):
                    result.append({'kind':'page_break'})
                # Only explicit page breaks, not cached lastRenderedPageBreak markers.
                segments=['']
                for node in child.iter():
                    if node.tag=='{'+W+'}t':segments[-1]+=node.text or ''
                    elif node.tag=='{'+W+'}tab':segments[-1]+='\t'
                    elif node.tag=='{'+W+'}br' and node.get('{'+W+'}type')=='page':segments.append('')
                    elif node.tag in ('{'+W+'}br','{'+W+'}cr'):segments[-1]+='\n'
                for index,segment in enumerate(segments):
                    if index:result.append({'kind':'page_break'})
                    result.append({'kind':'heading' if heading else 'paragraph','text':segment})
                section=child.find('./{'+W+'}pPr/{'+W+'}sectPr')
                if section is not None:
                    kind=section.find('{'+W+'}type')
                    if kind is None or kind.get('{'+W+'}val') in ('nextPage','oddPage','evenPage'):
                        result.append({'kind':'page_break'})
            elif child.tag=='{'+W+'}tbl':
                rows=[]
                for row in child.findall('{'+W+'}tr'):
                    cells=[]
                    for cell in row.findall('{'+W+'}tc'):
                        cells.append(blocks(cell))
                    rows.append(cells)
                result.append({'kind':'table','rows':rows})
            elif child.tag in ('{'+W+'}sdt','{'+W+'}sdtContent','{'+W+'}customXml'):
                result.extend(blocks(child))
        return result
    return blocks(body)


def merged_preview(items,master,sha256):
    """Merge exact recognised tokens only; never insert a Stage 5 schedule/cover."""
    from app.program_billing import lease_workflow as workflow
    from app.program_billing.lease_merge import TOKEN,merge_draft_docx
    tokens=set()
    with ZipFile(BytesIO(master)) as archive:
        for name in archive.namelist():
            if name.startswith('word/') and name.endswith('.xml'):
                root=ET.fromstring(archive.read(name),parser=ET.XMLParser(resolve_entities=False,no_network=True))
                if any('MERGEFIELD' in (node.text or '').upper() for node in root.iter('{'+W+'}instrText')) or any(
                    'MERGEFIELD' in node.get('{'+W+'}instr','').upper() for node in root.iter('{'+W+'}fldSimple')):
                    raise ValueError('Native Word merge fields require a reviewed mapping.')
                for paragraph in root.iter('{'+W+'}p'):
                    tokens.update(TOKEN.findall(''.join(node.text or '' for node in paragraph.iter('{'+W+'}t'))))
    values=workflow.stage5_placeholder_values(items)
    supplied={token:value for token,value in values.items() if token in tokens and isinstance(value,str)
        and value.strip().strip('_') and not TOKEN.search(value)}
    if not tokens:return master
    return merge_draft_docx(master,supplied,approved_sha256=sha256,preview_only=True)['docx']


def block_text(block):
    if block['kind']=='table':return '\n'.join(block_text(b) for row in block['rows'] for cell in row for b in cell)
    return block.get('text','')


def placeholder_sources():
    from app.program_billing import lease_workflow as workflow
    sources={
        '[S1 LEGAL LANDLORD(S)]':('parties','_contracting_lessors.identities'),
        '[LANDLORD SIGNATORY NAME AND CAPACITY]':('parties','_parties.lessor.signatory_name / signatory_identity_number / signatory_capacity'),
        '[S1 LEGAL TENANT]':('parties','_parties.lessees[].legal_name'),
        '[TENANT REGISTRATION OR ID]':('parties','_parties.lessees[].identity_number'),
        '[TENANT SIGNATORY NAME AND CAPACITY]':('parties','_parties.lessees[].party_type / signatory_name / signatory_identity_number / signatory_capacity'),
        '[S1 LANDLORD SERVICE ADDRESS AND CONTACT PARTICULARS]':('parties','_parties.lessor.service_address / email / phone'),
        '[S1 TENANT SERVICE ADDRESS AND CONTACT PARTICULARS]':('parties','_parties.lessees[].address / email / phone'),
    }
    sources.update({token:('parties','_parties.signatures.'+key) for token,key in workflow.SIGNATURE_TOKENS.items()})
    sources.update({token:('premises','_premises.'+key) for token,key in workflow.PREMISES_TOKENS.items()})
    sources.update({token:('period',key+'.value') for token,key in workflow.PERIOD_TOKENS.items()})
    sources.update({token:('amounts','_amounts.'+key) for token,key in workflow.FINANCIAL_TOKENS.items()})
    sources.update({token:('amounts','_banking_utilities.'+key) for token,key in zip(workflow.ANCILLARY_TOKENS,
        ('utility_allocation_method','utility_references / utility_no_references_reason','bank_name / branch_name / branch_code / account_holder / account_type / account_number / swift'))})
    return sources


def logical_pages(blocks,source_blocks):
    """Section-based logical pages, never asserted to be Microsoft Word pages."""
    from app.program_billing.lease_merge import TOKEN
    from collections import Counter
    # Uploaded previews add no cover, schedule or notice to the source body.
    if len(blocks)!=len(source_blocks):raise ValueError('Master/merged document structure does not align.')
    annotated=[]
    for block,source in zip(blocks,source_blocks):
        annotated.append((block,TOKEN.findall(block_text(source))))
    pages=[];current=[];tokens=[]
    def finish():
        if current and any(block_text(b).strip() for b in current):
            title=next((b['text'] for b in current if b['kind']=='heading'),'Lease particulars')
            pages.append({'blocks':list(current),'title':title,'tokens':dict(Counter(tokens))})
        current.clear();tokens.clear()
    for block,found in annotated:
        if block['kind']=='page_break':finish();continue
        if block['kind']=='heading' and any(b['kind']!='heading' and not b.get('preview_notice') and block_text(b).strip() for b in current):finish()
        current.append(block);tokens.extend(found)
    finish()
    return pages


def prepared_document(property_id,draft,master_id=None):
    from app.program_billing import lease_property_master as masters,lease_storage as storage
    from app.extensions import db
    from sqlalchemy import text
    from flask import current_app
    reason=masters.readiness()
    if reason:abort(503,description=reason)
    query="SELECT * FROM bil_property_lease_master WHERE property_id=:p AND state='available' AND verified_at IS NOT NULL"
    params={'p':property_id}
    if master_id:
        from uuid import UUID
        try:params['id']=UUID(str(master_id))
        except (ValueError,TypeError):abort(404)
        query+=' AND id=:id'
    record=db.session.execute(text(query+' ORDER BY version DESC LIMIT 1'),params).mappings().first()
    if record is None:abort(503,description='No verified uploaded master is available for this property. Upload and verify a master before viewing.')
    try:
        master=storage.retrieve_master(record)
        return record,merged_preview(draft['items'],master,record['sha256'])
    except Exception as error:
        current_app.logger.warning('Property master preview failed error=%s',type(error).__name__)
        abort(503,description='The verified property master could not be retrieved, integrity-checked or displayed. No Stage 5 fallback was used.')


@billing_bp.get('/billing/leases/property/<int:property_id>/view',endpoint='lease_live_view')
@snapshot.endpoint
def view(property_id):
    from app.program_billing import lease_workflow as workflow
    if request.args.get('existing')!='1':
        from app.program_billing.lease_kit import view as kit_view
        return kit_view(property_id)
    if request.method=='POST':abort(405)
    prop,reason,draft=workflow.selected_context(property_id)
    if reason:abort(503,description=reason)
    if not draft:abort(400,description='Select an existing draft for the existing full lease viewer.')
    if draft['items'].get('_ait_standard'):
        from app.program_billing import lease_standard as standard
        return standard.view(property_id)
    record,output=prepared_document(property_id,draft)
    blocks=extract_blocks(output)
    pages=logical_pages(blocks,blocks)
    from app.program_billing.lease_history import view_token
    token=view_token(draft,'working',output,master_id=str(record['id']))
    return render_pm_template('program_billing/lease_live_view.html',title='View Lease',property=prop,
        lease_draft=draft,lease_blocks=blocks,logical_pages=pages,viewer_only=True,document_token=token)


@billing_bp.after_request
def private_preview(response):
    if request.endpoint in ('billing_bp.lease_live_view','billing_bp.lease_kit_pdf','billing_bp.lease_kit_email','billing_bp.lease_pdf_status','billing_bp.lease_certificate_pdf','billing_bp.lease_certificate_word','billing_bp.lease_certificate_edit','billing_bp.lease_capture_section','billing_bp.lease_property_units','billing_bp.lease_sc_register_import'):
        response.headers['Cache-Control']='private, no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma']='no-cache'
        response.headers['Expires']='0'
        response.headers['X-Content-Type-Options']='nosniff'
        response.headers['Referrer-Policy']='same-origin' if request.endpoint in ('billing_bp.lease_capture_section','billing_bp.lease_certificate_edit','billing_bp.lease_property_units') else 'no-referrer'
    return response


@billing_bp.get('/billing/leases/property/<int:property_id>/generate-pdf',endpoint='lease_pdf_status')
@snapshot.endpoint
def pdf_status(property_id):
    from app.program_billing import lease_workflow as workflow
    prop,reason,draft=workflow.selected_context(property_id)
    if reason:abort(503,description=reason)
    return render_pm_template('program_billing/lease_pdf_status.html',title='Generate PDF',property=prop,lease_draft=draft)


@billing_bp.get('/billing/leases/property/<int:property_id>/certificate.pdf',endpoint='lease_certificate_pdf')
@snapshot.endpoint
def certificate_pdf(property_id):
    from app.program_billing.lease_certificate_view import pdf
    return pdf(property_id)


@billing_bp.get('/billing/leases/property/<int:property_id>/certificate.docx',endpoint='lease_certificate_word')
@snapshot.endpoint
def certificate_word(property_id):
    from app.program_billing.lease_certificate_view import word
    return word(property_id)


@billing_bp.get('/billing/leases/property/<int:property_id>/certificate',endpoint='lease_certificate_edit')
@snapshot.endpoint
def certificate_edit(property_id):
    from app.program_billing.lease_certificate_view import selector
    return selector(property_id)


@billing_bp.route('/billing/leases/property/<int:property_id>/certificate/<section_key>',methods=['GET','POST'],endpoint='lease_capture_section')
@snapshot.endpoint
def capture_section(property_id,section_key):
    from app.program_billing.lease_certificate_view import edit
    return edit(property_id,section_key)


@billing_bp.route('/billing/leases/property/<int:property_id>/units',methods=['GET','POST'],endpoint='lease_property_units')
@snapshot.endpoint
def property_units_endpoint(property_id):
    from flask import flash,jsonify,redirect,url_for
    from flask_login import current_user
    from app.extensions import db
    from app.program_billing import property_units
    snapshot.authorised_property(property_id,request.method=='POST')
    wants_json=(request.headers.get('X-Requested-With')=='fetch' or
                request.accept_mimetypes.best=='application/json')
    if request.method=='GET':
        units=property_units.list_units(property_id,db.session)
        if wants_json:
            return jsonify(ok=True,units=units)
        return redirect(url_for('billing_bp.lease_capture_section',property_id=property_id,section_key='premises',draft_id=request.args.get('draft_id')))
    unit_id=request.form.get('unit_id','').strip() or None
    identifier=request.form.get('unit_identifier','')
    description=request.form.get('unit_description','')
    draft_id=request.form.get('draft_id','').strip() or None
    try:
        saved=property_units.save_unit(property_id,identifier,description,db.session,current_user.id,unit_id=unit_id)
        db.session.commit()
    except LookupError as exc:
        db.session.rollback()
        if wants_json:
            return jsonify(ok=False,error=str(exc)),404
        abort(404)
    except ValueError as exc:
        db.session.rollback()
        if wants_json:
            return jsonify(ok=False,error=str(exc)),400
        flash(str(exc),'error')
        return redirect(url_for('billing_bp.lease_capture_section',property_id=property_id,section_key='premises',draft_id=draft_id))
    units=property_units.list_units(property_id,db.session)
    if wants_json:
        return jsonify(ok=True,unit=saved,units=units)
    flash('Unit saved.','success')
    return redirect(url_for('billing_bp.lease_capture_section',property_id=property_id,section_key='premises',draft_id=draft_id))


@billing_bp.get('/billing/leases/property/<int:property_id>/kit.pdf',endpoint='lease_kit_pdf')
@snapshot.endpoint
@bounded_pdf_request
def kit_pdf(property_id):
    from flask import current_app,send_file
    from werkzeug.exceptions import HTTPException
    from .lease_kit import preview_context
    from .lease_pdf_runtime import stage
    from .lease_pdf_artifact import get
    probe=dict(property={'id':property_id},lease_draft={'id':request.args.get('draft_id','')},selected_component=request.args.get('component','cover'))
    with stage(probe,'context'):context=preview_context(property_id,pdf=True)
    context['_pdf_run_id']=probe['_pdf_run_id']
    component=context['selected_component']
    if not context['states'][component]['available']:
        abort(409,description=context['states'][component].get('reason','Document unavailable.'))
    try:
        artifact=get(context,component)
        # Heading Index/Retry Index retain their explicit path; PDF delivery does not write or rebuild it.
    except HTTPException:raise
    except Exception as error:
        current_app.logger.warning('Lease Kit review PDF failed component=%s error=%s',component,type(error).__name__)
        abort(503,description='The review PDF could not be generated. No lease data or issuance status was changed.')
    response=send_file(artifact.path,mimetype='application/pdf',as_attachment=request.args.get('download')=='1',
        download_name='AIT-Lease-'+component+'-REVIEW.pdf',conditional=False,etag=False,max_age=0)
    response.headers['Cache-Control']='private, no-store, no-cache, must-revalidate, max-age=0'
    response.headers['Pragma']='no-cache'
    response.headers['Expires']='0'
    response.headers['X-Content-Type-Options']='nosniff'
    if component in ('core','lease') and context.get('core_master_version') is not None:
        response.headers['X-Core-Master-Version']=str(context['core_master_version'])
        response.headers['X-Core-Master-SHA256']=str(context.get('core_master_sha256',''))[:12]
        response.headers['X-Core-Master-Mode']='historical' if context.get('core_master_is_historical') else 'current'
    if context['lease_draft']:
        response.headers['X-Lease-PDF-Token']=kit_email_signer().dumps(kit_email_selection(context,artifact=artifact))
    response.headers['X-Lease-PDF-SHA256']=artifact.sha256
    response.headers['X-Lease-PDF-Pages']=str(artifact.pages)
    response.headers['Content-Security-Policy']="frame-ancestors 'self'"
    response.headers['Referrer-Policy']='no-referrer'
    return response


def kit_email_signer():
    from flask import current_app
    from itsdangerous import URLSafeTimedSerializer
    return URLSafeTimedSerializer(current_app.secret_key, salt='lease-kit-review-email')


def kit_email_selection(context,payload=None,artifact=None):
    from hashlib import sha256
    from flask_login import current_user
    result={'property_id':context['property']['id'],'draft_id':str(context['lease_draft']['id']),'version':context['lease_draft'].get('version'),'component':context['selected_component'],'user_id':str(current_user.id),'sha256':artifact.sha256 if artifact else sha256(payload).hexdigest()}
    if artifact:result['artifact_key']=artifact.key
    return result


@billing_bp.post('/billing/leases/property/<int:property_id>/kit/email',endpoint='lease_kit_email')
@snapshot.endpoint
@bounded_pdf_request
def kit_email(property_id):
    from hashlib import sha256
    from flask import current_app,jsonify
    from itsdangerous import BadSignature,SignatureExpired
    from email_validator import validate_email,EmailNotValidError
    from .lease_kit import preview_context
    from .lease_pdf_runtime import stage
    from .lease_pdf_artifact import opened
    probe=dict(property={'id':property_id},lease_draft={'id':request.args.get('draft_id','')},selected_component=request.args.get('component','cover'))
    with stage(probe,'email.context'):context=preview_context(property_id,pdf=True)
    context['_pdf_run_id']=probe['_pdf_run_id']
    component=context['selected_component']
    if not context['states'][component]['available']:
        abort(409,description='The selected review PDF is unavailable.')
    if not context['lease_draft']:abort(409,description='Select a saved lease draft before emailing.')
    try:selection=kit_email_signer().loads(request.form.get('document_token',''),max_age=900)
    except (BadSignature,SignatureExpired):abort(400,description='Reopen the PDF before emailing.')
    try:recipient=validate_email(request.form.get('recipient','').strip(),check_deliverability=False).normalized
    except EmailNotValidError:abort(400,description='Enter a valid recipient email address.')
    message=request.form.get('message','').strip()
    if len(message)>5000:abort(400,description='Keep the message within 5000 characters.')
    if not isinstance(selection,dict):abort(400,description='Reopen the PDF before emailing.')
    with stage(context,'email.artifact'):
        artifact=opened(context,selection)
        payload=artifact.path.read_bytes()
        if sha256(payload).hexdigest()!=artifact.sha256:abort(409,description='The opened PDF could not be verified; no email was sent.')
    from app.utils.mailer import send_standard_report_email
    try:
        accepted=send_standard_report_email(to_email=recipient,subject='AIT Lease Kit - '+context['selected_label']+' - REVIEW ONLY',
            pdf_url='',pdf_bytes=payload,filename='AIT-Lease-'+component+'-REVIEW.pdf',
            message=message,document_label='lease review PDF') is True
    except Exception as error:
        current_app.logger.warning('Lease Kit email submission failed error=%s',type(error).__name__)
        abort(503,description='Email submission was not confirmed. Check before retrying.')
    if not accepted:abort(503,description='Email submission was not confirmed. Check before retrying.')
    return jsonify(message='PDF submitted by email. Delivery is not guaranteed.')


@billing_bp.get('/billing/leases/property/<int:property_id>/special-conditions.docx',endpoint='lease_sc_word')
@snapshot.endpoint
def sc_word(property_id):
    from .lease_sc_export import word
    return word(property_id)


@billing_bp.get('/billing/leases/property/<int:property_id>/special-conditions/files/<uuid:document_id>',endpoint='lease_sc_filed_pdf')
@snapshot.endpoint
def sc_filed_pdf(property_id,document_id):
    prop=snapshot.authorised_property(property_id)
    if not request.args.get('draft_id'):abort(400,description='Select a saved lease draft.')
    snapshot.require_particulars_schema();draft=snapshot.draft_row(property_id,request.args['draft_id'])
    from .lease_sc_pdf import file_response
    return file_response(prop,draft,document_id)


@billing_bp.post('/billing/leases/property/<int:property_id>/special-conditions/import',endpoint='lease_sc_register_import')
@snapshot.endpoint
def sc_register_import(property_id):
    from .lease_sc_register_import import handle
    from flask import jsonify
    from werkzeug.exceptions import HTTPException
    from app.extensions import db
    try:return handle(property_id)
    except HTTPException as error:
        db.session.rollback()
        return jsonify(error=error.description),error.code


# Stage 1 individual browser PDFs register read-only endpoints on the existing blueprint.
from . import lease_browser_pdf  # noqa: E402,F401

# Stage 3 private storage/retrieval for browser-assembled Full Lease PDFs.
from . import lease_full_document  # noqa: E402,F401
