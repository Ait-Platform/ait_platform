"""Review-only Lease Kit rendering; saved lease/issuance data stays unchanged."""
from copy import deepcopy
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import re
import sys

CORE = Path(__file__).with_name('private_templates') / 'AIT_Residential_Core_Final_Review.pdf'
CORE_BUCKET = 'ait-lease-controlled-private'
CORE_KEY = 'AIT_Residential_Core_Final_Review.pdf'
CORE_SHA256 = '3442a3a250ddd7fde1fabd6040409b338d0bbd302b6014a84073c3c0a196441c'
REVIEW = 'DRAFT \u2014 FOR REVIEW ONLY \u2014 NOT FOR SIGNATURE OR ISSUANCE'


def core_bytes():
    from . import lease_r2
    try:
        data = lease_r2.read_file_from_r2(CORE_KEY, bucket=CORE_BUCKET)
    except Exception:
        # Storage errors may contain signed request details; never expose them.
        raise ValueError('Private Residential Core retrieval is unavailable.') from None
    if not isinstance(data, bytes) or not data.startswith(b'%PDF-'):
        raise ValueError('Residential Core is not a PDF')
    if sha256(data).hexdigest() != CORE_SHA256:
        raise ValueError('Residential Core integrity check failed')
    from pypdf import PdfReader
    try:
        reader = PdfReader(BytesIO(data), strict=True)
        if reader.is_encrypted or len(reader.pages) != 9:
            raise ValueError()
        for page in reader.pages:
            page.get_contents()
    except Exception:
        raise ValueError('Residential Core must be a valid, unencrypted nine-page PDF') from None
    return data


def distinct_parties(parties):
    """Identity-based display grouping only; never merge by name or mutate snapshots."""
    result = []
    def normalized(value):
        return re.sub(r'[^a-z0-9]', '', str(value or '').casefold())
    for party in parties:
        if not isinstance(party, dict):
            continue
        match = None
        for saved in result:
            a, b = normalized(party.get('identity_number')), normalized(saved.get('identity_number'))
            if a and b and a != b:
                continue
            same_register = any(party.get(key) is not None and str(party[key]) == str(saved.get(key))
                                for key in ('tenant_id', 'owner_id'))
            def category(row):
                value = row.get('party_type') or row.get('type')
                if value in ('individual', 'natural_person'):return 'natural'
                if value in ('company', 'juristic_person', 'npc', 'trust'):return 'juristic'
                return value
            kind_a, kind_b = category(party), category(saved)
            if kind_a and kind_b and kind_a != kind_b:
                continue
            if same_register or (a and a == b):
                match = saved
                break
        if match is None:
            result.append(deepcopy(party))
        else:
            for key, value in party.items():
                if not match.get(key) and value:
                    match[key] = deepcopy(value)
    return result


def signature_parties(items):
    from .lease_certificate import selected_tenants
    lessors = distinct_parties(items.get('_contracting_lessors', {}).get('identities', []))
    lessees = distinct_parties(selected_tenants(items))
    representative = items.get('_parties', {}).get('lessor', {})
    if representative.get('representative_confirmation_required'):
        representative = {}
    for party in lessors:
        owner_match = representative.get('owner_id') is not None and str(party.get('owner_id')) == str(representative['owner_id'])
        identity_match = bool(party.get('identity_number') and str(party['identity_number']) == str(representative.get('signatory_identity_number')))
        if owner_match or identity_match:
            for key in ('signatory_name', 'signatory_identity_number', 'signatory_capacity'):
                if not party.get(key) and representative.get(key):
                    party[key] = representative[key]
    return lessors, lessees


def signature_pdf(context):
    """The same saved signing particulars and HTML fragment used by View Lease."""
    return html_pdf('signature', context)


def stable_review_pdf(payload):
    """Remove renderer timestamps without cloning image/resource trees through pypdf."""
    import fitz
    with fitz.open(stream=payload,filetype='pdf') as document:
        metadata=document.metadata;metadata.update(creationDate='',modDate='')
        document.set_metadata(metadata)
        return document.tobytes(garbage=2,deflate=True,no_new_id=True)


def html_pdf(component,context,target=None,scratch=None):
    """Prepare one component; renderer/native heaps live only in its child process."""
    from flask import current_app
    from jinja2 import ChoiceLoader,FileSystemLoader
    from .lease_sc_blocks import legal_blocks
    from .lease_pdf_runtime import run_worker,stage
    import base64,tempfile
    if scratch is None:
        with tempfile.TemporaryDirectory(prefix='ait-lease-component-') as folder:
            path=Path(folder)/'component.pdf';html_pdf(component,context,path,Path(folder))
            if target is not None:Path(target).write_bytes(path.read_bytes());return None
            return path.read_bytes()
    scratch=Path(scratch);images={};identifiers={};image_folder=scratch/(component+'-images');image_folder.mkdir(mode=0o700,exist_ok=True)
    def image_reference(block):
        mime=block.get('mime');data=block.get('data','')
        if mime not in ('image/png','image/jpeg') or len(data)>24*1024*1024 or not re.fullmatch(r'[A-Za-z0-9+/=\r\n]+',data):raise ValueError('Invalid saved SC image.')
        identity=(mime,data)
        if identity not in identifiers:
            number=len(identifiers)+1;path=image_folder/(str(number)+('.png' if mime=='image/png' else '.jpg'))
            with stage(context,component+'.image_decode',image=number):
                # Decode in aligned chunks; do not create a full second copy of every saved image.
                normalized=data.replace('\r','').replace('\n','')
                with path.open('wb') as stream:
                    for offset in range(0,len(normalized),65536):stream.write(base64.b64decode(normalized[offset:offset+65536],validate=True))
                path.chmod(0o600)
            url=path.as_uri() if sys.platform=='win32' else 'https://ait-lease-images.invalid/'+str(number)
            identifiers[identity]=url;images[url]=dict(path=str(path),mime=mime)
        return identifiers[identity]
    env=current_app.jinja_env.overlay(loader=ChoiceLoader([current_app.jinja_env.loader,FileSystemLoader(str(Path(current_app.root_path).parent/'templates'))]))
    arguments=dict(context,pdf_component=component,review_notice=REVIEW,legal_blocks=lambda values:legal_blocks(values,image_reference))
    with stage(context,component+'.prepare_html'):
        html=env.get_template('program_billing/lease_kit_pdf.html').render(**arguments)
        names=('lease_kit.css','lease_certificate.css') if component=='certificate' else ('lease_kit.css',)
        css='\n'.join((Path(current_app.root_path)/'static/css'/name).read_text(encoding='utf-8') for name in names)
        if sys.platform=='win32':
            css+='\n@media print { #approved-certificate .certificate-page footer { display:block !important; position:static !important; margin-top:6mm; text-align:right; } }'
            html=html.replace('<style>','<style>'+css+'\n',1)
        stylesheet=scratch/(component+'.css');stylesheet.write_text(css,encoding='utf-8');stylesheet.chmod(0o600)
        source=scratch/(component+'.html');source.write_text(html,encoding='utf-8');source.chmod(0o600)
    task=dict(kind='html',html=str(source),stylesheets=[str(stylesheet)],target=str(target),images=images,image_cache=str(scratch/(component+'-image-cache')),windows_options={'encoding':'UTF-8','enable-local-file-access':None,'print-media-type':None,'quiet':None,'orientation':'Portrait','margin-top':'10mm','margin-right':'14mm','margin-bottom':'10mm','margin-left':'14mm'})
    del html,arguments,identifiers
    run_worker(context,component+'.render',task,scratch)
    return None


def compiled_presentation(payload,cover_pages,target=None,sections=None):
    """Compatibility entry; the HTTP pipeline paginates in an isolated worker."""
    from .lease_pdf_worker import paginate_document
    return paginate_document(payload,cover_pages,target,sections)


def render_pdf(component,context,target,scratch):
    """Complete and close all component renders before opening the merge process."""
    from .lease_core_master import core_for,read_object
    from .lease_pdf_runtime import run_worker,stage
    draft=context.get('lease_draft');items=draft['items'] if draft else {};scratch=Path(scratch)
    filed=bool(items.get('_sc_pdf_current') and not items.get('_sc_import_current'))
    if component in ('lease','special_conditions') and not filed and context['states']['special_conditions'].get('legacy_conditions'):raise ValueError('Legacy Supplementary Conditions require review before assembly')
    keys=('cover','certificate','core','special_conditions','signature') if component=='lease' else (component,)
    labels=dict(cover='Cover',certificate='Certificate',core='Core Lease',special_conditions='Special Conditions',signature='Signatures');parts=[]
    for key in keys:
        path=scratch/(key+'.pdf') if component=='lease' else Path(target)
        if key=='core':
            with stage(context,'core.retrieve'):
                resolved=context.get('core_master')
                payload=read_object(resolved,'pdf') if isinstance(resolved,dict) and resolved.get('storage_key') else core_for(draft)
                path.write_bytes(payload);del payload
        elif key=='special_conditions' and filed:
            with stage(context,'special_conditions.retrieve'):
                from .lease_sc_pdf import retrieve
                payload,_=retrieve(context['property'],draft);path.write_bytes(payload);del payload
        elif key=='special_conditions' and items.get('_sc_import_current'):
            with stage(context,'special_conditions.source_pdf'):
                from .lease_sc_pdf import imported_source_pdf
                payload=imported_source_pdf(context['property'],draft)
                reused=payload is not None
                if reused:path.write_bytes(payload)
                del payload
            with stage(context,'special_conditions.reuse_pdf' if reused else 'special_conditions.render_saved_edits'):
                if not reused:html_pdf(key,context,target=path,scratch=scratch)
        else:html_pdf(key,context,target=path,scratch=scratch)
        parts.append(dict(component=key,path=str(path),label=labels[key]))
        if key=='special_conditions' and not filed and items.get('_map_annexures'):
            from .lease_map_annexure import source
            if component=='lease':
                for number,entry in enumerate(items['_map_annexures'],1):
                    with stage(context,'annexure.retrieve',annexure=number):payload,mime,_=source(context,entry)
                    original=scratch/('annexure-'+str(number)+'.source');original.write_bytes(payload);del payload
                    annexure=scratch/('annexure-'+str(number)+'.pdf')
                    run_worker(context,'annexure.render',dict(kind='annexure',source=str(original),mime=mime,property_label=context.get('premises_name') or context['property'].get('name',''),cover=str(scratch/('annexure-'+str(number)+'-cover.pdf')),target=str(annexure)),scratch)
                    parts.append(dict(component='special_conditions',path=str(annexure),label='Map Annexure',annexure=True))
    if component!='lease':return
    assembled=scratch/'assembled.pdf'
    result=run_worker(context,'merge',dict(kind='merge',parts=parts,target=str(assembled)),scratch)
    context['_full_lease_sections']=result['sections']
    run_worker(context,'paginate',dict(kind='paginate',source=str(assembled),target=str(target),sections=result['sections']),scratch)


def build_pdf(component,context):
    """Compatibility callers receive the same validated private artifact as Open PDF."""
    from .lease_pdf_artifact import get
    return get(context,component).path.read_bytes()
