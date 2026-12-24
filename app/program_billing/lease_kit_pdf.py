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
    from flask import current_app
    from jinja2 import ChoiceLoader,FileSystemLoader
    import tempfile,base64
    env=current_app.jinja_env.overlay(loader=ChoiceLoader([current_app.jinja_env.loader,FileSystemLoader(str(Path(current_app.root_path).parent/'templates'))]))
    template=env.get_template('program_billing/lease_kit_pdf.html')
    arguments=dict(context,pdf_component=component,review_notice=REVIEW)
    images={};identifiers={};fetched=set();failures=[]
    if sys.platform!='win32':
        from .lease_sc_blocks import legal_blocks
        def image_reference(block):
            mime=block.get('mime');data=block.get('data','')
            if mime not in ('image/png','image/jpeg') or len(data)>24*1024*1024 or not re.fullmatch(r'[A-Za-z0-9+/=\r\n]+',data):raise ValueError('Invalid saved SC image.')
            identity=(mime,data)
            if identity not in identifiers:
                url='https://ait-lease-images.invalid/'+str(len(identifiers)+1)
                identifiers[identity]=url;images[url]=block
            return identifiers[identity]
        arguments['legal_blocks']=lambda values:legal_blocks(values,image_reference)
    html=template.render(**arguments)
    names=('lease_kit.css','lease_certificate.css') if component=='certificate' else ('lease_kit.css',)
    css='\n'.join((Path(current_app.root_path)/'static/css'/name).read_text(encoding='utf-8') for name in names)
    if sys.platform=='win32':
        from app.utils.pdf_render import html_to_pdf_bytes
        fallback_css='@media print { #approved-certificate .certificate-page footer { display:block !important; position:static !important; margin-top:6mm; text-align:right; } }'
        html=html.replace('<style>','<style>'+css+'\n'+fallback_css+'\n',1)
        payload=html_to_pdf_bytes(html)
        if target is None:return stable_review_pdf(payload)
        Path(target).write_bytes(payload);return None
    from weasyprint import HTML,CSS
    def no_resources(url):
        # Only saved images registered by this render can resolve; no network/file access.
        block=images.get(url)
        if block is None:
            failures.append('unregistered resource');raise ValueError('External PDF resources are disabled')
        try:
            data=base64.b64decode(block['data'].replace('\r','').replace('\n',''),validate=True)
            from PIL import Image
            with Image.open(BytesIO(data)) as picture:
                if picture.format not in ('PNG','JPEG') or picture.width*picture.height>20000000:raise ValueError('Unsupported saved image.')
                picture.verify()
        except Exception:
            failures.append('invalid saved image');raise
        fetched.add(url)
        return {'string':data,'mime_type':block['mime']}
    with tempfile.TemporaryDirectory(prefix='lease-images-',dir=scratch) as cache:
        result=HTML(string=html,url_fetcher=no_resources).write_pdf(target=target,stylesheets=[CSS(string=css)],cache=cache)
    if failures or fetched!=set(images):raise ValueError('Saved SC images could not all be rendered; no partial PDF was published.')
    return stable_review_pdf(result) if target is None else None


def compiled_presentation(payload,cover_pages,target=None,sections=None):
    """Clean only administrative text in an assembled copy, then paginate once.

    Source objects remain untouched. Graphics/images are excluded from redaction;
    a new footer band keeps pagination clear of uploaded content and maps.
    """
    import fitz
    owned=not isinstance(payload,fitz.Document)
    document=fitz.open(stream=payload,filetype='pdf') if owned else payload
    for index,page in enumerate(document):
        if page.rotation:page.remove_rotation()
        textpage=page.get_textpage(flags=fitz.TEXTFLAGS_DICT & ~fitz.TEXT_PRESERVE_IMAGES)
        raw_blocks=page.get_text('dict',textpage=textpage)['blocks']
        protected=any(section['source']=='special_conditions' and section['start']<=index+1<=section['end'] for section in (sections or []))
        replacements=[]
        introduction="For the owner's final review. This Core forms part of the AIT Lease Kit and uses the Lease Certificate for the agreed particulars. Read it with the separate final-review decision register. It is not approved for signature or issue."
        if not protected:
            for block in raw_blocks:
                lines=block.get('lines',[])
                value=' '.join(''.join(span['text'] for span in line['spans']).strip() for line in lines)
                if ' '.join(value.split())==introduction:
                    box=fitz.Rect(block['bbox']);page.add_redact_annot(box,fill=None,cross_out=False)
                    replacements.append((box,'This Core forms part of the AIT Lease Kit and uses the Lease Certificate for the agreed particulars.',lines[0]['spans'][0]['size']))
            # Exact non-contractual preface labels in the approved review source.
            for phrase in ("For the owner's final review.",
                    'Read it with the separate final-review decision register.',
                    'It is not approved for signature or issue.'):
                for box in page.search_for(phrase,textpage=textpage):page.add_redact_annot(box,fill=None,cross_out=False)
        for block in raw_blocks:
            for line in block.get('lines',[]):
                value=''.join(span['text'] for span in line['spans']).strip()
                box=fitz.Rect(line['bbox'])
                margin=box.y1<65 or box.y0>page.rect.height-65
                administrative=bool(re.fullmatch(r'DRAFT(?:\s*[-—|]\s*FOR REVIEW ONLY(?:\s*[-—|]\s*NOT FOR SIGNATURE OR ISSUANCE)?)?',value,re.I))
                administrative=administrative or value=='Final review draft'
                if not protected and value=='AIT Residential Core Lease Agreement':
                    for word in page.get_text('words',textpage=textpage):
                        if word[4]=='AIT' and fitz.Rect(word[:4]).intersects(box):page.add_redact_annot(fitz.Rect(word[:4]),fill=None,cross_out=False)
                administrative=administrative or bool(re.fullmatch(r'Powered by AIT(?: Standard Lease| \| PROPERTY MANAGEMENT)?',value,re.I))
                administrative=administrative or bool(re.fullmatch(r'(?:Draft (?:ID|reference|version)|Internal (?:reference|draft ID)|Development label)\s*[:#]\s*.+',value,re.I))
                administrative=administrative or (margin and bool(re.fullmatch(r'AIT Residential Core \| FINAL REVIEW',value,re.I)))
                pagination=margin and bool(re.fullmatch(r'(?:(?:Final review\s*\|\s*)?Page\s+\d+(?:\s*(?:of|/)\s*\d+)?|\d+\s*(?:of|/)\s*\d+)',value,re.I))
                pagination=pagination or (box.y0>page.rect.height-35 and box.x0>page.rect.width*.25 and bool(re.fullmatch(r'\d+',value)))
                if (administrative and not protected) or pagination:page.add_redact_annot(box,fill=None,cross_out=False)
        page.apply_redactions(images=0,graphics=0,text=0)
        for box,value,size in replacements:page.insert_textbox(box,value,fontname='helv',fontsize=size)
        # Extend the bottom in PDF coordinates; the top/content origin is unchanged.
        # Retain the existing page objects, links and resources instead of copying them again.
        crop=page.cropbox;media=page.mediabox;bottom=media.y1-crop.y1-28
        page.set_mediabox(fitz.Rect(media.x0,min(media.y0,bottom),media.x1,media.y1))
        page.set_cropbox(fitz.Rect(crop.x0,crop.y0,crop.x1,crop.y1+28))
        width,height=page.rect.width,page.rect.height
        if index==0:page.insert_text((36,height-11),'Powered by AIT',fontsize=9,fontname='helv',color=(.2,.2,.2))
        label='Page '+str(index+1)+' of '+str(len(document))
        text_width=fitz.get_text_length(label,fontname='helv',fontsize=9)
        page.insert_text(((width-text_width)/2,height-11),label,fontsize=9,fontname='helv',color=(.2,.2,.2))
        del textpage,raw_blocks
    metadata=document.metadata;metadata.update(title='Agreement of Lease',creationDate='',modDate='')
    document.set_metadata(metadata)
    try:
        if target is not None:document.save(target,garbage=2,deflate=True,no_new_id=True);return None
        return document.tobytes(garbage=2,deflate=True,no_new_id=True)
    finally:
        if owned:document.close()



def render_pdf(component,context,target,scratch):
    """Render one component at a time and assemble one native PDF resource tree."""
    import fitz
    from .lease_core_master import core_for,read_object
    from .lease_pdf_runtime import stage
    draft=context.get('lease_draft');items=draft['items'] if draft else {}
    filed=bool(items.get('_sc_pdf_current') and not items.get('_sc_import_current'))
    def core_payload():
        resolved=context.get('core_master')
        return read_object(resolved,'pdf') if isinstance(resolved,dict) and resolved.get('storage_key') else core_for(draft)
    def part(key,path):
        with stage(context,key+'.render'):
            if key=='core':Path(path).write_bytes(core_payload())
            elif key=='special_conditions' and filed:
                from .lease_sc_pdf import retrieve
                payload,_=retrieve(context['property'],draft);Path(path).write_bytes(payload)
            else:html_pdf(key,context,target=path,scratch=scratch)
    if component in ('lease','special_conditions') and not filed and context['states']['special_conditions'].get('legacy_conditions'):raise ValueError('Legacy Supplementary Conditions require review before assembly')
    if component!='lease':part(component,target);return
    sections=[];outlines=[]
    with fitz.open() as document:
        for key in ('cover','certificate','core','special_conditions','signature'):
            path=Path(scratch)/(key+'.pdf');part(key,path)
            with stage(context,key+'.merge'):
                with fitz.open(path) as source:
                    if source.needs_pass or not source.is_pdf or source.page_count<1:raise ValueError('Invalid lease component PDF.')
                    start=document.page_count+1
                    expected_pages=source.page_count
                    document.insert_pdf(source)
                    if document.page_count!=start-1+expected_pages:raise ValueError('A lease component was not completely merged.')
                    outlines.append([1,dict(cover='Cover',certificate='Certificate',core='Core Lease',special_conditions='Special Conditions',signature='Signatures')[key],start])
                    outlines.extend([level+1,title,page+start-1 if page>0 else -1] for level,title,page in source.get_toc())
                sections.append(dict(source=key,start=start,end=document.page_count))
            if key=='special_conditions' and not filed and items.get('_map_annexures'):
                from .lease_map_annexure import compiled
                for payload in compiled(context):
                    with stage(context,'annexure.merge'):
                        with fitz.open(stream=payload,filetype='pdf') as source:document.insert_pdf(source)
                sections[-1]['end']=document.page_count
        document.set_toc(outlines);context['_full_lease_sections']=sections
        with stage(context,'paginate',pages=document.page_count):compiled_presentation(document,0,target=target,sections=sections)


def build_pdf(component,context):
    """Compatibility callers receive the same validated private artifact as Open PDF."""
    from .lease_pdf_artifact import get
    return get(context,component).path.read_bytes()
