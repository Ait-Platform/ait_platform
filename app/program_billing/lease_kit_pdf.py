"""Private, review-only Lease Kit PDFs. No persistence or issuance side effects."""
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
    """Drop renderer timestamps so unchanged review PDFs retain an exact email hash."""
    from pypdf import PdfReader, PdfWriter
    reader = PdfReader(BytesIO(payload))
    writer = PdfWriter()
    writer.append(reader)
    if reader.metadata:
        writer.add_metadata({key: str(value) for key, value in reader.metadata.items()
                             if key not in ('/CreationDate', '/ModDate')})
    output = BytesIO()
    writer.write(output)
    return output.getvalue()


def html_pdf(component, context):
    from flask import current_app
    from jinja2 import ChoiceLoader, FileSystemLoader
    env = current_app.jinja_env.overlay(loader=ChoiceLoader([
        current_app.jinja_env.loader,
        FileSystemLoader(str(Path(current_app.root_path).parent / 'templates'))]))
    template = env.get_template('program_billing/lease_kit_pdf.html')
    html = template.render(**dict(context, pdf_component=component, review_notice=REVIEW))
    names = ('lease_kit.css', 'lease_certificate.css') if component == 'certificate' else ('lease_kit.css',)
    css = '\n'.join((Path(current_app.root_path) / 'static/css' / name).read_text(encoding='utf-8') for name in names)
    if sys.platform == 'win32':
        from app.utils.pdf_render import html_to_pdf_bytes
        # Reuse the configured Windows converter; embedded CSS needs no resource fetches.
        fallback_css = '@media print { #approved-certificate .certificate-page footer { display:block !important; position:static !important; margin-top:6mm; text-align:right; } }'
        html = html.replace('<style>', '<style>'+css+'\n'+fallback_css+'\n', 1)
        return stable_review_pdf(html_to_pdf_bytes(html))
    from weasyprint import HTML, CSS
    styles = [CSS(string=css)]
    # SC imports may contain validated embedded PNG/JPEG images; network/file access stays disabled.
    def no_resources(url):
        import base64
        match=re.fullmatch(r'data:(image/(?:png|jpeg));base64,([A-Za-z0-9+/=\r\n]+)',url)
        if not match or len(match[2])>24*1024*1024:raise ValueError('External PDF resources are disabled')
        return {'string':base64.b64decode(match[2],validate=True),'mime_type':match[1]}
    return stable_review_pdf(HTML(string=html, url_fetcher=no_resources).write_pdf(stylesheets=styles))


def compiled_presentation(payload,cover_pages):
    """Clean only administrative text in an assembled copy, then paginate once.

    Source objects remain untouched. Graphics/images are excluded from redaction;
    a new footer band keeps pagination clear of uploaded content and maps.
    """
    import fitz
    document=fitz.open(stream=payload,filetype='pdf')
    for index,page in enumerate(document):
        if page.rotation:page.remove_rotation()
        replacements=[]
        introduction="For the owner's final review. This Core forms part of the AIT Lease Kit and uses the Lease Certificate for the agreed particulars. Read it with the separate final-review decision register. It is not approved for signature or issue."
        for block in page.get_text('dict',flags=fitz.TEXTFLAGS_DICT & ~fitz.TEXT_PRESERVE_IMAGES)['blocks']:
            lines=block.get('lines',[])
            value=' '.join(''.join(span['text'] for span in line['spans']).strip() for line in lines)
            if ' '.join(value.split())==introduction:
                box=fitz.Rect(block['bbox']);page.add_redact_annot(box,fill=None,cross_out=False)
                replacements.append((box,'This Core forms part of the AIT Lease Kit and uses the Lease Certificate for the agreed particulars.',lines[0]['spans'][0]['size']))
        # Exact non-contractual preface labels in the approved review source.
        for phrase in ("For the owner's final review.",
                'Read it with the separate final-review decision register.',
                'It is not approved for signature or issue.'):
            for box in page.search_for(phrase):page.add_redact_annot(box,fill=None,cross_out=False)
        for block in page.get_text('dict',flags=fitz.TEXTFLAGS_DICT & ~fitz.TEXT_PRESERVE_IMAGES)['blocks']:
            for line in block.get('lines',[]):
                value=''.join(span['text'] for span in line['spans']).strip()
                box=fitz.Rect(line['bbox'])
                margin=box.y1<65 or box.y0>page.rect.height-65
                administrative=bool(re.fullmatch(r'DRAFT(?:\s*[-—|]\s*FOR REVIEW ONLY(?:\s*[-—|]\s*NOT FOR SIGNATURE OR ISSUANCE)?)?',value,re.I))
                administrative=administrative or value=='Final review draft'
                if value=='AIT Residential Core Lease Agreement':
                    for word in page.get_text('words'):
                        if word[4]=='AIT' and fitz.Rect(word[:4]).intersects(box):page.add_redact_annot(fitz.Rect(word[:4]),fill=None,cross_out=False)
                administrative=administrative or bool(re.fullmatch(r'Powered by AIT(?: Standard Lease| \| PROPERTY MANAGEMENT)?',value,re.I))
                administrative=administrative or bool(re.fullmatch(r'(?:Draft (?:ID|reference|version)|Internal (?:reference|draft ID)|Development label)\s*[:#]\s*.+',value,re.I))
                administrative=administrative or (margin and bool(re.fullmatch(r'AIT Residential Core \| FINAL REVIEW',value,re.I)))
                pagination=margin and bool(re.fullmatch(r'(?:(?:Final review\s*\|\s*)?Page\s+\d+(?:\s*(?:of|/)\s*\d+)?|\d+\s*(?:of|/)\s*\d+)',value,re.I))
                pagination=pagination or (box.y0>page.rect.height-35 and box.x0>page.rect.width*.25 and bool(re.fullmatch(r'\d+',value)))
                if administrative or pagination:page.add_redact_annot(box,fill=None,cross_out=False)
        page.apply_redactions(images=0,graphics=0,text=0)
        for box,value,size in replacements:page.insert_textbox(box,value,fontname='helv',fontsize=size)
    # Copy each assembled page at its original size into a page with a new bottom band.
    # Original media/crop coordinates and all component/source objects remain untouched.
    numbered=fitz.open();pending_links=[]
    for index,page in enumerate(document):
        width,height=page.rect.width,page.rect.height
        output_page=numbered.new_page(width=width,height=height+28)
        if page.get_contents():output_page.show_pdf_page(fitz.Rect(0,0,width,height),document,index)
        for link in page.get_links():
            link={key:value for key,value in link.items() if key not in ('xref','id')}
            pending_links.append((index,link))
        if index==0:output_page.insert_text((36,height+17),'Powered by AIT',fontsize=9,fontname='helv',color=(.2,.2,.2))
        label='Page '+str(index+1)+' of '+str(len(document))
        text_width=fitz.get_text_length(label,fontname='helv',fontsize=9)
        output_page.insert_text(((width-text_width)/2,height+17),label,fontsize=9,fontname='helv',color=(.2,.2,.2))
    for page_index,link in pending_links:numbered[page_index].insert_link(link)
    outlines=document.get_toc()
    if outlines:numbered.set_toc(outlines)
    numbered.set_metadata({'title':'Agreement of Lease'})
    output=numbered.tobytes(garbage=4,deflate=True,no_new_id=True);numbered.close();document.close()
    return output


def build_pdf(component, context):
    from .lease_core_master import core_for, read_object
    draft=context.get('lease_draft');filed=bool(draft and draft['items'].get('_sc_pdf_current') and not draft['items'].get('_sc_import_current'));sc_pdf=None
    resolved_core = context.get('core_master')
    def _core_payload():
        if isinstance(resolved_core, dict) and resolved_core.get('storage_key'):
            return read_object(resolved_core, 'pdf')
        return core_for(draft)
    if filed and component in ('special_conditions','lease'):
        from .lease_sc_pdf import retrieve
        sc_pdf,_=retrieve(context['property'],draft)
    if component in ('lease','special_conditions') and not filed and context['states']['special_conditions'].get('legacy_conditions'):
        raise ValueError('Legacy Supplementary Conditions require review before assembly')
    from pypdf import PdfReader, PdfWriter
    if component == 'core':
        return _core_payload()
    if component=='special_conditions' and filed:return sc_pdf
    if component != 'lease':
        return html_pdf(component, context)
    writer = PdfWriter()
    cover_pages=0;sections=[]
    for key in ('cover', 'certificate', 'core', 'special_conditions', 'signature'):
        payload = _core_payload() if key == 'core' else sc_pdf if key=='special_conditions' and filed else html_pdf(key, context)
        reader=PdfReader(BytesIO(payload))
        if key=='cover':cover_pages=len(reader.pages)
        start=len(writer.pages)+1;writer.append(reader);sections.append(dict(source=key,start=start,end=len(writer.pages)))
        if key=='special_conditions' and not filed and context.get('lease_draft') and context['lease_draft']['items'].get('_map_annexures'):
            from .lease_map_annexure import compiled
            for annexure in compiled(context):writer.append(PdfReader(BytesIO(annexure)))
            sections[-1]['end']=len(writer.pages)
    writer.add_metadata({'/Title': 'Agreement of Lease'})
    output = BytesIO()
    writer.write(output)
    context['_full_lease_sections']=sections
    return compiled_presentation(output.getvalue(),cover_pages)
