"""Private short-lived generated PDFs. No lease/history rows or original files are changed."""
from dataclasses import dataclass
from functools import lru_cache
from hashlib import sha256
import json,os,re,shutil,stat,tempfile,time
from pathlib import Path
from flask import current_app
from flask_login import current_user
from werkzeug.exceptions import Conflict,ServiceUnavailable
from .lease_pdf_runtime import generation_slot,stage,run_worker

TTL=1800
MAX_PDF_BYTES=64*1024*1024
MAX_CACHE_BYTES=256*1024*1024


@dataclass(frozen=True)
class Artifact:
    path:Path
    key:str
    sha256:str
    size:int
    pages:int
    sections:list


def root():
    path=Path(tempfile.gettempdir())/('ait-private-lease-pdfs-'+str(getattr(os,'getuid',lambda:0)()))
    path.mkdir(mode=0o700,exist_ok=True)
    info=path.lstat()
    if not stat.S_ISDIR(info.st_mode) or path.is_symlink():raise ServiceUnavailable(description='Private PDF storage is unavailable.')
    if os.name!='nt':
        if info.st_uid!=os.getuid():raise ServiceUnavailable(description='Private PDF storage ownership is invalid.')
        path.chmod(0o700)
    return path


@lru_cache(maxsize=1)
def renderer_revision():
    source=Path(__file__).parent;templates=Path(current_app.root_path).parent/'templates/program_billing';css=Path(current_app.root_path)/'static/css'
    digest=sha256()
    files=[Path(__file__),source/'lease_kit_pdf.py',source/'lease_sc_blocks.py',source/'lease_sc_pdf.py',source/'lease_kit.py',source/'lease_pdf_worker.py',source/'lease_pdf_runtime.py']+sorted(templates.glob('lease_*.html'))+[css/'lease_kit.css',css/'lease_certificate.css']
    for path in files:digest.update(path.name.encode());digest.update(path.read_bytes())
    return digest.hexdigest()


def input_key(context,component):
    """Hash actual render inputs, not repeated private import/generation history snapshots."""
    draft=context.get('lease_draft') or {};items=draft.get('items',{})
    fields=('property','sections','party_blocks','signing_rows','signature_rows','signature_lessors','signature_lessees','lessor_representative','representative_confirmation_required','debtor_code','tenant_reference','premises_name','premises_address','states')
    body={key:context.get(key) for key in fields}
    filed=items.get('_sc_pdf_current') if not items.get('_sc_import_current') else None
    body.update(actor=str(current_user.id),draft=str(draft.get('id','')),version=draft.get('version'),component=component,renderer=renderer_revision(),core=context.get('core_master'),filed_sc=next((row for row in items.get('_sc_pdf_versions',[]) if row.get('id')==filed),None),maps=items.get('_map_annexures',[]))
    digest=sha256()
    for chunk in json.JSONEncoder(sort_keys=True,ensure_ascii=False,default=str).iterencode(body):digest.update(chunk.encode())
    return digest.hexdigest()


def file_hash(path):
    digest=sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda:stream.read(1024*1024),b''):digest.update(chunk)
    return digest.hexdigest()


def lookup(key):
    if not re.fullmatch('[0-9a-f]{64}',key):return None
    folder=root();manifest=folder/(key+'.json')
    try:
        if manifest.is_symlink() or manifest.stat().st_size>128*1024:return None
        value=json.loads(manifest.read_text(encoding='utf-8'))
        filename=value.get('filename',key+'.pdf')
        if not re.fullmatch(re.escape(key)+r'(?:-[0-9a-f]{64})?\.pdf',filename):return None
        path=folder/filename
        if path.is_symlink():return None
        size=path.stat().st_size
        if value.get('key')!=key or time.time()-max(value['created'],path.stat().st_mtime)>TTL or not 0<size<=MAX_PDF_BYTES or size!=value['size'] or file_hash(path)!=value['sha256']:return None
        return Artifact(path,key,value['sha256'],size,value['pages'],value.get('sections',[]))
    except (OSError,ValueError,KeyError,TypeError):return None


def prune(folder,protect_key=None):
    """Only expired derived files in this private cache; never saved leases/R2/history."""
    now=time.time();used=0
    for path in folder.iterdir():
        # A killed worker cannot clean its private scratch directory; the OS lock proves none is active here.
        if re.fullmatch(r'render-[a-z0-9_]+',path.name) and path.is_dir() and not path.is_symlink():
            try:
                if time.time()-path.stat().st_mtime>TTL+60 and path.resolve().parent==folder.resolve():shutil.rmtree(path)
            except OSError:pass
            continue
        if not re.fullmatch(r'[0-9a-f]{64}(?:-[0-9a-f]{64})?\.(?:pdf|json)',path.name) or path.is_symlink():continue
        try:
            info=path.stat()
            if protect_key and path.name.startswith(protect_key):
                if path.suffix=='.pdf':used+=info.st_size
                continue
            if now-info.st_mtime>TTL+60:path.unlink(missing_ok=True)
            elif path.suffix=='.pdf':used+=info.st_size
        except OSError:pass
    return used


def get(context,component):
    with stage(context,'fingerprint'):key=input_key(context,component)
    cached=lookup(key)
    if cached:
        # Opening a PDF keeps its exact bytes available for the full email-token window.
        cached.path.touch();(root()/(cached.key+'.json')).touch()
        context['_full_lease_sections']=cached.sections;current_app.logger.info('Lease PDF cache hit key=%s component=%s bytes=%s',key,component,cached.size)
        return cached
    with generation_slot():
        cached=lookup(key)
        if cached:
            cached.path.touch();(root()/(cached.key+'.json')).touch()
            context['_full_lease_sections']=cached.sections;return cached
        folder=root()
        # Do not prune any valid PDF before a replacement has completed successfully.
        used=sum(path.stat().st_size for path in folder.glob('*.pdf') if not path.is_symlink() and time.time()-path.stat().st_mtime<=TTL+60)
        with tempfile.TemporaryDirectory(prefix='render-',dir=folder) as scratch:
            target=Path(scratch)/'review.pdf'
            from .lease_kit_pdf import render_pdf
            with stage(context,'generate',input_key=key):render_pdf(component,context,target,Path(scratch))
            checked=run_worker(context,'validate',dict(kind='inspect',source=str(target)),Path(scratch))
            with stage(context,'validate.receipt'):
                size=target.stat().st_size
                if not 0<size<=MAX_PDF_BYTES or size!=checked['size']:raise ValueError('Generated PDF exceeds the supported size or changed during validation.')
                pages=checked['pages'];digest=file_hash(target)
                if digest!=checked['sha256']:raise ValueError('Generated PDF checksum changed after validation.')
                if component=='lease':
                    sections=context.get('_full_lease_sections',[])
                    if [row['source'] for row in sections]!=['cover','certificate','core','special_conditions','signature'] or sections[0]['start']!=1 or sections[-1]['end']!=pages or any(a['end']+1!=b['start'] for a,b in zip(sections,sections[1:])):raise ValueError('The complete lease sequence could not be verified.')
            if used+size>MAX_CACHE_BYTES:raise ServiceUnavailable(description='Private PDF cache is at capacity; retry after earlier review files expire.')
            filename=key+'-'+digest+'.pdf'
            value=dict(key=key,filename=filename,created=time.time(),sha256=digest,size=size,pages=pages,sections=context.get('_full_lease_sections',[]))
            manifest=Path(scratch)/'review.json';manifest.write_text(json.dumps(value),encoding='utf-8');target.chmod(0o600);manifest.chmod(0o600)
            with stage(context,'publish',pages=pages,bytes=size):
                destination=folder/filename
                try:os.link(target,destination)
                except FileExistsError:
                    if destination.is_symlink() or file_hash(destination)!=digest:raise ValueError('Existing generated PDF differs; no valid PDF was overwritten.')
                # The pointer changes atomically only after the immutable file is validated.
                os.replace(manifest,folder/(key+'.json'))
        try:prune(folder,protect_key=key)
        except OSError:pass  # Housekeeping must not invalidate successful publication.
        return Artifact(folder/filename,key,digest,size,pages,value['sections'])


def opened(context,selection):
    component=context['selected_component'];key=input_key(context,component)
    expected=dict(property_id=context['property']['id'],draft_id=str(context['lease_draft']['id']),version=context['lease_draft'].get('version'),component=component,user_id=str(current_user.id),artifact_key=key)
    if any(selection.get(name)!=value for name,value in expected.items()):raise Conflict(description='The document changed. Reopen the PDF before emailing.')
    artifact=lookup(key)
    if artifact is None or selection.get('sha256')!=artifact.sha256:raise Conflict(description='The generated PDF expired or is unavailable. Reopen it before emailing; no email was sent.')
    return artifact
