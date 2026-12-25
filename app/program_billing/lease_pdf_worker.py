"""Short-lived PDF stages. Executed directly; never starts Flask or connects to a database."""
from contextlib import contextmanager
from hashlib import sha256
import gc,json,logging,os,re,sys,time,traceback
from pathlib import Path

MIB=1024*1024
_PROGRESS=None
_SCOPE={}


def metrics():
    values={}
    try:
        status=Path('/proc/self/status').read_text()
        for name,key in (('VmRSS','rss_kib'),('VmHWM','peak_kib'),('VmSize','vm_kib')):
            match=re.search(r'^'+name+r':\s+(\d+)',status,re.M)
            if match:values[key]=int(match[1])
    except OSError:pass
    for name,key in (('memory.current','container_bytes'),('memory.max','container_limit')):
        try:values[key]=int((Path('/sys/fs/cgroup')/name).read_text())
        except (OSError,ValueError):pass
    try:
        stat=dict(line.split() for line in Path('/sys/fs/cgroup/memory.stat').read_text().splitlines())
        values['inactive_file']=int(stat.get('inactive_file',0))
    except (OSError,ValueError):pass
    return values


def emit(event,operation,**extra):
    if _PROGRESS is None:return
    value=dict(event=event,operation=operation,pid=os.getpid(),scope=_SCOPE,time=time.monotonic(),memory=metrics(),**extra)
    encoded=json.dumps(value)+'\n'
    try:
        payload=('LEASE_PDF_CHILD '+encoded).encode()
        while payload:
            written=os.write(2,payload)
            if written<=0:break
            payload=payload[written:]
        sys.stderr.flush()
    except (OSError,ValueError):pass
    with _PROGRESS.open('a',encoding='utf-8') as stream:
        stream.write(encoded);stream.flush();os.fsync(stream.fileno())


@contextmanager
def phase(operation):
    start=time.monotonic();emit('begin',operation)
    try:yield
    except BaseException as error:
        frames=['%s:%s:%s'%(Path(frame.filename).name,frame.lineno,frame.name) for frame in traceback.extract_tb(error.__traceback__)[-8:]]
        emit('failed',operation,exception=type(error).__name__,frames=frames,elapsed=time.monotonic()-start);raise
    else:emit('end',operation,elapsed=time.monotonic()-start)


def limit_memory():
    """Check actual container headroom; virtual mappings are not a RAM budget."""
    if sys.platform!='linux':return
    with phase('allocation_limit'):
        value=metrics();ceiling=min(value.get('container_limit',512*MIB),512*MIB)
        current=value.get('container_bytes');reserve=24*MIB
        # memory.current includes this child, the web worker and charged file cache.
        # Do not subtract inactive_file: reclaimability is not guaranteed headroom.
        # VmSize/RLIMIT_AS describe address space, not resident/container usage.
        # Do not change inherited RLIMIT_AS or impose an artificial virtual cap.
        headroom=ceiling-current if current is not None else None
        emit('budget','allocation_limit',container_limit_bytes=ceiling,
             container_headroom_bytes=headroom,reserve_bytes=reserve,
             worker_resident_bytes=value.get('rss_kib',0)*1024,
             worker_virtual_bytes=value.get('vm_kib',0)*1024,
             virtual_limit_applied=False)
        if headroom is not None and headroom<reserve:
            emit('rejected','allocation_limit',reason='container_headroom',
                 container_headroom_bytes=headroom,reserve_bytes=reserve)
            raise MemoryError('Actual container headroom is below the PDF safety reserve')


def path_in(root,value):
    candidate=Path(value).resolve()
    if candidate==root or root not in candidate.parents:raise ValueError('Worker path outside private scratch')
    return candidate


def inspect_pdf(path):
    import fitz
    with phase('validate.open'):
        with fitz.open(path) as document:
            if document.needs_pass or not document.is_pdf or document.page_count<1:raise ValueError('Invalid generated PDF')
            pages=document.page_count
    with phase('validate.hash'):
        digest=sha256()
        with path.open('rb') as stream:
            for chunk in iter(lambda:stream.read(MIB),b''):digest.update(chunk)
    return dict(pages=pages,size=path.stat().st_size,sha256=digest.hexdigest())


def html(task,root):
    target=path_in(root,task['target']);source=path_in(root,task['html'])
    images={url:dict(path=path_in(root,row['path']),mime=row['mime']) for url,row in task['images'].items()}
    if os.name=='nt':
        with phase('html.import'):import pdfkit
        limit_memory()
        executable=os.getenv('WKHTMLTOPDF_EXE')
        if not executable:
            executable=next((value for value in (r'C:\Program Files\wkhtmltopdf\bin\wkhtmltopdf.exe',r'C:\Program Files (x86)\wkhtmltopdf\bin\wkhtmltopdf.exe') if Path(value).is_file()),None)
        if not executable:raise RuntimeError('Windows PDF converter unavailable')
        with phase('html.write'):
            pdfkit.from_file(str(source),str(target),configuration=pdfkit.configuration(wkhtmltopdf=executable),options=task['windows_options'])
        return {}
    with phase('html.import'):
        from weasyprint import HTML,CSS
        from PIL import Image
    limit_memory();seen=set();errors=[]
    class RenderErrors(logging.Handler):
        def emit(self,record):
            if record.levelno>=logging.ERROR:errors.append(record.levelno)
    logger=logging.getLogger('weasyprint');logger.handlers=[RenderErrors()];logger.propagate=False
    def fetch(url):
        row=images.get(url)
        if row is None:errors.append('unknown_resource');raise ValueError('External resources disabled')
        number=list(images).index(url)+1
        with phase('image.verify.'+str(number)):
            with Image.open(row['path']) as picture:
                if picture.format not in ('PNG','JPEG') or picture.width*picture.height>20000000:raise ValueError('Unsupported saved image')
                emit('dimensions','image.verify.'+str(number),width=picture.width,height=picture.height,mode=picture.mode)
                picture.verify()
        seen.add(url)
        return dict(file_obj=row['path'].open('rb'),mime_type=row['mime'])
    cache=path_in(root,task['image_cache']);cache.mkdir(mode=0o700,exist_ok=True)
    with phase('html.styles'):styles=[CSS(filename=str(path_in(root,path)),url_fetcher=fetch) for path in task['stylesheets']]
    with phase('html.parse'):document=HTML(filename=str(source),url_fetcher=fetch)
    limit_memory()
    with phase('html.layout'):rendered=document.render(stylesheets=styles,cache=str(cache))
    limit_memory()
    with phase('html.write'):rendered.write_pdf(str(target))
    with phase('html.verify_output'):
        if errors or seen!=set(images):raise ValueError('Saved images could not all be rendered')
    return {}


def merge(task,root):
    with phase('merge.import'):import fitz
    limit_memory();sections=[];outlines=[]
    with fitz.open() as document:
        for entry in task['parts']:
            limit_memory()
            with phase('merge.insert.'+entry['component']):
                with fitz.open(path_in(root,entry['path'])) as source:
                    if source.needs_pass or not source.is_pdf or source.page_count<1:raise ValueError('Invalid component')
                    start=document.page_count+1;count=source.page_count;document.insert_pdf(source)
                    if document.page_count!=start-1+count:raise ValueError('Incomplete component merge')
                    if entry.get('annexure'):
                        sections[-1]['end']=document.page_count
                    else:
                        sections.append(dict(source=entry['component'],start=start,end=document.page_count))
                        outlines.append([1,entry['label'],start])
                    outlines.extend([level+1,title,page+start-1 if page>0 else -1] for level,title,page in source.get_toc())
                fitz.TOOLS.store_shrink(100);gc.collect()
        with phase('merge.save'):
            document.set_toc(outlines);document.save(path_in(root,task['target']),garbage=2,deflate=True,no_new_id=True)
    return dict(sections=sections)


def annexure(task,root):
    with phase('annexure.import'):
        import fitz
        from reportlab.pdfgen import canvas
        from reportlab.lib.utils import ImageReader
        from PIL import Image,ImageOps
    limit_memory();source=path_in(root,task['source']);cover=path_in(root,task['cover'])
    with phase('annexure.render'):
        page=canvas.Canvas(str(cover),pagesize=(595.28,841.89),invariant=1)
        page.setFont('Helvetica-Bold',16);page.drawString(42,795,'Map Annexure');page.setFont('Helvetica',11);page.drawString(42,775,task['property_label'])
        if task['mime']!='application/pdf':
            with Image.open(source) as raw:
                image=ImageOps.exif_transpose(raw);image.seek(0)
                if image.mode!='RGB':
                    converted=Image.new('RGB',image.size,'white')
                    if 'A' in image.getbands() or 'transparency' in image.info:
                        image=image.convert('RGBA');converted.paste(image,mask=image.getchannel('A'))
                    else:converted.paste(image.convert('RGB'))
                    image=converted
                scale=min(511/image.width,700/image.height);w=image.width*scale;h=image.height*scale
                page.drawImage(ImageReader(image),42+(511-w)/2,55+(700-h)/2,width=w,height=h)
        page.showPage();page.save()
    with phase('annexure.save'):
        with fitz.open(cover) as document:
            if task['mime']=='application/pdf':
                with fitz.open(source) as original:document.insert_pdf(original)
            document.save(path_in(root,task['target']),garbage=2,deflate=True,no_new_id=True)
    return {}


def paginate_document(payload,cover_pages,target=None,sections=None):
    """Clean only administrative text in an assembled copy, then paginate once.

    Source objects remain untouched. Graphics/images are excluded from redaction;
    a new footer band keeps pagination clear of uploaded content and maps.
    """
    import fitz
    owned=not isinstance(payload,fitz.Document)
    document=fitz.open(stream=payload,filetype='pdf') if owned else payload
    for index,page in enumerate(document):
        limit_memory()
        emit('begin','paginate.page',page=index+1)
        limit_label='paginate.page.'+str(index+1)
        emit('begin',limit_label+'.text')
        if page.rotation:page.remove_rotation()
        textpage=page.get_textpage(flags=fitz.TEXTFLAGS_DICT & ~fitz.TEXT_PRESERVE_IMAGES)
        raw_blocks=page.get_text('dict',textpage=textpage)['blocks']
        emit('end',limit_label+'.text')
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
        emit('begin',limit_label+'.redact')
        page.apply_redactions(images=0,graphics=0,text=0)
        emit('end',limit_label+'.redact')
        for box,value,size in replacements:page.insert_textbox(box,value,fontname='helv',fontsize=size)
        # Extend the bottom in PDF coordinates; the top/content origin is unchanged.
        # Retain the existing page objects, links and resources instead of copying them again.
        emit('begin',limit_label+'.stamp')
        crop=page.cropbox;media=page.mediabox;bottom=media.y1-crop.y1-28
        page.set_mediabox(fitz.Rect(media.x0,min(media.y0,bottom),media.x1,media.y1))
        page.set_cropbox(fitz.Rect(crop.x0,crop.y0,crop.x1,crop.y1+28))
        width,height=page.rect.width,page.rect.height
        if index==0:page.insert_text((36,height-11),'Powered by AIT',fontsize=9,fontname='helv',color=(.2,.2,.2))
        label='Page '+str(index+1)+' of '+str(len(document))
        text_width=fitz.get_text_length(label,fontname='helv',fontsize=9)
        page.insert_text(((width-text_width)/2,height-11),label,fontsize=9,fontname='helv',color=(.2,.2,.2))
        del textpage,raw_blocks
        fitz.TOOLS.store_shrink(100);gc.collect()
        emit('end',limit_label+'.stamp')
        emit('end','paginate.page',page=index+1)
    metadata=document.metadata;metadata.update(title='Agreement of Lease',creationDate='',modDate='')
    document.set_metadata(metadata)
    try:
        if target is not None:
            with phase('paginate.save'):document.save(target,garbage=2,deflate=True,no_new_id=True)
            return None
        return document.tobytes(garbage=2,deflate=True,no_new_id=True)
    finally:
        if owned:document.close()


def main():
    global _PROGRESS,_SCOPE
    task_path=Path(sys.argv[1]).resolve();root=task_path.parent
    task=json.loads(task_path.read_text(encoding='utf-8'))
    if sys.platform=='linux':
        import ctypes,signal
        if os.getppid()!=task['parent_pid']:raise SystemExit(1)
        # Do not leave a renderer orphaned if Gunicorn itself is killed/restarted.
        if ctypes.CDLL(None).prctl(1,signal.SIGKILL,0,0,0)!=0:raise SystemExit(1)
        if os.getppid()!=task['parent_pid']:raise SystemExit(1)
    _SCOPE=task['diagnostic_scope']
    _PROGRESS=path_in(root,task['progress'])
    _PROGRESS.touch(mode=0o600,exist_ok=True)
    emit('begin','worker.start',kind=task['kind'])
    try:
        limit_memory()
        if task['kind']=='html':result=html(task,root)
        elif task['kind']=='merge':result=merge(task,root)
        elif task['kind']=='annexure':result=annexure(task,root)
        else:
            with phase('pdf.import'):import fitz
            limit_memory()
            if task['kind']=='paginate':
                with phase('paginate.open'):
                    with fitz.open(path_in(root,task['source'])) as document:
                        paginate_document(document,0,target=path_in(root,task['target']),sections=task['sections'])
                result={}
            elif task['kind']=='inspect':result=inspect_pdf(path_in(root,task['source']))
            else:raise ValueError('Unknown PDF stage')
        path_in(root,task['result']).write_text(json.dumps(result),encoding='utf-8')
        emit('end','worker.start');emit('complete','worker.complete')
    except BaseException as error:
        emit('failed','worker.exit',exception=type(error).__name__)
        raise SystemExit(1) from None


if __name__=='__main__':main()
