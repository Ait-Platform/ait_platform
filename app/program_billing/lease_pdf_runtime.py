"""Lease-only PDF capacity and safe stage telemetry; no document text is logged."""
from contextlib import contextmanager
from functools import wraps
import json,os,signal,subprocess,sys,tempfile,threading,time,traceback,uuid
from pathlib import Path
from flask import current_app
from werkzeug.exceptions import ServiceUnavailable

_slot=threading.Lock()
_local=threading.local()


def memory():
    result={}
    try:result['rss_kib']=int(Path('/proc/self/statm').read_text().split()[1])*os.sysconf('SC_PAGE_SIZE')//1024
    except (OSError,ValueError,IndexError,AttributeError):pass
    try:
        import resource
        value=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        result['peak_kib']=int(value/(1024 if sys.platform=='darwin' else 1))
    except (ImportError,OSError,ValueError):pass
    try:
        import re
        status=Path('/proc/self/status').read_text()
        for label,key in (('VmRSS','rss_kib'),('VmHWM','peak_kib'),('VmSize','vm_kib')):
            match=re.search(r'^'+label+r':\s+(\d+)',status,re.M)
            if match:result[key]=int(match[1])
    except OSError:pass
    try:result['container_bytes']=int(Path('/sys/fs/cgroup/memory.current').read_text())
    except (OSError,ValueError):pass
    try:
        counts=dict(line.split() for line in Path('/sys/fs/cgroup/memory.events').read_text().splitlines())
        result.update(oom=int(counts.get('oom',0)),oom_kill=int(counts.get('oom_kill',0)))
    except (OSError,ValueError):pass
    return result


def diagnostic(event,**values):
    """Synchronous PDF-only stderr record: independent of logger levels and buffers."""
    record=dict(event=event,pid=os.getpid(),**values)
    payload=('LEASE_PDF '+json.dumps(record,ensure_ascii=True,default=str,separators=(',',':'))+'\n').encode()
    try:
        while payload:
            written=os.write(2,payload)
            if written<=0:break
            payload=payload[written:]
        sys.stderr.flush()
    except (OSError,ValueError):pass  # Logging failures must not change saved documents.


@contextmanager
def stage(context,name,**details):
    started=time.monotonic();run=context.setdefault('_pdf_run_id',uuid.uuid4().hex)
    raw_draft=str((context.get('lease_draft') or {}).get('id',''))
    try:safe_draft=str(uuid.UUID(raw_draft))
    except (ValueError,TypeError):safe_draft='unselected'
    component=context.get('selected_component')
    if component not in ('cover','certificate','core','special_conditions','signature','lease'):component='unselected'
    scope=dict(run=run,pid=os.getpid(),property=context['property']['id'],draft=safe_draft,component=component,stage=name)
    diagnostic('begin',scope=scope,metrics=memory(),details=details)
    try:yield
    except Exception as error:
        frames=['%s:%s:%s'%(Path(frame.filename).name,frame.lineno,frame.name) for frame in traceback.extract_tb(error.__traceback__)[-8:]]
        diagnostic('failed',scope=scope,elapsed=time.monotonic()-started,exception=type(error).__name__,frames=frames,metrics=memory())
        raise
    else:diagnostic('end',scope=scope,elapsed=time.monotonic()-started,metrics=memory())


@contextmanager
def generation_slot():
    """Mirror the established PM nonblocking OS-lock pattern, with a separate lease slot."""
    busy='Lease PDF generation is busy. Please retry when the current PDF finishes.'
    if getattr(_local,'depth',0):
        _local.depth+=1
        try:yield
        finally:_local.depth-=1
        return
    if not _slot.acquire(blocking=False):raise ServiceUnavailable(description=busy,retry_after=3)
    handle=None;locked=False
    try:
        path=Path(tempfile.gettempdir())/('ait-lease-pdf-'+str(getattr(os,'getuid',lambda:0)())+'.lock')
        handle=open(path,'a+b')
        if os.name=='nt':
            import msvcrt
            if not handle.tell():handle.write(b'0');handle.flush()
            handle.seek(0)
            try:msvcrt.locking(handle.fileno(),msvcrt.LK_NBLCK,1)
            except OSError:raise ServiceUnavailable(description=busy,retry_after=3) from None
        else:
            import fcntl
            try:fcntl.flock(handle.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:raise ServiceUnavailable(description=busy,retry_after=3) from None
        locked=True;_local.depth=1;yield
    finally:
        if handle is not None:
            try:
                if locked and os.name=='nt':
                    handle.seek(0);msvcrt.locking(handle.fileno(),msvcrt.LK_UNLCK,1)
            finally:handle.close()
        _local.depth=0;_slot.release()



def bounded_pdf_request(function):
    @wraps(function)
    def wrapped(*args,**kwargs):
        diagnostic('request.begin',endpoint=function.__name__,logger_level=current_app.logger.getEffectiveLevel(),metrics=memory())
        with generation_slot():return function(*args,**kwargs)
    return wrapped


def child_memory(pid):
    result={}
    try:
        body=Path('/proc/'+str(pid)+'/status').read_text()
        import re
        for label,key in (('VmRSS','rss_kib'),('VmHWM','peak_kib'),('VmSize','vm_kib')):
            match=re.search(r'^'+label+r':\s+(\d+)',body,re.M)
            if match:result[key]=int(match[1])
    except OSError:pass
    return result


def container_memory():
    """Actual cgroup charge, including reclaimable cache, and unchanged plan ceiling."""
    value=memory();ceiling=512*1024*1024
    try:ceiling=min(ceiling,int(Path('/sys/fs/cgroup/memory.max').read_text()))
    except (OSError,ValueError):pass
    return value.get('container_bytes'),ceiling


def run_worker(context,operation,task,scratch):
    """A fresh process releases renderer/native heaps at every file boundary."""
    root=Path(scratch).resolve();identifier=uuid.uuid4().hex
    task_path=root/(identifier+'.task.json');progress=root/(identifier+'.progress.jsonl');result=root/(identifier+'.result.json')
    task=dict(task,progress=str(progress),result=str(result),parent_pid=os.getpid(),diagnostic_scope=dict(run=context.get('_pdf_run_id'),stage=operation,property_id=context['property']['id'],draft=str((context.get('lease_draft') or {}).get('id',''))));task_path.write_text(json.dumps(task),encoding='utf-8');task_path.chmod(0o600)
    worker=Path(__file__).with_name('lease_pdf_worker.py')
    offset=0;pending='';last_operation='worker.start';peak=0;active=[];first_failure=None
    def drain():
        nonlocal offset,pending,last_operation,first_failure
        try:
            with progress.open('r',encoding='utf-8') as stream:stream.seek(offset);chunk=stream.read(1024*1024);offset=stream.tell()
        except OSError:return
        pending+=chunk
        while '\n' in pending:
            line,pending=pending.split('\n',1)
            try:value=json.loads(line)
            except ValueError:continue
            current=value.get('operation',last_operation);event=value.get('event')
            if event=='begin':active.append(current)
            elif event=='end' and current in active:active.pop(len(active)-1-active[::-1].index(current))
            elif event=='failed' and current!='worker.exit' and first_failure is None:first_failure=current
            last_operation=first_failure or (active[-1] if active else current)

    with stage(context,operation):
        charged,ceiling=container_memory()
        diagnostic('container.budget',run=context.get('_pdf_run_id'),stage=operation,
                   container_bytes=charged,container_limit_bytes=ceiling,
                   container_headroom_bytes=ceiling-charged if charged is not None else None,
                   reserve_bytes=24*1024*1024)
        if charged is not None and ceiling-charged<24*1024*1024:raise ServiceUnavailable(description='Insufficient actual container headroom to start PDF generation safely. Existing PDFs remain unchanged.')
        options=dict(stdout=subprocess.DEVNULL,stderr=None,cwd=root,env=dict(os.environ,PYTHONUNBUFFERED='1'))
        if os.name=='nt':options['creationflags']=subprocess.CREATE_NO_WINDOW|subprocess.CREATE_NEW_PROCESS_GROUP
        else:options['start_new_session']=True
        process=subprocess.Popen([sys.executable,str(worker),str(task_path)],**options)
        deadline=min(context.setdefault('_pdf_deadline',time.monotonic()+110),time.monotonic()+90);last_sample=0
        try:
            while process.poll() is None:
                drain();now=time.monotonic();values=child_memory(process.pid);peak=max(peak,values.get('rss_kib',0));charged,ceiling=container_memory()
                if now-last_sample>=1:
                    diagnostic('sample',run=context.get('_pdf_run_id'),stage=operation,operation=last_operation,child_pid=process.pid,child=values,parent=memory());last_sample=now
                if now>deadline:raise ServiceUnavailable(description='PDF stage exceeded its bounded processing window. Existing PDFs remain unchanged.')
                if charged is not None and charged>ceiling-24*1024*1024:
                    diagnostic('container.rejected',run=context.get('_pdf_run_id'),stage=operation,
                               operation=last_operation,reason='container_headroom',
                               container_bytes=charged,container_limit_bytes=ceiling,
                               container_headroom_bytes=ceiling-charged,reserve_bytes=24*1024*1024,
                               child=values)
                    raise ServiceUnavailable(description='PDF generation stopped before exhausting service memory. Existing PDFs remain unchanged.')
                time.sleep(.1)
            drain()
            if process.returncode or not result.is_file():raise ServiceUnavailable(description='PDF stage could not finish within the available resources. Existing PDFs remain unchanged.')
            return json.loads(result.read_text(encoding='utf-8'))
        finally:
            if process.poll() is None:
                try:
                    if os.name=='nt':process.kill()
                    else:os.killpg(process.pid,signal.SIGKILL)
                except ProcessLookupError:pass
                process.wait()
            drain()
            diagnostic('child.exit',run=context.get('_pdf_run_id'),stage=operation,operation=last_operation,child_pid=process.pid,returncode=process.returncode,sampled_peak_kib=peak,metrics=memory())
