"""Lease-only PDF capacity and safe stage telemetry; no document text is logged."""
from contextlib import contextmanager
import os,sys,tempfile,threading,time,traceback,uuid
from pathlib import Path
from flask import current_app
from werkzeug.exceptions import ServiceUnavailable

_slot=threading.Lock()


def memory():
    result={}
    try:result['rss_kib']=int(Path('/proc/self/statm').read_text().split()[1])*os.sysconf('SC_PAGE_SIZE')//1024
    except (OSError,ValueError,IndexError,AttributeError):pass
    try:
        import resource
        value=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        result['peak_kib']=int(value/(1024 if sys.platform=='darwin' else 1))
    except (ImportError,OSError,ValueError):pass
    try:result['container_bytes']=int(Path('/sys/fs/cgroup/memory.current').read_text())
    except (OSError,ValueError):pass
    try:
        counts=dict(line.split() for line in Path('/sys/fs/cgroup/memory.events').read_text().splitlines())
        result.update(oom=int(counts.get('oom',0)),oom_kill=int(counts.get('oom_kill',0)))
    except (OSError,ValueError):pass
    return result


@contextmanager
def stage(context,name,**details):
    started=time.monotonic();run=context.setdefault('_pdf_run_id',uuid.uuid4().hex)
    scope=dict(run=run,pid=os.getpid(),property=context['property']['id'],draft=str((context.get('lease_draft') or {}).get('id','')),component=context.get('selected_component'),stage=name)
    current_app.logger.info('Lease PDF begin scope=%s metrics=%s details=%s',scope,memory(),details)
    try:yield
    except Exception as error:
        frames=['%s:%s:%s'%(Path(frame.filename).name,frame.lineno,frame.name) for frame in traceback.extract_tb(error.__traceback__)[-8:]]
        current_app.logger.error('Lease PDF failed scope=%s elapsed=%.3f exception=%s frames=%s metrics=%s',scope,time.monotonic()-started,type(error).__name__,frames,memory())
        raise
    else:current_app.logger.info('Lease PDF end scope=%s elapsed=%.3f metrics=%s',scope,time.monotonic()-started,memory())


@contextmanager
def generation_slot():
    """Mirror the established PM nonblocking OS-lock pattern, with a separate lease slot."""
    busy='Lease PDF generation is busy. Please retry when the current PDF finishes.'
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
        locked=True;yield
    finally:
        if handle is not None:
            try:
                if locked and os.name=='nt':
                    handle.seek(0);msvcrt.locking(handle.fileno(),msvcrt.LK_UNLCK,1)
            finally:handle.close()
        _slot.release()
