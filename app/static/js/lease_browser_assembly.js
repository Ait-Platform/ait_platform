/* Output-only Stage 3: every action uses the verified immutable stored PDF. */
import {checksum,cacheKey,retain,verifiedCache} from './lease_browser_pdf_cache.js?v=stage2-20261225';
import {analyzePresentation} from './lease_browser_presentation.js?v=a4-pagination-v4-20261226';
function preparationDialog(){
  const cards=[];let value=3,detail='Checking the saved Full Lease Agreement…';
  function add(owner){
    const modal=owner.createElement('dialog');modal.className='ait-full-preparing';modal.setAttribute('aria-label','Preparing the Full Lease Agreement');modal.setAttribute('aria-busy','true');
    modal.style.cssText='width:420px;max-width:calc(100vw - 40px);margin:auto;padding:24px;border:1px solid #cbd5e1;border-top:8px solid #f97316;border-radius:12px;background:white;color:#172c3e;text-align:center;font:14px/1.5 Arial,sans-serif;box-shadow:0 12px 48px #0004';
    const title=owner.createElement('h2');title.textContent='Preparing the Full Lease Agreement…';title.style.cssText='font-size:18px;font-weight:600;margin:0 0 20px';
    const progress=owner.createElement('progress');progress.max=100;progress.value=value;progress.setAttribute('aria-label','Full Lease preparation progress');progress.style.cssText='width:100%;height:16px;accent-color:#f97316';
    const status=owner.createElement('p');status.textContent=detail;status.setAttribute('aria-live','polite');status.style.cssText='margin:14px 0 0';
    modal.append(title,progress,status);modal.addEventListener('cancel',event=>event.preventDefault());owner.body.appendChild(modal);
    if(!owner.getElementById('ait-full-preparing-style')){const style=owner.createElement('style');style.id='ait-full-preparing-style';style.textContent='dialog.ait-full-preparing::backdrop{background:rgba(15,23,42,.45)}';owner.head?.appendChild(style);}
    try{modal.showModal();}catch(_){modal.setAttribute('open','');modal.style.cssText+=';position:fixed;inset:0;z-index:2147483647';}
    cards.push({modal,progress,status});
  }
  add(document);
  return {add,update(text,percent){detail=text;if(Number.isFinite(percent))value=Math.max(value,Math.min(100,percent));for(const card of cards){card.status.textContent=detail;card.progress.value=value;card.progress.setAttribute('aria-valuetext',detail);}},close(){for(const card of cards){try{card.modal.close();}catch(_){}card.modal.remove();}cards.length=0;}};
}
const workflows=new WeakMap();
export function fullLeaseWorkflow(root){
  if(workflows.has(root))return workflows.get(root);
  const ORDER=['cover','certificate','core','special_conditions','signature'];
  const VERSION='pdf-lib-1.17.1-a4-pagination-v4';
  const status=document.getElementById(root.dataset.statusId||'lease-actions-status'),buttons=[...root.querySelectorAll('[data-full-action]')];
  const workers=new Set(),urls=new Set();let abort=new AbortController(),closed=false,inflight=null,current=null,preparing=null;
  const stopped=()=>{if(closed||abort.signal.aborted)throw abort.signal.reason||new Error('PDF preparation cancelled.');};
  const message=(text,percent=null)=>{if(!closed){status.textContent=text;preparing?.update(text,percent);}};
  const sameScope=(a,b)=>String(a.user)===String(b.user)&&String(a.property)===String(b.property)&&String(a.draft)===String(b.draft);
  async function recipes(){
    const result=[];
    // Sequential context requests avoid multiplying server memory for the same draft.
    for(const component of ORDER){
      stopped();const url=new URL(root.dataset.recipeUrl,location.origin);url.searchParams.set('component',component);
      const response=await fetch(url,{credentials:'same-origin',cache:'no-store',redirect:'error',signal:abort.signal});
      if(!response.ok)throw new Error('The saved '+component.replaceAll('_',' ')+' component is unavailable. Review it in View Lease before retrying.');
      const recipe=await response.json();
      if(!recipe.scope?.user||!/^[0-9a-f]{64}$/.test(recipe.fingerprint)||recipe.component!==component||!sameScope(recipe.scope,result[0]?.scope||recipe.scope)||String(recipe.scope.property)!==root.dataset.property||String(recipe.scope.draft)!==root.dataset.draft)throw new Error('The selected lease or account changed. Reopen Output.');
      result.push(recipe);
    }
    return result;
  }
  const identities=items=>items.map(item=>[item.component,item.fingerprint]);
  const unchanged=(before,after)=>sameScope(before[0].scope,after[0].scope)&&JSON.stringify(identities(before))===JSON.stringify(identities(after));
  function runWorker(url,payload,transfer=[]){return new Promise((resolve,reject)=>{
    stopped();const signal=abort.signal,worker=new Worker(url);workers.add(worker);let settled=false;
    const finish=(callback,value)=>{if(settled)return;settled=true;clearTimeout(timer);signal.removeEventListener('abort',cancel);worker.terminate();workers.delete(worker);callback(value);};
    const cancel=()=>finish(reject,signal.reason||new Error('Browser PDF preparation was cancelled. Retry preparation.'));
    const timer=setTimeout(()=>finish(reject,new Error('Browser PDF processing did not finish. Existing PDFs are unchanged; retry preparation.')),90000);
    signal.addEventListener('abort',cancel,{once:true});
    if(signal.aborted){cancel();return;}
    worker.onmessage=event=>{
      if(settled)return;
      if(event.data.progress){message(event.data.progress,event.data.percent);return;}
      event.data.error?finish(reject,new Error(event.data.error)):finish(resolve,event.data);
    };
    worker.onerror=()=>finish(reject,new Error('Browser PDF processing failed. No server renderer was used. Retry preparation.'));
    try{worker.postMessage(payload,transfer);}catch(error){finish(reject,error);}
  });}

  function validBytes(bytes){return bytes.byteLength>=5&&bytes.byteLength<=64*1024*1024&&new TextDecoder().decode(new Uint8Array(bytes,0,5))==='%PDF-';}
  function validSections(entry){
    const sections=entry.sections;
    return Number.isInteger(entry.pages)&&entry.pages>0&&Array.isArray(sections)&&sections.length===5&&sections.every((row,index)=>row.component===ORDER[index]&&Number.isInteger(row.start)&&Number.isInteger(row.end)&&row.end>=row.start&&row.start===(index?sections[index-1].end+1:1))&&sections[4].end===entry.pages;
  }
  async function obtain(recipe){
    const key=cacheKey(recipe.scope,recipe.component,recipe.fingerprint),saved=await verifiedCache(key,recipe.source?.sha256);
    if(saved){message('Reusing '+recipe.label+'…');return {part:{component:recipe.component,label:recipe.label,bytes:saved.bytes,sha256:saved.sha256,scope:recipe.scope,footerMode:recipe.source?'imported':'template'},pending:null};}
    let bytes;
    if(recipe.source){
      message('Retrieving the existing '+recipe.label+' PDF…');
      const response=await fetch(recipe.source_url,{credentials:'same-origin',cache:'no-store',redirect:'error',signal:abort.signal});
      if(!response.ok||!response.headers.get('Content-Type')?.includes('application/pdf'))throw new Error('The existing '+recipe.label+' PDF could not be verified. No converted substitute was generated.');
      bytes=await response.arrayBuffer();
    }else{
      message('Generating the changed or missing '+recipe.label+' locally…');
      bytes=(await runWorker(recipe.worker_url,recipe)).bytes;
    }
    if(!validBytes(bytes))throw new Error(recipe.label+' did not produce a supported PDF.');
    const sha256=await checksum(bytes);
    if(recipe.source&&sha256!==recipe.source.sha256)throw new Error(recipe.label+' source checksum did not match.');
    return {part:{component:recipe.component,label:recipe.label,bytes,sha256,scope:recipe.scope,footerMode:recipe.source?'imported':'template'},pending:{key,blob:new Blob([bytes],{type:'application/pdf'}),sha256,created:Date.now()}};
  }
  async function prepared(first,key,fingerprint){
    stopped();
    // Another tab may have completed the same assembly while this tab waited.
    const saved=await verifiedCache(key);
    if(saved&&validSections(saved)){
      const fresh=await recipes();if(!unchanged(first,fresh))throw new Error('The lease changed. Reopen Output to use the current saved content.');
      return {...saved,fingerprint,retained:true};
    }
    const parts=[],pending=[];
    for(const [index,recipe] of first.entries()){message('Preparing '+recipe.label+'…',10+index*6);const result=await obtain(recipe);parts.push(result.part);if(result.pending)pending.push(result.pending);}
    if(!unchanged(first,await recipes()))throw new Error('The lease changed during component preparation. Existing PDFs are unchanged.');
    const presentation=await analyzePresentation(parts,{runtime:root.dataset.pdfRuntime,worker:root.dataset.pdfWorker,assets:root.dataset.pdfAssets},{signal:abort.signal,progress:message});
    const result=await runWorker(root.dataset.workerUrl,{parts,libraryUrl:root.dataset.libraryUrl,presentation,policy:VERSION},parts.map(part=>part.bytes));
    if(!validBytes(result.bytes)||!validSections(result))throw new Error('The complete PDF sequence could not be verified.');
    if(!unchanged(first,await recipes()))throw new Error('The lease changed during assembly. No new Full Lease was retained.');
    stopped();
    let retained=true;
    // Retain only after the complete assembly and current-input checks succeed.
    for(const entry of pending)retained=(await retain(entry))&&retained;
    const entry={key,blob:new Blob([result.bytes],{type:'application/pdf'}),sha256:await checksum(result.bytes),created:Date.now(),pages:result.pages,sections:result.sections,components:identities(first)};
    retained=(await retain(entry))&&retained;
    return {...entry,fingerprint,retained};
  }
  async function api(response){
    let value;
    try{value=await response.json();}catch(_){throw new Error('Storage could not be confirmed. Reopen Output; earlier PDFs are unchanged.');}
    if(!response.ok)throw new Error(value.error||'Storage could not be confirmed. Earlier PDFs are unchanged.');
    return value;
  }
  async function storageState(){
    const response=await fetch(root.dataset.storeUrl,{credentials:'same-origin',cache:'no-store',redirect:'error',signal:abort.signal});
    const state=await api(response);
    if(!state.scope?.user||String(state.scope.property)!==root.dataset.property||String(state.scope.draft)!==root.dataset.draft||state.version!==VERSION||!Array.isArray(state.components)||JSON.stringify(state.components.map(pair=>pair[0]))!==JSON.stringify(ORDER))throw new Error('The lease/account or PDF policy changed. Reopen Output.');
    const expected=await checksum(new TextEncoder().encode(JSON.stringify([VERSION,state.components])));
    if(expected!==state.fingerprint)throw new Error('The saved component fingerprint could not be verified.');
    return state;
  }
  async function store(state,artifact=null){
    const data=new FormData();data.set('csrf_token',root.dataset.csrfToken);data.set('fingerprint',state.fingerprint);
    if(artifact){
      const limit=Math.min(state.max_bytes||0,10*1024*1024);
      if(!limit||artifact.blob.size>limit)throw new Error('The completed PDF is '+(artifact.blob.size/1048576).toFixed(2)+' MiB; the existing storage limit is 10 MiB. It was not uploaded. Earlier PDFs are unchanged.');
      data.set('pdf',artifact.blob,'AIT-Full-Lease-Agreement.pdf');data.set('sha256',artifact.sha256);
      data.set('manifest',JSON.stringify({version:VERSION,fingerprint:state.fingerprint,components:state.components,pages:artifact.pages,sections:artifact.sections}));
      message('Uploading and verifying the completed PDF in private storage…',96);
    }else{data.set('action','confirm_pending');message('Verifying the earlier storage attempt…');}
    return api(await fetch(root.dataset.storeUrl,{method:'POST',credentials:'same-origin',cache:'no-store',redirect:'error',signal:abort.signal,body:data}));
  }
  async function storedArtifact(state,key){
    const saved=state.document;
    if(!state.stored||!saved||!Number.isInteger(saved.size)||saved.size<=0||saved.size>10*1024*1024||!/^[0-9a-f]{64}$/.test(saved.sha256)||!validSections(saved))throw new Error('Stored PDF publication could not be verified.');
    const file=new URL(saved.file_url,location.origin),email=new URL(saved.email_url,location.origin);
    if(file.origin!==location.origin||email.origin!==location.origin)throw new Error('Invalid stored-document origin.');
    if(current?.key===key&&current.storedId===saved.id&&current.sha256===saved.sha256){current.emailUrl=email.href;return current;}
    message('Retrieving the verified stored Full Lease Agreement…',98);
    const response=await fetch(file,{credentials:'same-origin',cache:'no-store',redirect:'error',signal:abort.signal});
    if(!response.ok||!response.headers.get('Content-Type')?.includes('application/pdf')){
      if(!response.ok)await api(response);
      throw new Error('The stored PDF could not be retrieved. No replacement document was generated.');
    }
    const bytes=await response.arrayBuffer();
    if(!validBytes(bytes)||bytes.byteLength!==saved.size||await checksum(bytes)!==saved.sha256)throw new Error('The stored PDF size or checksum did not match. No success was confirmed.');
    stopped();
    const artifact={key,blob:new Blob([bytes],{type:'application/pdf'}),sha256:saved.sha256,pages:saved.pages,sections:saved.sections,components:state.components,created:Date.now(),fingerprint:state.fingerprint,storedId:saved.id,emailUrl:email.href,fileUrl:file.href};
    const {emailUrl,...cacheEntry}=artifact;
    artifact.retained=await retain(cacheEntry);stopped();artifact.url=URL.createObjectURL(artifact.blob);urls.add(artifact.url);current=artifact;
    return artifact;
  }
  async function assembleDocument(){
    const initial=await storageState(),key=cacheKey(initial.scope,'lease',initial.fingerprint);
    // Durable storage is checked before any component retrieval or local rendering.
    if(initial.stored)return storedArtifact(initial,key);
    const work=async()=>{
      let state=await storageState();
      if(state.fingerprint!==initial.fingerprint||!sameScope(state.scope,initial.scope))throw new Error('The lease changed. Reopen Output.');
      if(state.pending&&!state.stored)state=await store(state);
      if(state.stored)return storedArtifact(state,key);
      const first=await recipes();
      if(!sameScope(first[0].scope,state.scope)||JSON.stringify(identities(first))!==JSON.stringify(state.components))throw new Error('The component content changed. Reopen Output before storing it.');
      const local=await prepared(first,key,state.fingerprint);
      const stored=await store(state,local);
      // Retrieve the canonical stored bytes even if another client won publication.
      return storedArtifact(stored,key);
    };
    return navigator.locks?.request?navigator.locks.request('ait-browser-full-lease:'+key,{signal:abort.signal},work):work();
  }

  function ensureDocument(){
    if(!inflight)inflight=assembleDocument().finally(()=>{inflight=null;});
    return inflight;
  }
  async function run(action,ready=null){
    if(inflight||preparing)throw new Error('Full Lease preparation is already in progress.');
    abort=new AbortController();
    const watchdog=setTimeout(()=>abort.abort(new Error('Full Lease preparation did not finish. Existing PDFs are unchanged. Please retry.')),120000);
    let preview=null;
    if(action==='open'){
      preview=window.open('about:blank','_blank');
      if(preview){preview.opener=null;preview.document.title='Full Lease Agreement';}
    }
    preparing=preparationDialog();if(preview&&!preview.closed)preparing.add(preview.document);
    buttons.forEach(item=>{item.disabled=true;});message('Checking saved lease components…',5);
    try{
      const artifact=await ensureDocument();stopped();
      preparing?.update('Full Lease Agreement ready.',100);preparing?.close();preparing=null;
      if(ready){await ready(artifact);}
      else if(action==='email'){
        message('Opening Email for the stored Full Lease. Nothing is sent until Send Email is clicked.');
        window.location.assign(artifact.emailUrl);
      }else if(action==='open'){
        if(!preview||preview.closed)throw new Error('The Full Lease is ready. Allow pop-ups for Open PDF, or use Download PDF.');
        preview.location.replace(artifact.url);
        message('Opening the verified stored Full Lease Agreement ('+artifact.pages+' pages).'+(artifact.retained?'':' Browser retention is unavailable; this document remains available in this tab.'));
      }else{
        const link=document.createElement('a');link.href=artifact.url;link.download='AIT-Full-Lease-Agreement.pdf';document.body.appendChild(link);link.click();link.remove();
        message('Download requested for the same verified stored Full Lease Agreement ('+artifact.pages+' pages).'+(artifact.retained?'':' Browser retention is unavailable; this document remains available in this tab.'));
      }
    }catch(error){if(preview&&!preview.closed)preview.close();message(abort.signal.reason?.message||error.message||'The Full Lease could not be prepared. Existing documents are unchanged. Please retry.');throw error;}
    finally{clearTimeout(watchdog);preparing?.close();preparing=null;if(!closed)buttons.forEach(item=>{item.disabled=false;});}
  }
  for(const button of buttons)button.addEventListener('click',()=>run(button.dataset.fullAction).catch(()=>{}));
  window.addEventListener('pageshow',event=>{if(event.persisted)location.reload();});
  window.addEventListener('pagehide',()=>{closed=true;preparing?.close();preparing=null;abort.abort();for(const worker of workers)worker.terminate();workers.clear();for(const url of urls)URL.revokeObjectURL(url);urls.clear();});
  const workflow={run};workflows.set(root,workflow);return workflow;
}
const defaultRoot=document.querySelector('[data-browser-full-lease]');if(defaultRoot)fullLeaseWorkflow(defaultRoot);
