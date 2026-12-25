/* Output-only Stage 2. View Lease/Stage 1 are deliberately unchanged. */
import {checksum,cacheKey,retain,verifiedCache} from './lease_browser_pdf_cache.js?v=stage2-20261225';
const root=document.querySelector('[data-browser-full-lease]');
if(root){
  const ORDER=['cover','certificate','core','special_conditions','signature'];
  const VERSION='pdf-lib-1.17.1-footer-band-v1';
  const status=document.getElementById('lease-actions-status'),buttons=[...root.querySelectorAll('[data-full-action]')];
  const workers=new Set(),urls=new Set(),abort=new AbortController();let closed=false,inflight=null,current=null;
  const stopped=()=>{if(closed)throw new Error('PDF preparation cancelled.');};
  const message=text=>{if(!closed)status.textContent=text;};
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
    stopped();const worker=new Worker(url);workers.add(worker);
    const finish=()=>{clearTimeout(timer);worker.terminate();workers.delete(worker);};
    const timer=setTimeout(()=>{finish();reject(new Error('Browser PDF processing did not finish. Existing PDFs are unchanged.'));},90000);
    worker.onmessage=event=>{
      if(event.data.progress){message(event.data.progress);return;}
      finish();event.data.error?reject(new Error(event.data.error)):resolve(event.data);
    };
    worker.onerror=()=>{finish();reject(new Error('Browser PDF processing failed. No server renderer was used.'));};
    worker.postMessage(payload,transfer);
  });}
  function validBytes(bytes){return bytes.byteLength>=5&&bytes.byteLength<=64*1024*1024&&new TextDecoder().decode(new Uint8Array(bytes,0,5))==='%PDF-';}
  function validSections(entry){
    const sections=entry.sections;
    return Number.isInteger(entry.pages)&&entry.pages>0&&Array.isArray(sections)&&sections.length===5&&sections.every((row,index)=>row.component===ORDER[index]&&Number.isInteger(row.start)&&Number.isInteger(row.end)&&row.end>=row.start&&row.start===(index?sections[index-1].end+1:1))&&sections[4].end===entry.pages;
  }
  async function obtain(recipe){
    const key=cacheKey(recipe.scope,recipe.component,recipe.fingerprint),saved=await verifiedCache(key,recipe.source?.sha256);
    if(saved){message('Reusing '+recipe.label+'…');return {part:{component:recipe.component,label:recipe.label,bytes:saved.bytes,sha256:saved.sha256},pending:null};}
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
    return {part:{component:recipe.component,label:recipe.label,bytes,sha256},pending:{key,blob:new Blob([bytes],{type:'application/pdf'}),sha256,created:Date.now()}};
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
    for(const recipe of first){const result=await obtain(recipe);parts.push(result.part);if(result.pending)pending.push(result.pending);}
    if(!unchanged(first,await recipes()))throw new Error('The lease changed during component preparation. Existing PDFs are unchanged.');
    const result=await runWorker(root.dataset.workerUrl,{parts,libraryUrl:root.dataset.libraryUrl},parts.map(part=>part.bytes));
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
  async function assembleDocument(){
    const first=await recipes(),fingerprint=await checksum(new TextEncoder().encode(JSON.stringify([VERSION,identities(first)])));
    const key=cacheKey(first[0].scope,'lease',fingerprint);
    if(current?.key===key){if(!unchanged(first,await recipes()))throw new Error('The lease changed. Reopen Output.');return current;}
    const work=()=>prepared(first,key,fingerprint);
    const artifact=navigator.locks?.request?await navigator.locks.request('ait-browser-full-lease:'+key,work):await work();
    stopped();artifact.url=URL.createObjectURL(artifact.blob);urls.add(artifact.url);current=artifact;
    return artifact;
  }
  function ensureDocument(){
    if(!inflight)inflight=assembleDocument().finally(()=>{inflight=null;});
    return inflight;
  }
  for(const button of buttons)button.addEventListener('click',async()=>{
    if(inflight)return;
    let preview=null;
    if(button.dataset.fullAction==='open'){
      preview=window.open('about:blank','_blank');
      if(preview){preview.opener=null;preview.document.title='Full Lease Agreement';preview.document.body.textContent='Preparing the Full Lease Agreement…';}
    }
    buttons.forEach(item=>{item.disabled=true;});message('Checking saved lease components…');
    try{
      const artifact=await ensureDocument();stopped();
      if(button.dataset.fullAction==='open'){
        if(!preview)throw new Error('The Full Lease is ready. Allow pop-ups for Open PDF, or use Download PDF.');
        preview.location.replace(artifact.url);
        message('Opened the assembled Full Lease Agreement ('+artifact.pages+' pages).'+(artifact.retained?'':' Browser retention is unavailable; this document remains available in this tab.'));
      }else{
        const link=document.createElement('a');link.href=artifact.url;link.download='AIT-Full-Lease-Agreement.pdf';document.body.appendChild(link);link.click();link.remove();
        message('Download requested for the same assembled Full Lease Agreement ('+artifact.pages+' pages).'+(artifact.retained?'':' Browser retention is unavailable; this document remains available in this tab.'));
      }
    }catch(error){if(preview&&!preview.closed)preview.close();message(error.message||'The Full Lease could not be prepared. Existing documents are unchanged.');}
    finally{if(!closed)buttons.forEach(item=>{item.disabled=false;});}
  });
  window.addEventListener('pageshow',event=>{if(event.persisted)location.reload();});
  window.addEventListener('pagehide',()=>{closed=true;abort.abort();for(const worker of workers)worker.terminate();workers.clear();for(const url of urls)URL.revokeObjectURL(url);urls.clear();});
}
