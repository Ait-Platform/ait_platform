/* Individual PDF preview only. Stage 2 assembly and Stage 3 upload/email are absent. */
(() => {
  'use strict';
  const root=document.querySelector('[data-browser-lease-pdf]');if(!root)return;
  const status=root.querySelector('[data-status]'),download=root.querySelector('[data-download]');
  const viewport=root.querySelector('.lease-pdf-viewport'),canvas=root.querySelector('canvas'),pageInput=root.querySelector('[data-page]');
  const controls=Object.fromEntries([...root.querySelectorAll('[data-control]')].map(node=>[node.dataset.control,node]));
  let worker=null,objectUrl=null,task=null,pdf=null,renderTask=null,page=1,zoom=1,busy=false,closed=false;
  const checksum=async bytes=>[...new Uint8Array(await crypto.subtle.digest('SHA-256',bytes))].map(value=>value.toString(16).padStart(2,'0')).join('');
  async function metadata(){
    const response=await fetch(root.dataset.recipeUrl,{credentials:'same-origin',cache:'no-store',redirect:'error'});
    if(!response.ok)throw new Error(response.status===401||response.status===403?'Sign in again before opening this lease.':'The saved component could not be retrieved. No document was changed.');
    return response.json();
  }
  function database(){return new Promise((resolve,reject)=>{
    const request=indexedDB.open('ait-lease-component-pdfs',1);let expired=false;const timer=setTimeout(()=>{expired=true;reject(new Error('Browser cache unavailable'));},2500);
    request.onupgradeneeded=()=>request.result.createObjectStore('pdfs',{keyPath:'key'});
    request.onsuccess=()=>{clearTimeout(timer);const db=request.result;if(expired){db.close();return;}db.onversionchange=()=>db.close();resolve(db);};
    request.onerror=()=>{clearTimeout(timer);reject(request.error);};request.onblocked=()=>{clearTimeout(timer);reject(new Error('Browser cache unavailable'));};
  });}
  async function cached(key){
    try{const db=await database();return await new Promise((resolve,reject)=>{
      const transaction=db.transaction('pdfs','readonly'),request=transaction.objectStore('pdfs').get(key);let result;
      request.onsuccess=()=>{result=request.result;};transaction.oncomplete=()=>{db.close();resolve(result);};transaction.onerror=()=>{db.close();reject(transaction.error);};
    });}catch(_){return null;}
  }
  async function retain(entry){
    try{const db=await database();await new Promise((resolve,reject)=>{
      const transaction=db.transaction('pdfs','readwrite'),store=transaction.objectStore('pdfs');
      const all=store.getAll();all.onsuccess=()=>{
        // Bound derived browser cache only; never source uploads, document history or folder handles.
        const rows=all.result.filter(row=>row.key!==entry.key).sort((a,b)=>a.created-b.created);
        let size=rows.reduce((sum,row)=>sum+(row.blob?.size||0),0)+entry.blob.size;
        while(rows.length&&(size>64*1024*1024||rows.length>=40)){const oldest=rows.shift();size-=oldest.blob?.size||0;store.delete(oldest.key);}
        store.put(entry);
      };
      transaction.oncomplete=()=>{db.close();resolve();};transaction.onerror=transaction.onabort=()=>{db.close();reject(transaction.error);};
    });return true;}catch(_){return false;}
  }
  function generate(recipe){return new Promise((resolve,reject)=>{
    worker=new Worker(recipe.worker_url);const timer=setTimeout(()=>{worker?.terminate();worker=null;reject(new Error('Local PDF generation did not finish. No saved document was changed.'));},90000);
    worker.onmessage=event=>{clearTimeout(timer);worker.terminate();worker=null;event.data.error?reject(new Error(event.data.error)):resolve(event.data.bytes);};
    worker.onerror=()=>{clearTimeout(timer);worker.terminate();worker=null;reject(new Error('Local PDF generation failed. No server renderer was used.'));};
    worker.postMessage(recipe);
  });}
  function update(){
    for(const button of Object.values(controls))button.disabled=!pdf||busy;
    controls.previous.disabled=!pdf||busy||page<=1;controls.next.disabled=!pdf||busy||page>=pdf.numPages;
    pageInput.disabled=!pdf||busy;pageInput.value=page;pageInput.max=pdf?.numPages||1;
    root.querySelector('[data-page-count]').textContent=pdf?'of '+pdf.numPages:'of 0';
  }
  async function show(){
    if(!pdf||busy||closed)return;busy=true;update();
    try{
      const sheet=await pdf.getPage(page),base=sheet.getViewport({scale:1});
      const fit=Math.max(0.1,Math.min((viewport.clientWidth-8)/base.width,(viewport.clientHeight-8)/base.height));
      const view=sheet.getViewport({scale:fit*zoom}),ratio=Math.min(window.devicePixelRatio||1,2);
      canvas.width=Math.ceil(view.width*ratio);canvas.height=Math.ceil(view.height*ratio);canvas.style.width=view.width+'px';canvas.style.height=view.height+'px';
      renderTask=sheet.render({canvasContext:canvas.getContext('2d'),viewport:view,transform:ratio===1?null:[ratio,0,0,ratio,0,0]});await renderTask.promise;renderTask=null;sheet.cleanup();
    }finally{busy=false;update();}
  }
  controls.previous.onclick=()=>{if(!busy&&page>1){page--;show().catch(failed);}};
  controls.next.onclick=()=>{if(!busy&&pdf&&page<pdf.numPages){page++;show().catch(failed);}};
  controls['zoom-in'].onclick=()=>{zoom=Math.min(3,zoom+0.25);show().catch(failed);};
  controls['zoom-out'].onclick=()=>{zoom=Math.max(0.5,zoom-0.25);show().catch(failed);};
  pageInput.onchange=()=>{const target=Number(pageInput.value);if(Number.isInteger(target)&&pdf&&target>=1&&target<=pdf.numPages){page=target;show().catch(failed);}else update();};
  pageInput.onkeydown=event=>{if(event.key==='Enter'){event.preventDefault();pageInput.onchange();}};
  function failed(error){if(!closed)status.textContent=error.message||'The individual PDF is unavailable.';}
  async function open(){
    const recipe=await metadata();if(closed)return;
    const key=JSON.stringify([recipe.scope.user,recipe.scope.property,recipe.scope.draft,recipe.component,recipe.fingerprint]);
    const prior=await cached(key);let bytes,reused=false,persisted=true;
    if(prior?.blob){const candidate=await prior.blob.arrayBuffer();if(await checksum(candidate)===prior.sha256&&(!recipe.source||prior.sha256===recipe.source.sha256)){bytes=candidate;reused=true;}}
    if(!bytes){
      if(recipe.source){
        status.textContent='Retrieving the existing '+recipe.label+' PDF…';
        const response=await fetch(recipe.source_url,{credentials:'same-origin',cache:'no-store',redirect:'error'});
        if(!response.ok||!response.headers.get('Content-Type')?.includes('application/pdf'))throw new Error('The existing PDF could not be verified. No converted substitute was generated.');
        bytes=await response.arrayBuffer();if(await checksum(bytes)!==recipe.source.sha256)throw new Error('Stored PDF checksum did not match.');
      }else{status.textContent='Generating '+recipe.label+' locally for visual review…';bytes=await generate(recipe);}
      if(bytes.byteLength>64*1024*1024||new TextDecoder().decode(new Uint8Array(bytes,0,5))!=='%PDF-')throw new Error('The component is not a supported PDF.');
    }
    // Reauthorise after local work; a stale tab must not publish changed/cross-account particulars.
    const fresh=await metadata();if(fresh.fingerprint!==recipe.fingerprint)throw new Error('The component changed. Reopen it to use the current saved content.');
    if(closed)return;
    const blob=new Blob([bytes],{type:'application/pdf'});
    const library=await import(root.dataset.pdfRuntime);library.GlobalWorkerOptions.workerSrc=root.dataset.pdfWorker;
    task=library.getDocument({data:new Uint8Array(bytes.slice(0)),isEvalSupported:false,cMapUrl:root.dataset.pdfAssets+'cmaps/',cMapPacked:true,standardFontDataUrl:root.dataset.pdfAssets+'standard_fonts/',wasmUrl:root.dataset.pdfAssets+'wasm/'});
    pdf=await task.promise;if(closed)return;await show();
    if(!reused)persisted=await retain({key,blob,sha256:await checksum(bytes),created:Date.now()});
    if(closed)return;
    objectUrl=URL.createObjectURL(blob);download.href=objectUrl;download.download='AIT-Lease-'+recipe.component+'-REVIEW.pdf';download.hidden=false;
    status.textContent=(reused?'Retrieved the retained component PDF.':recipe.source?'Retrieved the existing PDF unchanged.':'Generated locally. Review wording and layout before proceeding.')+(persisted?'':' Browser retention is unavailable; download remains available.');
  }
  window.addEventListener('pagehide',()=>{closed=true;worker?.terminate();renderTask?.cancel();task?.destroy().catch(()=>{});if(objectUrl)URL.revokeObjectURL(objectUrl);canvas.width=canvas.height=0;});
  update();open().catch(failed);
})();
