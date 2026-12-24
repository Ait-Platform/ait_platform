(function () {
  'use strict';
  const dialog=document.getElementById('sc-import-dialog'),button=document.getElementById('sc-import');
  if(!dialog || !button)return;
  const form=document.getElementById('sc-import-form'),file=form.elements.source,review=document.getElementById('sc-import-review'),status=document.getElementById('sc-import-status'),confirm=document.getElementById('sc-import-confirm'),preview=document.getElementById('sc-import-preview'),close=document.getElementById('sc-import-close');
  let token='',source=null,busy=false,objectURL='';
  function reset() { token='';source=null;review.hidden=true;confirm.disabled=true;if(objectURL)URL.revokeObjectURL(objectURL);objectURL='';document.getElementById('sc-import-source-pdf').src='about:blank'; }
  function render(clauses) {
    const root=document.getElementById('sc-import-proposed');root.replaceChildren();
    clauses.forEach((clause,i)=>{
      const section=document.createElement('section'),title=window.PMSCRich.title(clause,i+1);
      if(title){const h=document.createElement('h4');h.className='font-semibold mt-4';h.style.whiteSpace='pre-wrap';h.textContent=title;section.append(h);}
      if(clause.blocks)window.PMSCRich.draw(section,clause.blocks);
      else if(clause.text){const p=document.createElement('p');p.textContent=clause.text;p.style.whiteSpace='pre-wrap';section.append(p);}
      root.append(section);
    });
  }
  button.addEventListener('click',()=>{if(!button.dispatchEvent(new CustomEvent('pm-sc-import-opening',{cancelable:true})))return;reset();form.reset();status.textContent='';dialog.showModal();file.focus();});
  file.addEventListener('change',()=>{reset();status.textContent='';});
  close.addEventListener('click',()=>{if(!busy)dialog.close();});
  dialog.addEventListener('cancel',event=>{if(busy)event.preventDefault();});dialog.addEventListener('close',reset);
  async function send(action) {
    if(busy)return;
    if(action==='preview' && !form.reportValidity())return;
    if(action==='confirm' && !token){status.textContent='Preview the document before replacing the saved conditions.';return;}
    if(action==='confirm' && source!==file.files[0]){status.textContent='The selected source changed. Preview it again before saving.';return;}
    const selected=file.files[0];if(!selected || selected.size>10*1024*1024){status.textContent='Choose a source up to 10 MB.';return;}
    if(action==='preview')reset();
    busy=true;preview.disabled=true;confirm.disabled=true;close.disabled=true;file.disabled=true;
    status.textContent=action==='preview'?'Preparing preview…':'Saving Special Conditions…';
    try {
      const data=new FormData(form);data.set('source',selected);data.set('action',action);
      // Replace & Save is the deliberate confirmation; no second checkbox or submission step.
      if(action==='confirm'){data.set('token',token);data.set('confirmed','yes');}
      const response=await fetch(form.action,{method:'POST',body:data,credentials:'same-origin',cache:'no-store',redirect:'error',headers:{Accept:'application/json'}});
      const result=await response.json().catch(()=>({error:'Import was not confirmed. Reopen the register before retrying.'}));
      if(!response.ok)throw new Error(result.error || 'Import could not be confirmed.');
      if(action==='confirm'){
        if(result.saved!==true || !result.url || String(result.draft_id)!==form.elements.draft_id.value || !Number.isFinite(Number(result.version)) || Number(result.version)<=Number(form.elements.version.value))throw new Error('Save was not confirmed.');
        window.location.assign(result.url);return;
      }
      if(String(result.draft_id)!==form.elements.draft_id.value || String(result.version)!==form.elements.version.value)throw new Error('The preview belongs to a different lease or version. Reopen this register.');
      reset();token=result.token;source=selected;render(result.clauses);
      document.getElementById('sc-import-summary').textContent='Review the source content below. Replace & Save replaces the existing Special Conditions for this selected MAR014 lease.';
      objectURL=URL.createObjectURL(selected);const link=document.getElementById('sc-import-source');link.href=objectURL;link.download=selected.name;link.textContent='Open '+selected.name;
      const frame=document.getElementById('sc-import-source-pdf');frame.hidden=!/\.pdf$/i.test(selected.name);frame.parentElement.hidden=frame.hidden;if(!frame.hidden)frame.src=objectURL;
      status.textContent=(result.warnings || []).join('\n');review.hidden=false;
    } catch(error){status.textContent=error.message;if(action==='confirm')token='';}
    finally {busy=false;preview.disabled=false;close.disabled=false;file.disabled=false;confirm.disabled=!token;}
  }
  form.addEventListener('submit',event=>{event.preventDefault();send('preview');});
  confirm.addEventListener('click',()=>send('confirm'));
})();
