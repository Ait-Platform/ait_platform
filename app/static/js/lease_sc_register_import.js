(function () {
  'use strict';
  const dialog=document.getElementById('sc-import-dialog'),button=document.getElementById('sc-import');
  if(!dialog || !button)return;
  const form=document.getElementById('sc-import-form'),file=form.elements.source,review=document.getElementById('sc-import-review'),status=document.getElementById('sc-import-status'),check=document.getElementById('sc-import-confirmed'),confirm=document.getElementById('sc-import-confirm'),preview=document.getElementById('sc-import-preview'),close=document.getElementById('sc-import-close');
  let token='',source=null,busy=false,objectURL='';
  function reset() { token='';source=null;review.hidden=true;check.checked=false;confirm.disabled=true;if(objectURL)URL.revokeObjectURL(objectURL);objectURL='';document.getElementById('sc-import-source-pdf').src='about:blank'; }
  function render(id,clauses,legacy=[]) {
    const root=document.getElementById(id);root.replaceChildren();
    clauses.forEach((clause,i)=>{const section=document.createElement('section'),title=document.createElement('h4');title.className='font-semibold mt-4';title.textContent=window.PMSCRich.title(clause,i+1);section.append(title);if(clause.blocks)window.PMSCRich.draw(section,clause.blocks);else{const p=document.createElement('p');p.textContent=clause.text;p.style.whiteSpace='pre-wrap';section.append(p);}root.append(section);});
    legacy.forEach(row=>{const p=document.createElement('p');p.textContent=row.source+': '+row.text;p.style.whiteSpace='pre-wrap';root.append(p);});
    if(!root.childNodes.length)root.textContent='None recorded.';
  }
  button.addEventListener('click',()=>{if(!button.dispatchEvent(new CustomEvent('pm-sc-import-opening',{cancelable:true})))return;reset();form.reset();status.textContent='';dialog.showModal();file.focus();});
  file.addEventListener('change',()=>{reset();status.textContent='';});
  check.addEventListener('change',()=>{confirm.disabled=busy || !check.checked || !token;});
  close.addEventListener('click',()=>{if(!busy)dialog.close();});
  dialog.addEventListener('cancel',event=>{if(busy)event.preventDefault();});dialog.addEventListener('close',reset);
  async function send(action) {
    if(busy)return;
    if(action==='preview' && !form.reportValidity())return;
    if(action==='confirm' && (!token || !check.checked)){status.textContent='Preview and approve the replacement before saving.';return;}
    if(action==='confirm' && source!==file.files[0]){status.textContent='The selected source changed. Preview it again before saving.';return;}
    const selected=file.files[0];if(!selected || selected.size>10*1024*1024){status.textContent='Choose a source up to 10 MB.';return;}
    if(action==='preview')reset();
    busy=true;preview.disabled=true;confirm.disabled=true;close.disabled=true;file.disabled=true;check.disabled=true;
    status.textContent=action==='preview'?'Preparing preview…':'Saving reviewed Special Conditions…';
    try {
      const data=new FormData(form);data.set('source',selected);data.set('action',action);if(action==='confirm'){data.set('token',token);data.set('confirmed','yes');}
      const response=await fetch(form.action,{method:'POST',body:data,credentials:'same-origin',cache:'no-store',redirect:'error',headers:{Accept:'application/json'}});
      const result=await response.json().catch(()=>({error:'Import was not confirmed. Reopen the register before retrying.'}));
      if(!response.ok)throw new Error(result.error || 'Import could not be confirmed.');
      if(action==='confirm'){if(result.saved!==true || !result.url || String(result.draft_id)!==form.elements.draft_id.value || Number(result.version)<=Number(form.elements.version.value))throw new Error('Save was not confirmed.');window.location.assign(result.url);return;}
      if(String(result.draft_id)!==form.elements.draft_id.value || String(result.version)!==form.elements.version.value)throw new Error('The preview belongs to a different lease or version. Reopen this register.');
      reset();token=result.token;source=selected;render('sc-import-existing',result.existing,result.legacy);render('sc-import-proposed',result.clauses);
      objectURL=URL.createObjectURL(selected);const link=document.getElementById('sc-import-source');link.href=objectURL;link.download=selected.name;link.textContent='Open '+selected.name;
      const frame=document.getElementById('sc-import-source-pdf');frame.hidden=!/\.pdf$/i.test(selected.name);if(!frame.hidden)frame.src=objectURL;
      status.textContent=result.warnings.join('\n');review.hidden=false;
    } catch(error){status.textContent=error.message;if(action==='confirm'){token='';check.checked=false;}}
    finally {busy=false;preview.disabled=false;close.disabled=false;file.disabled=false;check.disabled=false;confirm.disabled=!check.checked || !token;}
  }
  form.addEventListener('submit',event=>{event.preventDefault();send('preview');});
  confirm.addEventListener('click',()=>send('confirm'));
})();
