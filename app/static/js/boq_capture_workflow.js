/* Register -> capture uses the same row controls, identities and calculation engine. */
(()=>{
 const form=document.getElementById('boq-basic-form'),workspace=document.getElementById('boq-capture-workspace');if(!form||!workspace)return;
 const model=JSON.parse(document.getElementById('boq-measurement-model').textContent);
 const panel=workspace.parentElement,table=document.getElementById('boq-capture-table'),target=document.getElementById('boq-capture-body'),cards=document.getElementById('boq-capture-cards'),save=document.getElementById('boq-capture-save'),cancel=document.getElementById('boq-capture-cancel');let active=null,pendingRemoval=null;
 const signal=editing=>document.dispatchEvent(new CustomEvent('boq-capture-state',{detail:{editing}}));
 function open(row,snapshot,isNew=false){
  if(active)return;
  const body=row.parentElement,register=body.tagName==='TBODY'?body.closest('.overflow-x-auto'):body,details=[...panel.querySelectorAll('[data-details-key]')].find(el=>el.dataset.detailsKey===row.dataset.scheduleKey),heading=document.getElementById('boq-schedule-heading')||panel.querySelector('[data-measure-heading]');
  const marker=document.createComment('Register row'),detailMarker=document.createComment('Register details');row.before(marker);if(details)details.before(detailMarker);
  const costs=[...form.querySelectorAll('[data-field]')].map(input=>({input,value:window.BOQDecimalInputs?.read(input)??input.value,override:input.dataset.rateOverride}));
  active={row,body,register,details,marker,detailMarker,snapshot,isNew,heading,costs,buttons:[],tools:[...panel.querySelectorAll('[data-register-tool]'),...(model.service_schedule?[...form.querySelectorAll('[data-service-register-only]')]:[])].map(el=>[el,el.hidden])};
  for(const [tool] of active.tools)tool.hidden=true;for(const el of panel.querySelectorAll('[data-capture-controls]'))el.hidden=false;
  row.boqSetEditing?.(true);
  for(const button of row.querySelectorAll('button'))if(['Edit','Done','Remove'].includes(button.textContent.trim())){active.buttons.push([button,button.hidden]);button.hidden=true;}
  const tabular=row.tagName==='TR';table.hidden=!tabular;cards.hidden=tabular;
  if(tabular){const head=body.closest('table').querySelector('thead');table.querySelector('thead').hidden=Boolean(model.service_schedule);table.querySelector('thead').replaceChildren(...(head?[...head.children].map(el=>el.cloneNode(true)):[]));target.append(row);if(details)target.append(details);}
  else{cards.append(row);if(details)cards.append(details);}
  register.hidden=true;if(heading)heading.hidden=true;workspace.hidden=false;signal(true);
  row.querySelector('input:not([type=hidden]):not(:disabled):not([readonly]),select:not(:disabled)')?.focus();
 }
 function discard(){
  if(!active)return;const old=active;active=null;
  if(old.isNew){old.row.remove();old.details?.remove();old.marker.remove();old.detailMarker.remove();window.BOQMeasurementEditor?.discard?.(old.row.dataset.scheduleKey||old.row.dataset.measureKey);}
  else{old.marker.replaceWith(old.row);if(old.details)old.detailMarker.replaceWith(old.details);old.row.boqSetEditing?.(false);for(const [button,hidden] of old.buttons)button.hidden=hidden;}
  window.BOQMeasurementEditor?.restore(old.snapshot);
  for(const saved of old.costs){window.BOQDecimalInputs?.set(saved.input,saved.value);if(saved.override!==undefined)saved.input.dataset.rateOverride=saved.override;}
  if(old.details&&!old.isNew)old.details.hidden=true;
  for(const [tool,hidden] of old.tools)tool.hidden=hidden;for(const el of panel.querySelectorAll('[data-capture-controls]'))el.hidden=true;
  old.register.hidden=false;if(old.heading)old.heading.hidden=false;workspace.hidden=true;signal(false);
  const error=document.getElementById('boq-basic-error');error.hidden=true;error.dataset.saveError='0';document.dispatchEvent(new Event('boq-measurements-change'));
 }
 document.addEventListener('boq-save-failed',()=>{if(!pendingRemoval)return;window.BOQMeasurementEditor?.restore(pendingRemoval.snapshot);const row=[...panel.querySelectorAll('[data-schedule-key],[data-measure-key]')].find(el=>(el.dataset.scheduleKey||el.dataset.measureKey)===pendingRemoval.key);if(row){row.hidden=pendingRemoval.hidden;row.classList.remove('opacity-60');row.boqSetEditing?.(false);}pendingRemoval=null;});
 save.addEventListener('click',()=>form.requestSubmit());cancel.addEventListener('click',discard);
 window.BOQCaptureWorkflow={open,discard,noteRemoval(row,snapshot){pendingRemoval={key:row.dataset.scheduleKey||row.dataset.measureKey,snapshot,hidden:row.hidden};},get key(){return active?.row.dataset.scheduleKey||active?.row.dataset.measureKey||null;},get active(){return Boolean(active);},setBusy(state){for(const button of panel.querySelectorAll('button'))button.disabled=state.busy;save.disabled=state.busy||state.uncertain;cancel.disabled=state.busy;}};
})();
