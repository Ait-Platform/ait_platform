/* Segment selection uses server-evaluated quantities; no measurement capture here. */
(()=>{
 const form=document.getElementById('boq-strip-form');if(!form)return;
 const data=JSON.parse(document.getElementById('boq-strip-data').textContent),description=document.getElementById('boq-strip-description'),price=document.getElementById('boq-strip-price'),all=document.getElementById('boq-strip-all'),save=document.getElementById('boq-strip-save'),error=document.getElementById('boq-strip-error');
 let busy=false,uncertain=false,descriptionChanged=false;
 const money=value=>Number(value).toLocaleString('en-ZA',{minimumFractionDigits:2,maximumFractionDigits:2});
 const defaults=data.prices.length===1?data.prices[0]:null;if(defaults)price.value=defaults.source_key;
 const priorNames=[...new Set(data.rows.filter(row=>row.cost_id&&row.description).map(row=>row.description))];if(priorNames.length===1)description.value=priorNames[0];else if(!data.rows.some(row=>row.cost_id)&&defaults)description.value=defaults.description;
 const rows=[...form.querySelectorAll('[data-strip-key]')].map(element=>{
  const source=data.rows.find(row=>row.key===element.dataset.stripKey),checkbox=element.querySelector('[data-strip-select]'),rate=element.querySelector('[data-strip-rate]');
  const row={element,source,checkbox,rate,priceSource:source.cost_id?source.source:(defaults?.source_key||'')};if(!source.cost_id&&defaults&&!rate.disabled)rate.value=defaults.effective_rate;
  rate.addEventListener('input',()=>{const chosen=data.prices.find(item=>item.source_key===price.value);row.priceSource=chosen&&rate.value!==''&&Number(rate.value)===Number(chosen.effective_rate)?chosen.source_key:(source.cost_id&&Number(rate.value)===Number(source.rate)?source.source:'');checkbox.checked=true;refresh();});
  checkbox.addEventListener('change',refresh);return row;
 });
 function refresh(){
  let total=0,count=0,invalid=false;const enabled=rows.filter(row=>!row.checkbox.disabled);
  for(const row of rows){const quantity=row.source.quantity===null?null:Number(row.source.quantity),rate=row.rate.value===''?null:Number(row.rate.value),valid=quantity!==null&&rate!==null&&Number.isFinite(rate)&&rate>=0;
   row.element.querySelector('[data-strip-total]').textContent=valid?money(quantity*rate):'?';
   row.element.querySelector('[data-strip-rate-label]').textContent=row.priceSource?(row.source.cost_id&&row.priceSource===row.source.source&&Number(row.rate.value)===Number(row.source.rate)?'Saved rate':'Price List'):'Provisional rate';
   if(row.checkbox.checked&&!row.checkbox.disabled){count++;if(valid)total+=quantity*rate;else invalid=true;}
  }
  all.checked=enabled.length>0&&enabled.every(row=>row.checkbox.checked);all.indeterminate=enabled.some(row=>row.checkbox.checked)&&!all.checked;
  document.getElementById('boq-strip-total').textContent=invalid?'Complete selected rates':money(total);save.disabled=busy||uncertain||!count||invalid||Boolean(data.unallocated.length);
 }
 all.addEventListener('change',()=>{for(const row of rows)if(!row.checkbox.disabled)row.checkbox.checked=all.checked;refresh();});
 description.addEventListener('input',()=>{descriptionChanged=true;});
 price.addEventListener('change',()=>{const choice=data.prices.find(entry=>entry.source_key===price.value);if(choice){description.value=choice.description;descriptionChanged=true;}for(const row of rows){if(row.rate.disabled)continue;row.priceSource=choice?.source_key||'';if(choice)row.rate.value=choice.effective_rate;}refresh();});
 form.addEventListener('submit',async event=>{
  event.preventDefault();if(busy||uncertain)return;error.hidden=true;
  const selected=rows.filter(row=>row.checkbox.checked&&!row.checkbox.disabled).map(row=>({key:row.source.key,revision:row.source.revision,rate:row.rate.value,source:row.priceSource||'',description:descriptionChanged?description.value:(row.source.cost_id&&row.source.description?row.source.description:description.value)}));
  if(!selected.length)return;const payload=new FormData(form);payload.set('capture_data',JSON.stringify({segments:selected}));busy=true;refresh();
  try{const response=await fetch(form.action,{method:'POST',body:payload,credentials:'same-origin',headers:{Accept:'application/json'}});
   if(response.redirected||response.status>=500||!response.headers.get('content-type')?.includes('application/json')){uncertain=true;throw Error('Save could not be confirmed. Reopen DC to review the saved Cost Lines before retrying.');}
   const result=await response.json();if(!response.ok||!result.saved)throw Error(result.error||'Unable to save selected segments.');
   document.dispatchEvent(new Event('boq-capture-clean'));location.assign(result.redirect);
  }catch(failure){uncertain=uncertain||failure instanceof TypeError;error.textContent=uncertain?'Save could not be confirmed. Reopen DC to review the saved Cost Lines before retrying.':failure.message;error.hidden=false;error.tabIndex=-1;error.focus();}
  finally{busy=false;refresh();}
 });
 refresh();
})();
