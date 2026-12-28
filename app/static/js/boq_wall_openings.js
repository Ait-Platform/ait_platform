/* Local wall-opening drafts. Only the explicit Save callback may persist. */
(() => {
 'use strict';
 const types=['Window','Door','Arch','Ventilation Opening','Other'];
 const number=value=>value===''||value==null?null:Number(String(value).replace(',','.'));
 const area=row=>{
  if(row.removed)return 0;
  const direct=number(row.area_m2);if(['Arch','Other'].includes(row.type)&&direct!==null)return direct;
  const w=number(row.width_mm),h=number(row.height_mm),q=number(row.qty);
  return [w,h,q].some(v=>v===null||!Number.isFinite(v))?null:w*h*q/1000000;
 };
 let active=false;
 function open(reference,initial,onSave,reserved=[]){
  if(active)return;active=true;
  const rows=structuredClone(initial);let editing=null,saving=false;
  const originalReferences=new Map(initial.map(row=>[row.key,String(row.reference||'').trim().toUpperCase()]));
  const prefixes={'Window':'W','Door':'D','Arch':'A','Ventilation Opening':'V','Other':'O'};
  function suggest(row){
   if(!row.key.startsWith('new:')||row._referenceAuto===false)return;
   const prefix=prefixes[row.type],pattern=new RegExp('^'+prefix+'(\\d+)$','i');let largest=0n;
   for(const other of [...reserved,...rows]){
    if(other.key===row.key)continue;
    const match=String(other.reference||'').trim().match(pattern);
    if(match){const current=BigInt(match[1]);if(current>largest)largest=current;}
   }
   row.reference=prefix+String(largest+1n);row._referenceAuto=true;
  }
  const dialog=document.createElement('dialog');dialog.className='rounded-xl border border-slate-300 bg-white p-5 shadow-xl';dialog.style.cssText='width:min(64rem,calc(100vw - 2rem));max-height:90vh';
  dialog.innerHTML='<h2 class="text-xl font-bold"></h2><div class="flex justify-end gap-2 my-3"><button type="button" data-add class="rounded border bg-green-100 px-4 py-2">Add</button><button type="button" data-save class="rounded bg-slate-800 text-white px-4 py-2">Save</button><button type="button" data-close class="rounded border px-4 py-2">Close</button></div><p data-error role="alert" class="text-red-800" hidden></p><div class="overflow-x-auto"><table class="w-full text-sm text-left"><thead><tr><th>Reference</th><th>Type</th><th>Width (mm)</th><th>Height (mm)</th><th>Qty</th><th>Area (m²)</th></tr></thead><tbody></tbody><tfoot><tr class="font-bold"><td colspan="5">Total opening area</td><td data-total class="text-right"></td></tr></tfoot></table></div>';
  dialog.querySelector('h2').textContent='Openings — '+reference;
  dialog.setAttribute('aria-label','Openings — '+reference);
  const body=dialog.querySelector('tbody'),error=dialog.querySelector('[data-error]');
  const fail=message=>{error.textContent=message;error.hidden=false;};
  function totals(){const values=rows.filter(r=>!r.removed).map(area);dialog.querySelector('[data-total]').textContent=values.some(v=>v===null)?'Incomplete':values.reduce((a,b)=>a+b,0).toFixed(3);}
  function render(){
   body.replaceChildren();
   for(const row of rows.filter(r=>!r.removed)){
    const tr=document.createElement('tr');tr.className='border-t';
    for(const field of ['reference','type','width_mm','height_mm','qty','area_m2']){
     const td=document.createElement('td');td.className='p-2';
     if(editing===row.key){
      const control=document.createElement(field==='type'?'select':'input');
      if(field==='type')for(const typ of types){const option=new Option(typ,typ);control.add(option);}
      else control.type='text';
      control.value=row[field]??'';control.className='w-full min-w-20 rounded border border-slate-300 p-2';control.setAttribute('aria-label',field);
      if(field!=='reference'&&field!=='type')control.inputMode='decimal';
      if(field==='area_m2'&&!['Arch','Other'].includes(row.type)){control.readOnly=true;const value=area(row);control.value=value===null?'':value.toFixed(3);}
      if(field==='area_m2'&&['Arch','Other'].includes(row.type))control.title='Direct total area for this row, including Qty. Leave blank to use rectangular dimensions.';
      control.addEventListener('input',()=>{row[field]=control.value;if(field==='reference')row._referenceAuto=false;error.hidden=true;const output=tr.querySelector('[data-area]');if(output&&!['Arch','Other'].includes(row.type)){const value=area(row);output.value=value===null?'':value.toFixed(3);}totals();});
      if(field==='type')control.addEventListener('change',()=>{suggest(row);if(!['Arch','Other'].includes(row.type))row.area_m2='';render();});
      if(field==='area_m2')control.dataset.area='';
      td.append(control);
     }else if(field==='reference'){
      const edit=document.createElement('button');edit.type='button';edit.className='text-blue-800 underline';edit.textContent=row.reference||'Edit opening';edit.addEventListener('click',()=>{if(saving)return;editing=row.key;render();});td.append(edit);
     }else td.textContent=field==='area_m2'?(area(row)?.toFixed(3)??'Incomplete'):row[field];
     if(field==='reference'){
      const remove=document.createElement('button');remove.type='button';remove.className='block text-sm text-red-800 underline';remove.textContent='Remove';remove.addEventListener('click',()=>{if(!saving&&confirm('Remove '+(row.reference||'this opening')+'? Its history will be retained.')){if(row.key.startsWith('new:'))rows.splice(rows.indexOf(row),1);else row.removed=true;render();}});td.append(remove);
     }
     tr.append(td);
    }
    body.append(tr);
   }
   totals();
  }
  function close(){if(saving)return;dialog.close();dialog.remove();active=false;}
  dialog.querySelector('[data-add]').addEventListener('click',()=>{if(saving)return;const row={key:'new:'+crypto.randomUUID(),reference:'',type:'Window',width_mm:'',height_mm:'',qty:'1',area_m2:'',removed:false};rows.push(row);suggest(row);editing=row.key;render();body.lastElementChild?.querySelector('input')?.focus();});
  dialog.querySelector('[data-close]').addEventListener('click',close);
  dialog.addEventListener('cancel',event=>{event.preventDefault();close();});
  dialog.querySelector('[data-save]').addEventListener('click',async()=>{
   if(saving)return;
   const refs=new Set();
   for(const row of rows){
    if(!row.reference.trim()||refs.has(row.reference.trim().toLowerCase())){fail('Use a unique reference for every opening, including removed rows.');return;}
    const reference=row.reference.trim().toUpperCase();
    if(originalReferences.get(row.key)!==reference&&reserved.some(other=>other.key!==row.key&&String(other.reference||'').trim().toUpperCase()===reference)){fail(row.reference+': this reference is already used in the selected Block and Level.');return;}
    refs.add(row.reference.trim().toLowerCase());
    if(!row.removed&&(area(row)===null||area(row)<=0||!Number.isInteger(number(row.qty))||number(row.qty)<=0)){fail(row.reference+': enter complete positive dimensions/area and a whole quantity.');return;}
   }
   saving=true;dialog.querySelectorAll('button,input,select').forEach(el=>el.disabled=true);
   try{await onSave(structuredClone(rows));saving=false;close();}
   catch(failure){fail(failure.message);saving=false;dialog.querySelectorAll('button,input,select').forEach(el=>el.disabled=false);}
  });
  document.body.append(dialog);render();dialog.showModal();
 }
 window.BOQWallOpenings={open,area};
})();
