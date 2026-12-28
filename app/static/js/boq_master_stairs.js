/* Local geometry drafts for the existing staircase quantity engine; no requests on input. */
(() => {
 'use strict';
 const n=value=>value===''||value==null?null:Number(String(value).replace(',','.'));
 function suggest(data){
  const height=n(data.floor_height_mm)||n(data.height_override_mm),preferred=n(data.preferred_riser_mm),flights=n(data.flight_count)??((n(data.intermediate_landings)??-1)+1);
  if(!height||!preferred||!Number.isInteger(flights)||flights<1||flights>21)return null;
  const total=Math.ceil(height/preferred),counts=Array.from({length:flights},(_,i)=>Math.floor(total/flights)+(i<total%flights?1:0));
  if(counts.some(value=>value<2||value>10000))return null;
  return {height,total,counts,riser:height/total};
 }
 function preview(data){
  const height=n(data.height_override_mm)||n(data.floor_height_mm),preferred=n(data.preferred_riser_mm),tread=n(data.tread_depth_mm);
  const simplified=n(data.flight_count)!==null,flights=simplified?n(data.flight_count):(n(data.intermediate_landings)??-1)+1;
  if(!height||!preferred||!tread||!Number.isInteger(flights)||flights<1||flights>21)return null;
  const target=Math.ceil(height/preferred);
  const counts=Array.from({length:flights},(_,i)=>(data.riser_mode==='automatic'?null:n(data.flights?.[i]?.risers))??(simplified?Math.floor(target/flights)+(i<target%flights?1:0):Math.max(2,Math.ceil(height/flights/preferred))));
  if(counts.some(v=>!Number.isInteger(v)||v<2||v>10000))return null;
  const sum=counts.reduce((a,b)=>a+b,0),rows=[];let before=0;
  for(let i=0;i<flights;i++){
   const after=i===flights-1?height:n(data.landings?.[i]?.height_mm)??(simplified?height*counts.slice(0,i+1).reduce((a,b)=>a+b,0)/sum:height*(i+1)/flights);
   if(after<=before||after>height)return null;
   const entry=data.flights?.[i]||{},rise=after-before,steps=counts[i]-1,run=n(entry.run_mm)??steps*(n(entry.tread_depth_mm)??tread),slope=n(entry.sloping_length_mm)??Math.hypot(rise,run);
   rows.push({risers:counts[i],riser:rise/counts[i],treads:steps,run,slope});before=after;
  }
  return {risers:sum,rows};
 }
 let active=false;
 function landings(reference,source,slabs,onSave){
  if(active)return;active=true;let saving=false;const data=structuredClone(source);data.landings??=[];
  const count=n(data.flight_count)??((n(data.intermediate_landings)??0)+1);
  while(data.landings.length<count-1)data.landings.push({coverage:'unconfirmed',slab_key:''});
  const dialog=document.createElement('dialog');dialog.className='rounded-xl border bg-white p-5 shadow-xl';dialog.style.cssText='width:min(64rem,calc(100vw - 2rem));max-height:90vh';
  dialog.innerHTML='<h2 class="font-bold text-xl"></h2><div class="flex justify-end gap-2 my-3"><button type="button" data-add class="rounded border bg-green-100 px-4 py-2">Add</button><button type="button" data-save class="rounded bg-slate-800 text-white px-4 py-2">Save</button><button type="button" data-close class="rounded border px-4 py-2">Close</button></div><p data-error role="alert" hidden class="text-red-800"></p><div class="overflow-x-auto"><table class="w-full text-sm"><thead><tr><th>Landing</th><th>Length (mm)</th><th>Width (mm)</th><th>Thickness (mm)</th><th>Area (m²)</th><th>Volume (m³)</th><th>Counted in</th><th></th></tr></thead><tbody></tbody><tfoot><tr class="font-bold"><td colspan="4">Total staircase landings</td><td data-area></td><td data-volume></td><td colspan="2"></td></tr></tfoot></table></div>';
  dialog.querySelector('h2').textContent='Landings — '+reference;dialog.setAttribute('aria-label','Landings — '+reference);
  const body=dialog.querySelector('tbody'),error=dialog.querySelector('[data-error]');
  const fail=message=>{error.textContent=message;error.hidden=false;};
  function totals(){let area=0,volume=0,complete=true;for(const [i,row]of data.landings.entries()){
   const l=n(row.length_mm),w=n(row.width_mm),t=n(row.thickness_mm),a=l!==null&&w!==null?l*w/1000000:null,v=a!==null&&t!==null?a*t/1000:null;
   const tr=body.children[i];if(tr){tr.querySelector('[data-row-area]').textContent=a===null?'—':a.toFixed(2);tr.querySelector('[data-row-volume]').textContent=v===null?'—':v.toFixed(2);}
   area+=a||0;if(v===null||row.coverage==='unconfirmed')complete=false;if(row.coverage!=='slab')volume+=v||0;
  }dialog.querySelector('[data-area]').textContent=area.toFixed(2);dialog.querySelector('[data-volume]').textContent=complete?volume.toFixed(2):'Incomplete';}
  function render(){body.replaceChildren();for(const [i,row]of data.landings.entries()){
   const tr=document.createElement('tr');tr.className='border-t';const label=document.createElement('td');label.className='p-2';label.textContent='L'+String(i+1).padStart(2,'0');tr.append(label);
   for(const key of ['length_mm','width_mm','thickness_mm']){
    const td=document.createElement('td'),control=document.createElement('input');control.type='text';control.inputMode='decimal';control.value=row[key]??'';control.className='w-28 max-w-full rounded border p-2';control.setAttribute('aria-label',key);control.addEventListener('input',()=>{row[key]=control.value.trim().replace(',','.');error.hidden=true;totals();});td.append(control);tr.append(td);
   }
   for(const field of ['area','volume']){const td=document.createElement('td');td.dataset['row'+field[0].toUpperCase()+field.slice(1)]='';td.className='p-2 text-right';tr.append(td);}
   const cell=document.createElement('td'),coverage=document.createElement('select');coverage.className='rounded border p-2';coverage.add(new Option('Confirm coverage','unconfirmed'));coverage.add(new Option('Staircase only','stairs'));
   if(!row.coverage||row.coverage==='legacy')coverage.add(new Option('Saved legacy coverage','legacy'));
   for(const slab of slabs)coverage.add(new Option('Slab / '+slab.reference,slab.key));
   if(row.coverage==='slab'&&!slabs.some(s=>s.key===row.slab_key))coverage.add(new Option('Saved slab association',row.slab_key));
   coverage.value=row.coverage==='slab'?row.slab_key:row.coverage||'legacy';coverage.addEventListener('change',()=>{row.coverage=['unconfirmed','stairs','legacy'].includes(coverage.value)?coverage.value:'slab';row.slab_key=row.coverage==='slab'?coverage.value:'';totals();});cell.append(coverage);tr.append(cell);
   const action=document.createElement('td'),remove=document.createElement('button');remove.type='button';remove.textContent='Remove';remove.className='text-red-800 underline';remove.addEventListener('click',()=>{if(!saving&&confirm('Remove this landing from the new arrangement? Saved history will be retained.')){data.landings.splice(i,1);render();}});action.append(remove);tr.append(action);body.append(tr);
  }totals();}
  function close(){if(saving)return;dialog.close();dialog.remove();active=false;}
  dialog.querySelector('[data-add]').addEventListener('click',()=>{if(!saving){data.landings.push({coverage:'unconfirmed',slab_key:''});render();body.lastElementChild.querySelector('input').focus();}});
  dialog.querySelector('[data-close]').addEventListener('click',close);dialog.addEventListener('cancel',event=>{event.preventDefault();close();});
  dialog.querySelector('[data-save]').addEventListener('click',async()=>{
   if(saving)return;
   for(const row of data.landings){if(['length_mm','width_mm','thickness_mm'].some(key=>!Number.isFinite(n(row[key]))||n(row[key])<=0)){fail('Enter positive Length, Width and Thickness for every landing.');return;}if(row.coverage==='unconfirmed'){fail('Confirm whether each landing is counted in stairs or a measured slab.');return;}}
   saving=true;dialog.querySelectorAll('input,select,button').forEach(el=>el.disabled=true);
   try{await onSave(data);saving=false;close();}catch(failure){fail(failure.message);saving=false;dialog.querySelectorAll('input,select,button').forEach(el=>el.disabled=false);}
  });
  document.body.append(dialog);render();dialog.showModal();
 }
 window.BOQMasterStairs={preview,suggest,landings};
})();
