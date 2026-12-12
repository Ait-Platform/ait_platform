/* Six-field strip capture; original lengths and historical step metadata remain preserved. */
(() => {
  const scope=document.getElementById('foundation-scope');
  scope?.querySelector('#foundation-block')?.addEventListener('change',()=>{scope.elements.measurement_node_id.disabled=true;scope.requestSubmit();});
  const form=document.getElementById('foundation-form');if(!form)return;
  const $=id=>document.getElementById(id),clone=value=>JSON.parse(JSON.stringify(value));
  const records=JSON.parse($('foundation-records').textContent),footprints=JSON.parse($('foundation-footprints').textContent);
  const capture=$('foundation-capture'),register=$('foundation-register'),error=$('foundation-error'),unit=$('foundation-unit');
  const fields={ffl:'foundation-ffl',slab_top:'foundation-slab-top',slab_thickness:'foundation-slab-thickness'};
  let draft={},side=null,source=null,busy=false,uncertain=false,editingReference=null;
  const overridden=new Set();
  const optionalNumber=value=>value===''||value==null?null:Number(value);
  function fail(message){error.textContent=message;error.hidden=false;error.tabIndex=-1;error.focus();}
  function input(label,value,change,options={}){
    const wrap=document.createElement('label'),caption=document.createElement('span'),field=document.createElement('input');caption.textContent=label;
    field.type=options.checkbox?'checkbox':options.text?'text':'number';
    if(options.checkbox)field.checked=Boolean(value);else field.value=value??'';
    if(!options.text && !options.checkbox){field.step='any';if(!options.signed)field.min='0';}
    if(options.integer){field.step='1';field.max=options.max??'100';}
    if(options.required)field.required=true;
    if(options.text)field.maxLength=80;
    field.addEventListener(options.checkbox?'change':'input',()=>change(options.checkbox?field.checked:field.value));
    wrap.append(caption,field);return {wrap,field};
  }
  function selection(label,value,choices,change){
    const wrap=document.createElement('label'),field=document.createElement('select');wrap.append(document.createTextNode(label));
    choices.forEach(([key,name])=>field.add(new Option(name,key)));field.value=value;
    field.addEventListener('change',()=>change(field.value));wrap.append(field);return {wrap,field};
  }
  function refs(){
    if(source)return source.data.footprint.segments.map(row=>row.reference);
    if(draft.footprint){const text=draft.footprint.trim().toUpperCase(),points=/[\s,;]/.test(text)?text.split(/[\s,;]+/):[...text];return points.map((point,i)=>point+points[(i+1)%points.length]);}
    return draft.sides.map(row=>row.reference);
  }
  function adjoining(){
    if(!side)return null;
    if(source||draft.footprint){const all=refs(),index=all.indexOf(side.reference);return index<0?null:draft.sides.find(row=>row.reference===all[(index+all.length-1)%all.length]);}
    const matches=draft.sides.filter(row=>row.reference!==side.reference&&row.reference.length===2&&side.reference.length===2&&row.reference[1]===side.reference[0]);
    return matches.length===1?matches[0]:null;
  }
  function retrieveGeometry(reference){
    if(draft.source_footprint_id)source=footprints.find(row=>row.id===draft.source_footprint_id)||null;
    else if(!form.elements.geometry_id.value){
      const matches=footprints.filter(row=>row.data.footprint.segments.some(segment=>segment.reference===reference));
      source=footprints.length===1?footprints[0]:matches.length===1?matches[0]:null;
    }else source=null;
    if(source){draft.source_footprint_id=source.id;draft.source_footprint_revision=source.revision;draft.footprint=source.data.footprint.labels;}
  }
  function endpoints(reference){
    if(source||draft.footprint){
      const raw=source?.data.footprint.labels||draft.footprint,text=raw.trim().toUpperCase(),points=/[\s,;]/.test(text)?text.split(/[\s,;]+/):[...text];
      const index=points.findIndex((point,i)=>point+points[(i+1)%points.length]===reference);
      if(index>=0)return [points[index],points[(index+1)%points.length]];
    }
    return /^[A-Z]{2}$/.test(reference)?[reference[0],reference[1]]:[];
  }
  function recordedDepth(row,end){
    return end?(row.depth_end??row.display_depth_end??row.end_bottom):(row.depth_start??row.display_depth_start??(row.continuous_start?row.resolved_start_bottom:row.start_bottom));
  }
  function pointDefault(point){
    if(!point)return '';
    const latest=draft.sides.find(row=>row.reference===draft.last_side_reference),values=[];
    for(const row of draft.sides){
      if(row.reference===side.reference)continue;
      const points=endpoints(row.reference);
      for(let index=0;index<2;index++)if(points[index]===point){const value=recordedDepth(row,index===1);if(value!=null&&value!==''){if(row===latest)return value;values.push(String(value));}}
    }
    const unique=[...new Set(values)];return unique.length===1?unique[0]:'';
  }
  function selectSide(reference){
    reference=(reference||'').trim().toUpperCase();retrieveGeometry(reference);overridden.clear();
    const existing=draft.sides.find(row=>row.reference===reference)||(draft.retired_sides||[]).find(row=>row.reference===reference);
    side=clone(existing||{reference,length:'',width:'',thickness:'',depth_start:'',depth_end:''});
    side.reference=reference;
    side.depth_start=side.depth_start??side.display_depth_start??(side.continuous_start?side.resolved_start_bottom??adjoining()?.end_bottom:side.start_bottom)??'';
    side.depth_end=side.depth_end??side.display_depth_end??side.end_bottom??'';
    if(!existing){
      const previous=draft.sides.find(row=>row.reference===draft.last_side_reference)||adjoining()||draft.sides[draft.sides.length-1];
      if(previous){side.width=previous.width??'';side.thickness=previous.thickness??'';}
      const points=endpoints(reference);side.depth_start=pointDefault(points[0]);side.depth_end=pointDefault(points[1]);
    }
    if(existing)side.length=existing.horizontal_length??existing.length??existing.original_horizontal_length??'';
    else if(source){const segment=source.data.footprint.segments.find(row=>row.reference===reference),factor={mm:1,cm:10,m:1000}[unit.value];side.length=factor&&segment?.length_mm!=null&&segment.length_mm!==''?String(Number(segment.length_mm)/factor):'';}
    renderSide();
  }
  function renderEstimate(){
    const host=$('foundation-concrete-preview');host.replaceChildren();
    const values=[side.length,side.width,side.thickness,side.depth_start,side.depth_end].map(optionalNumber);
    if(values.some(value=>value===null||!Number.isFinite(value))||values.slice(0,3).some(value=>value<=0)||!unit.value){host.textContent='Complete the six fields to display the concrete estimate.';return;}
    const [length,width,thickness,a,b]=values,difference=Math.abs(b-a),allowance=difference?difference+2*thickness:0,effective=length+allowance;
    const scale=({mm:1000,cm:100,m:1}[unit.value])**3,horizontal=length*width*thickness/scale,transition=allowance*width*thickness/scale;
    const format=value=>value.toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});
    const rows=[['Horizontal Length',format(length)+' '+unit.value],['Level Difference',format(difference)+' '+unit.value],['Estimated Transition Allowance',format(allowance)+' '+unit.value],['Estimated Effective Foundation Length',format(effective)+' '+unit.value],['Horizontal Concrete Volume',format(horizontal)+' m\u00b3'],['Estimated Additional Transition Volume',format(transition)+' m\u00b3'],['Estimated Total Concrete Volume',format(horizontal+transition)+' m\u00b3']];
    const list=document.createElement('dl');list.className='foundation-fields';rows.forEach(([label,value])=>{const block=document.createElement('div'),term=document.createElement('dt'),detail=document.createElement('dd');term.className='text-xs';term.textContent=label;detail.className='font-semibold';detail.textContent=value;block.append(term,detail);list.append(block);});host.append(list);
    const note=document.createElement('p');note.className='text-xs mt-2';note.textContent='Estimated transition quantities are for concrete estimation only, not structural design. Totals use unrounded quantities.';host.append(note);
  }
  function renderSide(){
    const host=$('foundation-sides');host.replaceChildren();
    const section=document.createElement('section');section.className='foundation-side';const grid=document.createElement('div');grid.className='foundation-fields';
    const reference=input('Reference',side.reference,value=>{}, {text:true,required:true});reference.field.id='foundation-reference';reference.field.readOnly=Boolean(editingReference);reference.field.placeholder='AB';reference.field.setAttribute('list','foundation-side-references');
    reference.field.addEventListener('change',()=>selectSide(reference.field.value));grid.append(reference.wrap);
    const list=document.createElement('datalist');list.id='foundation-side-references';
    [...new Set([...refs(),...footprints.flatMap(row=>row.data.footprint.segments.map(segment=>segment.reference))])].forEach(value=>list.append(new Option(value,value)));section.append(list);
    for(const [key,label] of [['length','Length'],['width','Width'],['thickness','Thickness']]){const control=input(label,side[key],value=>{overridden.add(key);side[key]=value;renderEstimate();},{required:true});grid.append(control.wrap);}
    grid.append(input('Depth at Start Point',side.depth_start,value=>{overridden.add('depth_start');side.depth_start=value;renderEstimate();},{signed:true,required:true}).wrap,input('Depth at End Point',side.depth_end,value=>{overridden.add('depth_end');side.depth_end=value;renderEstimate();},{signed:true,required:true}).wrap);
    section.append(grid);const estimate=document.createElement('div');estimate.id='foundation-concrete-preview';estimate.className='mt-3 rounded border border-blue-200 bg-white p-3';section.append(estimate);host.append(section);renderEstimate();
  }
  unit.addEventListener('change',()=>{if(source&&!overridden.has('length')){const segment=source.data.footprint.segments.find(row=>row.reference===side.reference),factor={mm:1,cm:10,m:1000}[unit.value];side.length=factor&&segment?.length_mm!=null&&segment.length_mm!==''?String(Number(segment.length_mm)/factor):'';renderSide();}else renderEstimate();});
  function renderGroups(name){
    const host=$('foundation-'+name);host.replaceChildren();
    draft[name].forEach((group,index)=>{
      const row=document.createElement('section');row.className='foundation-group';
      const grid=document.createElement('div');grid.className='foundation-fields';
      grid.append(input('Group reference',group.reference,value=>group.reference=value,{text:true,required:true}).wrap,
        input('Number of identical entries',group.count,value=>group.count=value,{integer:true,max:100000,required:true}).wrap);
      if(name==='piles')grid.append(selection('Type',group.kind||'piling',[['piling','Piling'],['auger','Auger']],value=>group.kind=value).wrap);
      const names=name==='columns'?[['length','Length'],['width','Width'],['thickness','Thickness'],['bottom_level','Bottom Level (optional)']]:[['diameter','Diameter'],['depth','Depth'],['cutoff_level','Cutoff Level (optional)'],['toe_level','Toe Level (optional)']];
      names.forEach(([key,label])=>grid.append(input(label,group[key],value=>group[key]=value,{signed:key.endsWith('_level'),required:!key.endsWith('_level')}).wrap));
      row.append(grid);const remove=document.createElement('button');remove.type='button';remove.className='mt-2 text-rose-700 underline';remove.textContent='Remove group';remove.addEventListener('click',()=>{draft[name].splice(index,1);renderGroups(name);});row.append(remove);host.append(row);
    });
  }
  function open(record,reference=null,add=false){
    draft=clone(record?.data.foundation_capture||{unit:'',footprint:'',ffl:'',slab_top:'',slab_thickness:'',sides:[],columns:[],piles:[]});
    form.elements.geometry_id.value=record?.id||'';form.elements.revision.value=record?.revision||'';
    unit.value=draft.unit;unit.disabled=Boolean(record);source=null;
    Object.entries(fields).forEach(([key,id])=>$(id).value=draft[key]??'');
    const existingRefs=new Set(draft.sides.map(row=>row.reference));
    const selectedSource=footprints.find(row=>row.id===draft.source_footprint_id)||(!record&&footprints.length===1?footprints[0]:null);
    const next=selectedSource?.data.footprint.segments.find(row=>!existingRefs.has(row.reference))?.reference;
    const selected=reference||(add?next||'':draft.sides[0]?.reference)||next||'';
    editingReference=!add&&reference?reference:null;selectSide(selected);
    renderGroups('columns');renderGroups('piles');register.hidden=true;scope.hidden=true;capture.hidden=false;error.hidden=true;uncertain=false;$('foundation-save').disabled=false;
    (record?$('foundation-reference'):unit).focus();
    if(draft.source_unavailable)fail('The original geometry is unavailable. Reopen Measurement when it is accessible.');
  }
  $('foundation-add')?.addEventListener('click',()=>open(null,null,true));
  document.querySelectorAll('[data-foundation-edit]').forEach(button=>button.addEventListener('click',()=>open(records.find(row=>String(row.id)===button.dataset.foundationEdit),button.dataset.foundationSide||null)));
  document.querySelectorAll('[data-foundation-add-side]').forEach(button=>button.addEventListener('click',()=>open(records.find(row=>String(row.id)===button.dataset.foundationAddSide),null,true)));
  for(const [id,name,prefix] of [['foundation-add-column','columns','C'],['foundation-add-pile','piles','P']])$(id).addEventListener('click',()=>{if(draft[name].length>=200){fail('Use at most 200 groups.');return;}draft[name].push({id:crypto.randomUUID(),reference:prefix+(draft[name].length+1),count:1,kind:'piling'});renderGroups(name);});
  let removing=false;
  document.querySelectorAll('[data-foundation-remove-side]').forEach(button=>button.addEventListener('click',async()=>{
    if(removing)return;
    const record=records.find(row=>String(row.id)===button.dataset.foundationRemoveRecord);if(!record)return;
    const payload=new FormData();for(const name of ['csrf_token','node_id','block_id'])payload.set(name,form.elements[name].value);
    payload.set('geometry_id',String(record.id));payload.set('revision',String(record.revision));payload.set('remove_side',button.dataset.foundationRemoveSide);
    removing=true;button.disabled=true;const message=$('foundation-register-error');message.hidden=true;
    let confirmed=false,unknown=false;
    try{
      const response=await fetch(form.action,{method:'POST',credentials:'same-origin',body:payload,headers:{Accept:'application/json'}});
      if(response.ok&&!response.redirected&&response.headers.get('content-type')?.includes('application/json')){const result=await response.json();if(result.saved&&result.redirect){confirmed=true;window.location.assign(result.redirect);return;}}
      if(response.ok||response.redirected||response.status>=500){unknown=true;throw new Error('Removal could not be confirmed. Reload Measurement before trying again.');}
      const body=new DOMParser().parseFromString(await response.text(),'text/html');throw new Error(body.querySelector('p')?.textContent?.trim()||'The side could not be removed. Reload the register.');
    }catch(failure){if(failure instanceof TypeError)unknown=true;message.textContent=unknown?'Removal could not be confirmed. Reload Measurement before trying again.':failure.message;message.hidden=false;}
    finally{removing=confirmed||unknown;button.disabled=removing;}
  }));
  $('foundation-cancel').addEventListener('click',()=>{if(busy)return;document.dispatchEvent(new Event('boq-capture-clean'));if(uncertain){window.location.reload();return;}capture.hidden=true;register.hidden=false;scope.hidden=false;($('foundation-add')||register.querySelector('button'))?.focus();});
  form.addEventListener('submit',async event=>{
    event.preventDefault();if(busy||uncertain)return;
    const reference=$('foundation-reference').value.trim().toUpperCase();
    if(reference!==side.reference){fail('Select the Reference before saving its dimensions.');return;}
    if(!/^[A-Z][A-Z0-9]{1,15}$/.test(reference)){fail('Enter a Reference, for example AB.');return;}
    draft.unit=unit.value;Object.entries(fields).forEach(([key,id])=>draft[key]=$(id).value);
    form.elements.capture_data.value=JSON.stringify({...draft,strip_estimation:true,selected_side:reference,sides:[side]});
    const payload=new FormData(form);busy=true;$('foundation-save').disabled=true;$('foundation-cancel').disabled=true;error.hidden=true;
    let confirmed=false;
    try{
      const response=await fetch(form.action,{method:'POST',credentials:'same-origin',body:payload,headers:{Accept:'application/json'}});
      if(response.ok&&!response.redirected&&response.headers.get('content-type')?.includes('application/json')){
        const result=await response.json();if(result.saved&&result.redirect){confirmed=true;document.dispatchEvent(new Event('boq-capture-clean'));window.location.assign(result.redirect);return;}
      }
      if(response.ok||response.redirected||response.status>=500){uncertain=true;throw new Error('Save could not be confirmed. Reopen Measurement to check the register before another save.');}
      let detail='';
      if(response.headers.get('content-type')?.includes('application/json')){
        const body=await response.json();detail=[body.description,body.message,body.error].find(value=>typeof value==='string')||'';
      }else{
        const body=new DOMParser().parseFromString(await response.text(),'text/html');detail=body.querySelector('p')?.textContent?.trim()||'';
      }
      throw new Error(detail||'Save failed. Review the measurements and try again.');
    }catch(failure){
      if(failure instanceof TypeError)uncertain=true;
      fail(uncertain?'Save could not be confirmed. Reopen Measurement to check the register before another save.':failure.message);
      document.dispatchEvent(new Event('boq-capture-dirty'));
    }finally{busy=confirmed;$('foundation-save').disabled=confirmed||uncertain;$('foundation-cancel').disabled=confirmed;}
  });
})();
