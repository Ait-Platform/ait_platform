/* One-side shared measurement capture; existing step estimates and dimensions are preserved. */
(() => {
  const scope=document.getElementById('foundation-scope');
  scope?.querySelector('#foundation-block')?.addEventListener('change',()=>{scope.elements.measurement_node_id.disabled=true;scope.requestSubmit();});
  const form=document.getElementById('foundation-form');if(!form)return;
  const $=id=>document.getElementById(id),clone=value=>JSON.parse(JSON.stringify(value));
  const records=JSON.parse($('foundation-records').textContent),footprints=JSON.parse($('foundation-footprints').textContent);
  const capture=$('foundation-capture'),register=$('foundation-register'),error=$('foundation-error'),unit=$('foundation-unit');
  const fields={ffl:'foundation-ffl',slab_top:'foundation-slab-top',slab_thickness:'foundation-slab-thickness'};
  let draft={},side=null,source=null,busy=false,uncertain=false,editingReference=null;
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
  function start(){return side.continuous_start?adjoining()?.end_bottom:side.start_bottom;}
  function syncStart(){const field=$('foundation-point-a');if(!field)return;field.readOnly=side.continuous_start;field.required=!side.continuous_start;field.value=start()??'';}
  function retrieveGeometry(reference){
    if(draft.source_footprint_id)source=footprints.find(row=>row.id===draft.source_footprint_id)||null;
    else if(!form.elements.geometry_id.value){
      const matches=footprints.filter(row=>row.data.footprint.segments.some(segment=>segment.reference===reference));
      source=footprints.length===1?footprints[0]:matches.length===1?matches[0]:null;
    }else source=null;
    if(source){draft.source_footprint_id=source.id;draft.source_footprint_revision=source.revision;draft.footprint=source.data.footprint.labels;}
  }
  function selectSide(reference){
    reference=(reference||'').trim().toUpperCase();retrieveGeometry(reference);
    const existing=draft.sides.find(row=>row.reference===reference)||(draft.retired_sides||[]).find(row=>row.reference===reference);
    side=clone(existing||{reference,length:'',width:'',thickness:'',start_bottom:'',end_bottom:'',continuous_start:false,step_count:0,step_mode:'actual',steps:[]});
    side.reference=reference;
    if(!existing)side.continuous_start=Boolean(adjoining()?.end_bottom);
    if(source){const segment=source.data.footprint.segments.find(row=>row.reference===reference),factor={mm:1,cm:10,m:1000}[unit.value];side.length=factor&&segment?.length_mm!=null&&segment.length_mm!==''?String(Number(segment.length_mm)/factor):'';}
    renderSide();
  }
  function makeSteps(estimate=false){
    const count=Number(side.step_count);if(!Number.isInteger(count)||count<0||count>100){fail('Number of Steps must be a whole number from 0 to 100.');return;}
    const previous=side.steps||[],length=optionalNumber(side.length),from=optionalNumber(start()),to=optionalNumber(side.end_bottom);
    side.steps=Array.from({length:count},(_,i)=>{const row=clone(previous[i]||{});if(estimate){row.position=length==null?'':String(length*(i+1)/(count+1));row.height=from==null||to==null?'':String((to-from)/count);}return {...row,position:row.position??'',height:row.height??''};});
    renderSteps();
  }
  function renderSteps(){
    const host=$('foundation-step-list');host.replaceChildren();
    const note=document.createElement('p');note.className='text-sm';note.textContent=side.step_mode==='estimate'?'Editable estimates - verify positions and heights before use.':'Actual step positions measured from Point A. Step heights accept positive and negative values.';host.append(note);
    (side.steps||[]).forEach((step,i)=>{const row=document.createElement('div');row.className='foundation-fields mt-2';const title=document.createElement('span');title.textContent='Step '+(i+1);row.append(title,input('Position from Point A',step.position,value=>step.position=value,{required:true}).wrap,input('Step height',step.height,value=>step.height=value,{signed:true,required:true}).wrap);host.append(row);});
  }
  function renderSide(){
    const host=$('foundation-sides');host.replaceChildren();
    const section=document.createElement('section');section.className='foundation-side';const grid=document.createElement('div');grid.className='foundation-fields';
    const reference=input('Reference',side.reference,value=>{}, {text:true,required:true});reference.field.id='foundation-reference';reference.field.readOnly=Boolean(editingReference);reference.field.placeholder='AB';reference.field.setAttribute('list','foundation-side-references');
    reference.field.addEventListener('change',()=>selectSide(reference.field.value));grid.append(reference.wrap);
    const list=document.createElement('datalist');list.id='foundation-side-references';
    [...new Set([...refs(),...footprints.flatMap(row=>row.data.footprint.segments.map(segment=>segment.reference))])].forEach(value=>list.append(new Option(value,value)));section.append(list);
    for(const [key,label] of [['length','Length'],['width','Foundation Width'],['thickness','Foundation Thickness']]){const control=input(label,side[key],value=>side[key]=value,{required:true});if(key==='length'&&source)control.field.readOnly=true;grid.append(control.wrap);}
    const initial=input('Point A Bottom Level',start(),value=>side.start_bottom=value,{signed:true,required:!side.continuous_start});initial.field.id='foundation-point-a';grid.append(initial.wrap,input('Point B Bottom Level',side.end_bottom,value=>side.end_bottom=value,{signed:true,required:true}).wrap,input('Number of Steps',side.step_count,value=>side.step_count=value,{integer:true,required:true}).wrap);
    section.append(grid,input('Inherit adjoining Point A level',side.continuous_start,value=>{side.continuous_start=value;syncStart();},{checkbox:true}).wrap);
    const controls=document.createElement('div');controls.className='flex flex-wrap gap-2 items-end mt-3';controls.append(selection('Step measurements',side.step_mode||'actual',[['actual','Actual'],['estimate','Editable estimates']],value=>{side.step_mode=value;renderSteps();}).wrap);
    const generate=document.createElement('button');generate.type='button';generate.className='rounded border border-slate-300 bg-white px-3 py-2';generate.textContent='Generate / Update Steps';generate.addEventListener('click',()=>makeSteps(side.step_mode==='estimate'));controls.append(generate);section.append(controls);
    const steps=document.createElement('div');steps.id='foundation-step-list';steps.className='mt-2';section.append(steps);host.append(section);syncStart();renderSteps();
  }
  unit.addEventListener('change',()=>{if(source){const segment=source.data.footprint.segments.find(row=>row.reference===side.reference),factor={mm:1,cm:10,m:1000}[unit.value];side.length=factor&&segment?.length_mm!=null&&segment.length_mm!==''?String(Number(segment.length_mm)/factor):'';renderSide();}});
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
  $('foundation-cancel').addEventListener('click',()=>{if(busy)return;document.dispatchEvent(new Event('boq-capture-clean'));if(uncertain){window.location.reload();return;}capture.hidden=true;register.hidden=false;scope.hidden=false;($('foundation-add')||register.querySelector('button'))?.focus();});
  form.addEventListener('submit',async event=>{
    event.preventDefault();if(busy||uncertain)return;
    const reference=$('foundation-reference').value.trim().toUpperCase();
    if(reference!==side.reference){fail('Select the Reference before saving its dimensions.');return;}
    if(!/^[A-Z][A-Z0-9]{1,15}$/.test(reference)){fail('Enter a Reference, for example AB.');return;}
    draft.unit=unit.value;Object.entries(fields).forEach(([key,id])=>draft[key]=$(id).value);
    form.elements.capture_data.value=JSON.stringify({...draft,selected_side:reference,sides:[side]});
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
