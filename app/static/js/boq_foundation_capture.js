/* Shared foundation dimensions only: no volumes, drawing or costing integration. */
(() => {
  const scope=document.getElementById('foundation-scope');
  scope?.querySelector('#foundation-block')?.addEventListener('change',()=>{
    const levels=scope.elements.measurement_node_id;levels.disabled=true;scope.requestSubmit();
  });
  const form=document.getElementById('foundation-form');if(!form)return;
  const $=id=>document.getElementById(id);
  const records=JSON.parse($('foundation-records').textContent);
  const footprints=JSON.parse($('foundation-footprints').textContent);
  const sourceSelect=$('foundation-source');
  const capture=$('foundation-capture'),register=$('foundation-register'),error=$('foundation-error');
  const unit=$('foundation-unit'),labels=$('foundation-footprint');
  let draft={},knownSides=new Map(),busy=false,uncertain=false;
  const clone=value=>JSON.parse(JSON.stringify(value));
  const optionalNumber=value=>value==='' || value==null ? null:Number(value);
  const fields={ffl:'foundation-ffl',slab_top:'foundation-slab-top',slab_thickness:'foundation-slab-thickness'};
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
  function start(side,index){return side.continuous_start?draft.sides[(index+draft.sides.length-1)%draft.sides.length]?.end_bottom:side.start_bottom;}
  function syncContinuous(){
    draft.sides.forEach((side,index)=>{
      const field=$('foundation-start-'+index);if(!field)return;
      field.readOnly=side.continuous_start;field.required=!side.continuous_start;field.value=start(side,index)??'';
    });
  }
  function makeSteps(side,index,estimate=false){
    const count=Number(side.step_count);if(!Number.isInteger(count)||count<0||count>100){fail('Number of steps must be a whole number from 0 to 100.');return;}
    const previous=side.steps||[],length=optionalNumber(side.length),from=optionalNumber(start(side,index)),to=optionalNumber(side.end_bottom);
    side.steps=Array.from({length:count},(_,i)=>{
      const row=clone(previous[i]||{});
      if(estimate){row.position=length==null?'':String(length*(i+1)/(count+1));row.height=from==null||to==null?'':String((to-from)/count);}
      return { ...row,position:row.position??'',height:row.height??''};
    });
    renderSteps(side,index);
  }
  function renderSteps(side,index){
    const host=$('foundation-step-list-'+index);host.replaceChildren();
    const note=document.createElement('p');note.className='text-sm';note.textContent=side.step_mode==='estimate'?'Editable estimates - verify positions and signed heights before use.':'Actual step positions measured from the start of this side; signed step heights.';host.append(note);
    (side.steps||[]).forEach((step,i)=>{
      const row=document.createElement('div');row.className='foundation-fields mt-2';
      const title=document.createElement('span');title.textContent='Step '+(i+1);row.append(title);
      row.append(input('Position from side start',step.position,value=>step.position=value,{required:true}).wrap,
        input('Signed height',step.height,value=>step.height=value,{signed:true,required:true}).wrap);host.append(row);
    });
  }
  function renderSides(){
    const host=$('foundation-sides');host.replaceChildren();
    draft.sides.forEach((side,index)=>{
      const section=document.createElement('section');section.className='foundation-side';
      const title=document.createElement('h3');title.className='font-semibold mb-2';title.textContent=side.reference;section.append(title);
      const grid=document.createElement('div');grid.className='foundation-fields';
      for(const [key,label] of [['length','Side length'],['width','Foundation width'],['thickness','Foundation thickness']]){
        const control=input(label,side[key],value=>side[key]=value,{required:true});
        if(key==='length' && draft.source_footprint_id)control.field.readOnly=true;
        grid.append(control.wrap);
      }
      const initial=input('Start bottom (signed level)',start(side,index),value=>side.start_bottom=value,{signed:true,required:!side.continuous_start});initial.field.id='foundation-start-'+index;
      grid.append(initial.wrap,input('End bottom (signed level)',side.end_bottom,value=>{side.end_bottom=value;syncContinuous();},{signed:true,required:true}).wrap);
      grid.append(input('Number of steps',side.step_count,value=>side.step_count=value,{integer:true,required:true}).wrap);
      section.append(grid);
      section.append(input('Continuous with preceding side: inherit its end bottom level',side.continuous_start,value=>{side.continuous_start=value;syncContinuous();},{checkbox:true}).wrap);
      const controls=document.createElement('div');controls.className='flex flex-wrap gap-2 items-end mt-3';
      controls.append(selection('Step measurements',side.step_mode||'actual',[['actual','Actual'],['estimate','Editable estimates']],value=>{side.step_mode=value;renderSteps(side,index);}).wrap);
      const generate=document.createElement('button');generate.type='button';generate.className='rounded border border-slate-300 bg-white px-3 py-2';generate.textContent='Generate / Update Steps';generate.addEventListener('click',()=>makeSteps(side,index,side.step_mode==='estimate'));controls.append(generate);section.append(controls);
      const steps=document.createElement('div');steps.id='foundation-step-list-'+index;steps.className='mt-2';section.append(steps);host.append(section);renderSteps(side,index);
    });syncContinuous();
  }
  function references(){
    const text=labels.value.trim().toUpperCase();
    const points=/[\s,;]/.test(text)?text.split(/[\s,;]+/):[...text];
    if(points.length<3||points.length>100||new Set(points).size!==points.length||points.some(p=>! /^[A-Z][A-Z0-9]{0,7}$/.test(p)))throw new Error('Use 3 to 100 distinct footprint labels, for example ABCDE or A1, B1, C1.');
    const refs=points.map((p,i)=>p+points[(i+1)%points.length]);
    if(new Set(refs).size!==refs.length)throw new Error('These labels produce ambiguous side references.');
    return refs;
  }
  function useSource(){
    const source=footprints.find(row=>String(row.id)===sourceSelect.value);
    draft.source_footprint_id=source?.id||null;draft.source_footprint_revision=source?.revision||null;
    labels.readOnly=Boolean(source);
    if(!source)return;
    draft.sides.forEach(side=>knownSides.set(side.reference,clone(side)));
    const footprint=source.data.footprint,factor={mm:1,cm:10,m:1000}[unit.value];
    labels.value=footprint.labels;
    draft.sides=footprint.segments.map((segment,index)=>{
      const row=clone(knownSides.get(segment.reference)||{reference:segment.reference,width:'',thickness:'',start_bottom:'',end_bottom:'',continuous_start:index>0,step_count:0,step_mode:'actual',steps:[]});
      row.length=factor && segment.length_mm!=null && segment.length_mm!==''?String(Number(segment.length_mm)/factor):'';
      return row;
    });renderSides();
  }
  sourceSelect.addEventListener('change',useSource);
  unit.addEventListener('change',()=>{if(sourceSelect.value)useSource();});
  $('foundation-generate').addEventListener('click',()=>{
    try{
      if(sourceSelect.value){useSource();return;}
      draft.sides.forEach(side=>knownSides.set(side.reference,clone(side)));
      draft.sides=references().map((reference,index)=>clone(knownSides.get(reference)||{reference,length:'',width:'',thickness:'',start_bottom:'',end_bottom:'',continuous_start:index>0,step_count:0,step_mode:'actual',steps:[]}));
      renderSides();error.hidden=true;
    }catch(failure){fail(failure.message);}
  });
  function renderGroups(name){
    const host=$('foundation-'+name);host.replaceChildren();
    draft[name].forEach((group,index)=>{
      const row=document.createElement('section');row.className='foundation-group';
      const grid=document.createElement('div');grid.className='foundation-fields';
      grid.append(input('Group reference',group.reference,value=>group.reference=value,{text:true,required:true}).wrap,
        input('Number of identical entries',group.count,value=>group.count=value,{integer:true,max:100000,required:true}).wrap);
      if(name==='piles')grid.append(selection('Type',group.kind||'piling',[['piling','Piling'],['auger','Auger']],value=>group.kind=value).wrap);
      const names=name==='columns'?[['length','Length'],['width','Width'],['thickness','Thickness'],['bottom_level','Signed bottom level (optional)']]:[['diameter','Diameter'],['depth','Depth'],['cutoff_level','Signed cutoff level (optional)'],['toe_level','Signed toe level (optional)']];
      names.forEach(([key,label])=>grid.append(input(label,group[key],value=>group[key]=value,{signed:key.endsWith('_level'),required:!key.endsWith('_level')}).wrap));
      row.append(grid);const remove=document.createElement('button');remove.type='button';remove.className='mt-2 text-rose-700 underline';remove.textContent='Remove group';remove.addEventListener('click',()=>{draft[name].splice(index,1);renderGroups(name);});row.append(remove);host.append(row);
    });
  }
  function open(record){
    draft=clone(record?.data.foundation_capture||{unit:'',footprint:'',ffl:'',slab_top:'',slab_thickness:'',sides:[],columns:[],piles:[]});
    knownSides=new Map([...(draft.retired_sides||[]),...draft.sides].map(side=>[side.reference,clone(side)]));
    form.elements.geometry_id.value=record?.id||'';form.elements.revision.value=record?.revision||'';
    unit.value=draft.unit;unit.disabled=Boolean(record);labels.value=draft.footprint;
    sourceSelect.value=draft.source_footprint_id||(!record&&footprints.length===1?String(footprints[0].id):'');
    sourceSelect.disabled=Boolean(record);labels.readOnly=Boolean(draft.source_footprint_id);
    if(!record && sourceSelect.value)useSource();
    Object.entries(fields).forEach(([key,id])=>$(id).value=draft[key]??'');
    renderSides();renderGroups('columns');renderGroups('piles');
    register.hidden=true;scope.hidden=true;capture.hidden=false;error.hidden=true;uncertain=false;$('foundation-save').disabled=false;
    (record?labels:unit).focus();
    if(draft.source_unavailable)fail('The original shared footprint is unavailable. Reopen Measurement when its source is accessible.');
  }
  $('foundation-add')?.addEventListener('click',()=>open(null));
  document.querySelectorAll('[data-foundation-edit]').forEach(button=>button.addEventListener('click',()=>open(records.find(row=>String(row.id)===button.dataset.foundationEdit))));
  for(const [id,name,prefix] of [['foundation-add-column','columns','C'],['foundation-add-pile','piles','P']])$(id).addEventListener('click',()=>{
    if(draft[name].length>=200){fail('Use at most 200 groups.');return;}
    draft[name].push({id:crypto.randomUUID(),reference:prefix+(draft[name].length+1),count:1,kind:'piling'});renderGroups(name);
  });
  $('foundation-cancel').addEventListener('click',()=>{
    if(busy)return;document.dispatchEvent(new Event('boq-capture-clean'));
    if(uncertain){window.location.reload();return;}
    capture.hidden=true;register.hidden=false;scope.hidden=false;($('foundation-add')||register.querySelector('button'))?.focus();
  });
  form.addEventListener('submit',async event=>{
    event.preventDefault();if(busy||uncertain)return;
    try{const refs=references();if(refs.join('|')!==draft.sides.map(s=>s.reference).join('|'))throw new Error('Generate Sides for the current footprint labels before saving.');}catch(failure){fail(failure.message);return;}
    draft.unit=unit.value;draft.footprint=labels.value;Object.entries(fields).forEach(([key,id])=>draft[key]=$(id).value);
    form.elements.capture_data.value=JSON.stringify(draft);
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
