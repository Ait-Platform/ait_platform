/* Shared lengths belong to the Level; section sizes belong to the selected Activity. */
(() => {
  'use strict';
  const form=document.getElementById('boq-footprint-form');if(!form)return;
  const activityRegister=Boolean(form.elements.activity_register);
  const data=JSON.parse(document.getElementById('boq-footprint-data').textContent),saved=data.record?.data.footprint || {};
  const labels=form.elements.footprint_labels,component=document.getElementById('boq-footprint-component'),activity=document.getElementById('boq-footprint-activity');
  const table=document.getElementById('boq-footprint-segments'),directions=document.getElementById('boq-footprint-directions');
  const error=document.getElementById('boq-footprint-error'),note=document.getElementById('boq-footprint-activity-note');
  const known=new Map([...(saved.retired_segments || []),...(saved.segments || [])].map(s=>[s.reference,structuredClone(s)]));
  const byId=new Map([...known.values()].map(s=>[s.id,s.reference]));
  const drafts={},changed=new Set(),rawNumbers=new WeakMap();let segments=[],valid=false;
  for(const [id,entry] of Object.entries(saved.activities || {})){
    drafts[id]={};for(const [sid,dims] of Object.entries(entry.dimensions || {})){const ref=byId.get(sid);if(ref)drafts[id][ref]=structuredClone(dims);}
  }
  function raw(el){const pair=rawNumbers.get(el);return pair && pair.display===el.value ? pair.raw:el.value;}
  function format(el){const value=raw(el);if(value!=='' && Number.isFinite(Number(value))){const display=Number(value).toFixed(2);el.value=display;rawNumbers.set(el,{raw:value,display});}}
  const show=value=>value==null ? 'Incomplete':value.toFixed(2);
  function text(tag,value,parent){const el=document.createElement(tag);el.textContent=value;parent.append(el);return el;}
  function selected(){return data.components.find(c=>String(c.id)===component.value)?.activities.find(a=>String(a.id)===activity.value);}
  function profile(){return data.profiles[selected()?.profile] || data.profiles.linear;}
  function refs(value){
    const normalized=value.trim().toUpperCase(),points=/[\s,;]/.test(normalized) ? normalized.split(/[\s,;]+/):[...normalized];
    if(points.length<3 || points.length>100 || new Set(points).size!==points.length || points.some(p=>! /^[A-Z][A-Z0-9]{0,7}$/.test(p)))throw Error('Enter distinct footprint labels, for example ABCDE.');
    const result=points.map((p,i)=>p+points[(i+1)%points.length]);if(new Set(result).size!==result.length)throw Error('Use unambiguous point labels.');return result;
  }
  function updateTotals(){
    const p=profile();let total=0,complete=segments.length>0;
    for(const row of table.tBodies[0].rows){
      let value=1,missing=false;
      row.querySelectorAll('input').forEach(el=>{const n=raw(el)==='' ? null:Number(raw(el)),invalid=n==null || !Number.isFinite(n) || n<=0;el.setAttribute('aria-invalid',String(invalid));missing ||= invalid;if(!invalid)value*=n/1000;});
      row.querySelector('output').textContent=missing ? 'Incomplete':show(value);if(missing)complete=false;else total+=value;
    }
    table.tFoot.querySelector('output').textContent=complete ? show(total):'Incomplete';
    table.tFoot.querySelector('output').dataset.unit=p.unit;
  }
  function numberCell(row,value,field,ref,write,signed=false){
    const cell=document.createElement('td'),input=document.createElement('input');input.type='number';input.step='any';if(!signed)input.min='0';
    input.value=value ?? '';input.dataset.field=field;input.dataset.segment=ref;input.setAttribute('aria-label',ref+' '+field.replaceAll('_',' '));format(input);
    if(activityRegister && (field==='length_mm' || signed))input.readOnly=true;
    input.addEventListener('input',()=>{rawNumbers.delete(input);write(input.value);updateTotals();});input.addEventListener('blur',()=>format(input));cell.append(input);row.append(cell);
  }
  function render(){
    const p=profile(),chosen=selected(),group=data.components.find(c=>String(c.id)===component.value);
    if(activityRegister){table.hidden=!chosen?.profile;form.querySelector('button[type=submit]').hidden=!chosen?.profile;}
    note.textContent=!data.components.length ? 'Add the Component and Activity in the Register.':group && !group.activities.length ? 'Select activities for this component in the Register.':chosen && !chosen.profile ? 'Use Item Costing for this activity.':'';
    table.tHead.replaceChildren();const header=table.tHead.insertRow();['Segment',...p.labels,p.result].forEach(label=>text('th',label,header));
    table.tBodies[0].replaceChildren();directions.tBodies[0].replaceChildren();
    for(const segment of segments){
      const row=table.tBodies[0].insertRow();text('td',segment.reference,row);
      for(const field of p.fields){
        const dims=(drafts[activity.value] || {})[segment.reference] || {};
        numberCell(row,field==='length_mm' ? segment.length_mm:dims[field],field,segment.reference,value=>{
          if(field==='length_mm'){segment.length_mm=value;known.set(segment.reference,segment);}
          else {drafts[activity.value] ||= {};drafts[activity.value][segment.reference] ||= {};drafts[activity.value][segment.reference][field]=value;changed.add(activity.value);}
        });
      }
      const quantityCell=text('td','',row);text('output','',quantityCell);
      [...row.cells].forEach((cell,index)=>cell.dataset.label=index===0 ? 'Segment':index<=p.fields.length ? p.labels[index-1]:p.result);
      const direction=directions.tBodies[0].insertRow();text('td',segment.reference,direction);
      for(const field of ['x_mm','y_mm'])numberCell(direction,segment[field],field,segment.reference,value=>{segment[field]=value;known.set(segment.reference,segment);},true);
    }
    table.tFoot.replaceChildren();const footer=table.tFoot.insertRow(),label=text('th','Total',footer);label.colSpan=p.fields.length+1;text('output','',text('th','',footer));updateTotals();
  }
  function generate(){
    try{const references=refs(labels.value);segments=references.map(reference=>{if(!known.has(reference))known.set(reference,{reference,length_mm:'',x_mm:'',y_mm:''});return known.get(reference);});valid=true;error.textContent='';labels.setCustomValidity('');render();}
    catch(e){valid=false;error.textContent=labels.value ? e.message:'';labels.setCustomValidity(e.message);}
  }
  function chooseComponent(preferred=''){
    activity.replaceChildren(new Option('Select Activity',''));
    const group=data.components.find(c=>String(c.id)===component.value);
    group?.activities.forEach(a=>activity.add(new Option(a.name,String(a.id))));
    if([...activity.options].some(o=>o.value===preferred))activity.value=preferred;render();
  }
  component.value=form.dataset.component || '';chooseComponent(form.dataset.activity);
  component.addEventListener('change',()=>chooseComponent());activity.addEventListener('change',render);labels.addEventListener('input',generate);
  form.addEventListener('submit',event=>{
    if(!valid){event.preventDefault();labels.reportValidity();return;}
    const chosen=selected();if(chosen?.profile)changed.add(String(chosen.id));
    const entries={};for(const aid of changed){entries[aid]={};for(const s of segments)entries[aid][s.reference]=drafts[aid]?.[s.reference] || {};}
    form.elements.segments.value=JSON.stringify(segments.map(s=>({reference:s.reference,length_mm:s.length_mm ?? '',x_mm:s.x_mm ?? '',y_mm:s.y_mm ?? ''})));
    form.elements.activities.value=JSON.stringify(entries);form.elements.selected_component.value=component.value;form.elements.selected_activity.value=activity.value;
  });
  document.getElementById('boq-footprint-record')?.addEventListener('change',event=>{const url=new URL(location.href);url.searchParams.set('geometry_id',event.target.value);location.href=url.href;});
  if(labels.value)generate();else render();
  if(activityRegister)table.querySelector('input:not([readonly])')?.focus();
})();
