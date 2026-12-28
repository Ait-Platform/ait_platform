/* The register is the capture workspace. Source identities remain immutable. */
(()=>{
 const host=document.getElementById('boq-master');if(!host)return;
 const model=JSON.parse(document.getElementById('master-data').textContent),body=document.getElementById('master-rows'),register=document.getElementById('master-register'),error=document.getElementById('master-error'),add=document.getElementById('master-add'),save=document.getElementById('master-save'),generate=document.getElementById('master-generate'),close=document.getElementById('master-close'),generation=document.getElementById('master-generate-workspace'),constituent=document.getElementById('master-constituent');let busy=false,editingEntry=null,filterApplied=false,filterLevels={};const entries=[];let topLevels=null;
 const text=(tag,value)=>{const el=document.createElement(tag);el.textContent=value;return el;},raw=input=>(input.dataset.exactValue!==undefined&&input.value===input.dataset.displayValue?input.dataset.exactValue:input.value).trim().replace(/^(\d*),(\d*)$/,'$1.$2'),lid=level=>String(level.id),fields=model.dimension_fields,labels=model.dimension_labels;
 const wallKind=['external_walls','internal_walls'].includes(model.kind);
 const rawRows=new Map(model.rows.map(row=>[String(row.level_id)+':'+row.key,row]));
 async function saveResult(response){const body=await response.text();let result=null;try{result=JSON.parse(body);}catch(_ignored){}if(!response.ok){const doc=result?null:new DOMParser().parseFromString(body,'text/html'),message=result?.error||result?.message||doc?.querySelector('[role=alert],.alert-danger,p')?.textContent?.trim();throw Error(message||'Save failed (HTTP '+response.status+').');}if(!result?.saved||result.persisted!==true)throw Error(result?.error||'Save response did not confirm persistence.');return result;}
 function fail(message){error.textContent=message;error.hidden=false;}
 let feedbackTimer;const feedback=document.getElementById('master-feedback'),feedbackKey='boq-master-saved:'+location.pathname+':'+model.kind;
 function savedMessage(){feedback.textContent='Saved successfully';feedback.hidden=false;clearTimeout(feedbackTimer);feedbackTimer=setTimeout(()=>{feedback.hidden=true;},4000);}
 try{const at=Number(sessionStorage.getItem(feedbackKey));sessionStorage.removeItem(feedbackKey);if(at&&Date.now()-at<15000)savedMessage();}catch(_ignored){}
 host.addEventListener('keydown',event=>{if(event.key==='Enter'&&event.target.matches('input')){event.preventDefault();event.stopPropagation();}},true);
 function dirty(){return entries.some(entry=>entry.dirty);}
 function state(){add.disabled=model.pricing_only||busy||!model.kind||!selectedLevels(null).length;save.disabled=model.pricing_only||busy||(!dirty()&&!editingEntry);generate.disabled=busy||dirty()||!model.kind||!selectedLevels(null).length;generate.title=dirty()?'Save measurements before pricing from saved records.':'';}
 function changed(entry){entry.dirty=true;error.hidden=true;state();}
 function levels(entry){return model.levels.filter(level=>entry.item.levels[lid(level)]||entry.item.members[lid(level)]||Object.keys(entry.item.overrides[lid(level)]||{}).length);}
 function source(entry,level){const id=lid(level),member=entry.item.members[id];return member?rawRows.get(id+':'+member)||{}:model.level_defaults?.[id]||{};}
 function structure(entry,level){const id=lid(level);return entry.item.level_structures?.[id]||source(entry,level).staircase||entry.item.base.staircase;}
 const stairFields={width_mm:'width_mm',thickness_mm:'waist_thickness_mm',step_going_mm:'tread_depth_mm',step_rise_mm:'preferred_riser_mm'};
 function value(entry,field,level){const id=lid(level),base=source(entry,level),own=entry.item.overrides[id]||{};if(field==='reference')return (entry.item.member_references?.[id]??(entry.item.members[id]?base.reference:entry.item.reference))||'';const stairs=structure(entry,level);if(stairs&&stairFields[field])return stairs[stairFields[field]]??'';if(Object.hasOwn(own,field))return own[field];if(!entry.item.members[id]&&Object.hasOwn(entry.item.base,field))return entry.item.base[field];return base[field]??'';}
 function setValue(entry,field,level,next){const id=lid(level);if(field==='reference'){entry.item.member_references[id]=next;return;}const stairs=structure(entry,level);if(stairs&&stairFields[field]){entry.item.level_structures[id]=structuredClone(stairs);entry.item.level_structures[id][stairFields[field]]=next;return;}entry.item.overrides[id]??={};entry.item.overrides[id][field]=next;}
 function input(value,label){const el=document.createElement('input');el.type='text';el.value=value??'';el.inputMode='decimal';el.className='rounded border border-slate-300 px-2 py-1 w-full min-w-24 max-w-40';el.setAttribute('aria-label',label);return el;}
 function selectedLevels(entry){return model.levels.filter(level=>filterApplied&&filterLevels[lid(level)]);}
 function dimensionValues(entry,field,relevant){const result=[];for(const level of relevant){if(Object.hasOwn(entry.dimensionDrafts[field]||{},lid(level))){result.push(entry.dimensionDrafts[field][lid(level)]);continue;}const stairs=structure(entry,level);if(stairs&&['length_mm','steps'].includes(field)){for(const flight of stairs.flights||[])result.push(field==='length_mm'?flight.sloping_length_mm??'':flight.risers?String(Number(flight.risers)-1):'');if(!stairs.flights?.length)result.push('');}else result.push(value(entry,field,level));}return result;}
 function sameValue(values){const unique=new Set(values.map(current=>String(current??'')));return {varies:unique.size>1,current:values[0]??''};}
 function stairData(entry,level){
  const id=lid(level),row=source(entry,level),saved=entry.item.level_structures?.[id]||entry.item.base.staircase||(entry.item.members[id]?row.staircase:null);
  let data=saved?structuredClone(saved):structuredClone(model.stair_context?.defaults||{});
  if(!saved&&(entry.item.id||entry.item.members[id])){
   const base={...entry.item.base,...row};data={...data,width_mm:base.width_mm??'',waist_thickness_mm:base.thickness_mm??'',preferred_riser_mm:base.step_rise_mm??'',tread_depth_mm:base.step_going_mm??'',flight_count:'',intermediate_landings:'',landings:[],flights:[{sloping_length_mm:base.length_mm??'',risers:Number(base.steps)>0?String(Number(base.steps)+1):''}]};
  }
  if(model.stair_context?.height_mm!==''&&model.stair_context?.height_mm!=null)data.floor_height_mm=String(model.stair_context.height_mm);
  data.landings??=[];data.flights??=[];return data;
 }
 function setStairData(entry,level,data){entry.item.level_structures[lid(level)]=data;entry.stairDirty.add(lid(level));entry.editLevels.add(lid(level));changed(entry);refreshStairGeometry(entry);}
 function refreshStairGeometry(entry){
  const level=selectedLevels(entry)[0],list=document.getElementById('master-stair-details');if(!list)return;
  if(!entry.geometryCard){
   const card=document.createElement('section');card.className='rounded border border-slate-200 bg-white/60 p-3 text-sm';
   const heading=text('h4','');heading.className='font-semibold';heading.dataset.stairReference='';card.append(heading);
   for(const field of ['suggestion','actual','flights']){const output=text('p','');output.dataset.stairDetail=field;card.append(output);}
   const reset=text('button','Use suggested distribution');reset.type='button';reset.className='mt-2 rounded border bg-blue-50 px-3 py-1';reset.dataset.stairSuggest='';
   reset.addEventListener('click',()=>{
    if(busy)return;const selected=selectedLevels(entry)[0];if(!selected)return;
    const next=stairData(entry,selected),suggestion=window.BOQMasterStairs.suggest(next);if(!suggestion)return;
    if(next.height_override_mm&&Number(next.height_override_mm)!==suggestion.height){if(!confirm('Use the selected Storey Heights value instead of the saved height override? The earlier override remains in history after Save.'))return;next.height_override_mm='';}
    const control=entry.row.querySelector('input[data-stair-distribution]');if(control){control.value=suggestion.counts.join(', ');control.setCustomValidity('');}
    next.riser_mode='automatic';next.flight_count=String(suggestion.counts.length);next.intermediate_landings=String(suggestion.counts.length-1);
    for(const flight of next.flights)flight.risers='';setStairData(entry,selected,next);
   });card.append(reset);list.append(card);entry.geometryCard=card;
  }
  const card=entry.geometryCard;card.hidden=!level||entry.row.hidden;if(!level)return;
  const data=stairData(entry,level),result=window.BOQMasterStairs.preview(data),suggestion=window.BOQMasterStairs.suggest(data);
  card.querySelector('[data-stair-reference]').textContent=value(entry,'reference',level)||entry.item.reference;
  card.querySelector('[data-stair-detail=suggestion]').textContent=suggestion?'Suggested: '+suggestion.counts.join(', ')+' — '+suggestion.total+' risers at '+money(suggestion.riser)+' mm':'Enter height, preferred riser and a feasible flight count for a suggestion.';
  card.querySelector('[data-stair-detail=actual]').textContent=result?(data.riser_mode==='automatic'?'Automatic':'Saved/manual')+(data.height_override_mm?' (saved height override '+data.height_override_mm+' mm)':'')+': '+result.rows.map(row=>row.risers).join(', ')+' — '+result.risers+' total risers':'Complete staircase dimensions';
  card.querySelector('[data-stair-detail=flights]').textContent=result?result.rows.map((row,i)=>'F'+(i+1)+': '+money(row.riser)+' mm riser; '+row.treads+' treads; '+money(row.run)+' mm run; '+money(row.slope)+' mm incline').join(' | '):'';
  const reset=card.querySelector('[data-stair-suggest]');reset.hidden=!suggestion||(data.riser_mode==='automatic'&&!data.height_override_mm);
  const control=entry.row.querySelector('[data-stair-distribution]');
  if(control&&document.activeElement!==control&&(control.validity?.valid??true)){const shown=data.riser_mode==='automatic'&&result?result.rows.map(row=>String(row.risers)):data.flights.map(row=>row.risers||'');if(control.matches('input'))control.value=shown.join(', ').replace(/^[, ]+$/,'');else control.textContent=shown.join(', ').replace(/^[, ]+$/,'')||'Automatic';}
  const landings=entry.row.querySelector('[data-stair-landings]');if(landings)landings.textContent=String(data.landings.length);
 }
 function stairCell(entry,field,parent){
  const level=selectedLevels(entry)[0];if(!level){parent.append(text('span','—'));return;}
  const data=stairData(entry,level),keys={stair_width:'width_mm',stair_riser:'preferred_riser_mm',stair_tread:'tread_depth_mm',stair_waist:'waist_thickness_mm',stair_flights:'flight_count'};
  if(field==='stair_landings'){
   const button=text('button',String(data.landings.length));button.type='button';button.dataset.stairLandings='';button.className='rounded border border-blue-200 bg-blue-50 px-3 py-1 text-blue-900';button.addEventListener('click',()=>{
    if(busy)return;window.BOQMasterStairs.landings(value(entry,'reference',level)||entry.item.reference,stairData(entry,level),model.stair_context?.slabs||[],async next=>{
     if(!next.flight_count&&next.intermediate_landings!==''){
      const prior=window.BOQMasterStairs.preview(next);next.flight_count=String(Number(next.intermediate_landings)+1);
      if(prior)for(const [i,row]of prior.rows.entries()){next.flights[i]??={};if(!next.flights[i].risers)next.flights[i].risers=String(row.risers);}
     }
     setStairData(entry,level,next);if(!await saveMeasurements())throw Error(error.textContent||'Save was not confirmed. Landing drafts are retained.');
    });
   });parent.append(button);return;
  }
  if(field==='floor_height_mm'){
   parent.append(text('span',data.floor_height_mm||'Set Storey Heights'));
   if(data.height_override_mm)parent.title='Saved height override retained: '+data.height_override_mm+' mm';
   if(entry.editing&&!entry.item.id&&!entry.item.members[lid(level)]&&model.stair_context?.previous.length){
    const choose=document.createElement('select');choose.className='block rounded border p-1 mt-1';choose.add(new Option('Previous dimensions',''));
    model.stair_context.previous.forEach((prior,i)=>choose.add(new Option(prior.level+' / '+prior.reference,String(i))));
    choose.addEventListener('change',()=>{if(choose.value==='')return;setStairData(entry,level,structuredClone(model.stair_context.previous[Number(choose.value)].staircase));rerender(entry);});parent.append(choose);
   }return;
  }
  const key=keys[field];
  if(field==='stair_distribution'){
   const distribution=data.flights.map(row=>row.risers||'').join(', ');
   if(!entry.editing){const display=text('span',distribution.replace(/[, ]/g,'')?distribution:'Automatic');display.dataset.stairDistribution='';parent.append(display);return;}
   const control=input(distribution.replace(/[, ]/g,'')?distribution:'','Risers per flight, comma separated');control.inputMode='text';control.placeholder='Automatic';control.dataset.stairDistribution='';
   control.addEventListener('input',()=>{
    const next=stairData(entry,level),flights=Number(next.flight_count||Number(next.intermediate_landings)+1),parts=control.value.trim()?control.value.trim().split(/[,;\s]+/):[];
    const valid=!parts.length||parts.length===flights&&parts.every(part=>/^\d+$/.test(part)&&Number(part)>=2&&Number(part)<=10000);
    control.setCustomValidity(valid?'':'Enter one whole riser count (2–10000) per flight.');if(!valid)return;
    next.riser_mode=parts.length?'manual':'automatic';for(let i=0;i<flights;i++){next.flights[i]??={};next.flights[i].risers=parts[i]||'';}setStairData(entry,level,next);
   });parent.append(control);return;
  }
  const current=key==='flight_count'?data.flight_count||(data.intermediate_landings!==''?String(Number(data.intermediate_landings)+1):''):data[key];
  if(!entry.editing){parent.append(text('span',current||'—'));return;}
  const control=input(current,labels[field]);control.addEventListener('input',()=>{
   const next=stairData(entry,level),rawValue=raw(control),numeric=Number(rawValue),valid=rawValue===''||Number.isFinite(numeric)&&numeric>0&&(key!=='flight_count'||Number.isInteger(numeric)&&numeric<=21);
   control.setCustomValidity(valid?'':'Enter a positive dimension, or 1–21 whole flights.');if(!valid)return;
   next[key]=rawValue;if(key==='flight_count'&&rawValue!=='')next.intermediate_landings=String(numeric-1);setStairData(entry,level,next);
  });parent.append(control);
 }
 function wallOpeningView(entry){
  const level=selectedLevels(entry)[0];if(!level)return {rows:[],legacy_area:'0'};
  const key=entry.item.members[lid(level)]||(entry.item.id?'master:'+entry.item.id:'');
  return model.wall_openings?.[key]||{rows:[],legacy_area:'0'};
 }
 function wallOpeningTotals(entry){
  const view=wallOpeningView(entry),rows=entry.openingDraft??view.rows;
  const values=rows.map(row=>window.BOQWallOpenings.area(row));
  const openings=values.some(value=>value==null)?null:values.reduce((sum,value)=>sum+value,0);
  const level=selectedLevels(entry)[0],gross=level?wallArea(entry,level):null;
  return {openings,net:gross==null||openings==null||view.ambiguous?null:gross-openings-Number(view.legacy_area||0)};
 }
 function refreshWallTotals(entry){
  const totals=wallOpeningTotals(entry);
  for(const [field,value]of Object.entries({wall_openings:totals.openings,wall_net_area:totals.net})){
   const display=entry.row.querySelector('[data-wall-total="'+field+'"]');if(display)display.textContent=value==null?'Review deductions':Number(value).toFixed(3);
  }
 }
 function openWallOpenings(entry){
  if(busy)return;const level=selectedLevels(entry)[0];if(!level)return;
  window.BOQWallOpenings.open(value(entry,'reference',level)||entry.item.reference,entry.openingDraft??wallOpeningView(entry).rows,async rows=>{
   const view=wallOpeningView(entry),gross=wallArea(entry,level),total=rows.reduce((sum,row)=>sum+(window.BOQWallOpenings.area(row)||0),0)+Number(view.legacy_area||0);
   if(gross==null)throw Error('Enter the wall Length and Height before saving openings.');
   if(view.ambiguous)throw Error('Existing structural deductions need wall association review before changing openings.');
   if(total>gross+1e-9)throw Error('Openings and structural deductions exceed gross wall area.');
   entry.openingDraft=rows;updateWallArea(entry);changed(entry);refreshWallTotals(entry);
   if(!await saveMeasurements())throw Error(error.textContent||'Save was not confirmed. Opening drafts are retained.');
  },[...(model.opening_references||[]),...entries.filter(other=>other!==entry).flatMap(other=>other.openingDraft||[])]);
 }
 function wallArea(entry,level){
  const read=field=>entry.dimensionDrafts[field]?.[lid(level)]??value(entry,field,level);
  const length=read('length_mm'),height=read('height_mm');
  return length!==''&&height!==''&&Number.isFinite(Number(length))&&Number.isFinite(Number(height))?Number(length)*Number(height)/1000000:null;
 }
 function updateWallArea(entry){
  if(!wallKind)return;
  for(const level of selectedLevels(entry)){
   const area=wallArea(entry,level);entry.dimensionDrafts.area_m2??={};entry.dimensionDrafts.area_m2[lid(level)]=area===null?'':String(area);
   entry.editLevels.add(lid(level));
  }
  const control=entry.row.querySelector('[data-wall-area]'),area=selectedLevels(entry)[0]&&wallArea(entry,selectedLevels(entry)[0]);
  if(control)control.value=area==null?'':String(area);
  refreshWallTotals(entry);
 }
 function cell(entry,field,parent){
  if(model.kind==='stairs'&&field!=='reference'){stairCell(entry,field,parent);return;}
  if(wallKind&&['wall_openings','wall_net_area'].includes(field)){
   const totals=wallOpeningTotals(entry),value=field==='wall_openings'?totals.openings:totals.net;
   const display=text(field==='wall_openings'?'button':'span',value==null?'Review deductions':Number(value).toFixed(3));display.dataset.wallTotal=field;
   if(field==='wall_openings'){display.type='button';display.className='text-blue-800 underline';display.addEventListener('click',()=>openWallOpenings(entry));}
   parent.append(display);return;
  }
  if(wallKind&&field==='area_m2'){
   const selected=selectedLevels(entry),area=selected[0]&&wallArea(entry,selected[0]);
   if(!entry.editing){parent.append(text('span',area==null?'—':String(area)));return;}
   const control=input(area==null?'':String(area),'Area (m²)');control.readOnly=true;control.dataset.wallArea='';parent.append(control);return;
  }
  if(field==='reference'){const context=filterApplied?selectedLevels(entry):levels(entry),shown=sameValue(context.map(level=>value(entry,'reference',level)));if(!entry.editing)parent.append(text('span',shown.varies?'Varies':shown.current||entry.item.reference));else{const control=input(shown.varies?'':shown.current||entry.item.reference,'Reference');control.inputMode='text';parent.append(control);control.addEventListener('input',()=>{if(!entry.item.id)entry.item.reference=control.value.trim();for(const level of selectedLevels(entry)){setValue(entry,'reference',level,control.value.trim());entry.editLevels.add(lid(level));entry.referenceDirty.add(lid(level));}changed(entry);if(model.kind==='stairs')refreshStairGeometry(entry);});}return;}
  const relevant=filterApplied?selectedLevels(entry):levels(entry),values=dimensionValues(entry,field,relevant),display=sameValue(values.length?values:[entry.dimensionDrafts[field]?.['*']??entry.item.base[field]??'']);
  if(!entry.editing){parent.append(text('span',display.varies?'Varies':display.current||'\u2014'));return;}
  const control=input(display.varies?'':display.current,labels[field]||field);
  control.placeholder=display.varies?'Varies':'';control.title='Edited dimensions apply only to Level Selection.';parent.append(control);
  control.addEventListener('input',()=>{const selected=selectedLevels(entry);if(!selected.length&&(entry.item.id||Object.keys(entry.item.members).length)){fail('Select Level before editing dimensions.');return;}entry.dimensionDrafts[field]??={};for(const key of selected.length?selected.map(lid):['*']){entry.dimensionDrafts[field][key]=raw(control);if(key!=='*')entry.editLevels.add(key);}if(wallKind&&['length_mm','height_mm'].includes(field))updateWallArea(entry);changed(entry);});
 }
 function measurementItem(entry){
  const item=structuredClone(entry.item),draft={...entry,item};
  for(const [field,targets]of Object.entries(entry.dimensionDrafts))for(const [id,next]of Object.entries(targets)){
   if(id==='*'){item.base[field]=next;continue;}
   const level=model.levels.find(level=>lid(level)===id);if(!level)throw Error('Selected level is no longer registered.');
   const stairs=structure(draft,level);if(stairs&&['length_mm','steps'].includes(field)){const copy=structuredClone(stairs),count=Math.max(copy.flights?.length||0,Number(copy.intermediate_landings||0)+1);copy.flights??=[];while(copy.flights.length<count)copy.flights.push({});for(const flight of copy.flights)flight[field==='length_mm'?'sloping_length_mm':'risers']=field==='steps'&&next!==''?String(Number(next)+1):next;item.level_structures[id]=copy;}else setValue(draft,field,level,next);
  }
  return item;
 }
 function measurementPatch(entry){
  const item=measurementItem(entry);
  const targets=[...entry.editLevels],dimensionLevels=new Set(Object.values(entry.dimensionDrafts).flatMap(destinations=>Object.keys(destinations)));
  if(item.id){
   const patch={id:item.id,direct_register:true,edit_levels:targets};
   for(const field of ['overrides','member_references','level_structures','footing_intersections']){
    const changed={};
    if(field==='overrides'){for(const [dimension,destinations]of Object.entries(entry.dimensionDrafts))for(const id of Object.keys(destinations))if(id!=='*'&&item.overrides[id]&&Object.hasOwn(item.overrides[id],dimension)){changed[id]??={};changed[id][dimension]=item.overrides[id][dimension];}}
    else for(const id of targets)if(Object.hasOwn(item[field]||{},id)&&(field!=='member_references'||entry.referenceDirty.has(id))&&(field!=='level_structures'||dimensionLevels.has(id)||entry.stairDirty.has(id))&&(field!=='footing_intersections'||entry.footingsDirty.has(id)))changed[id]=item[field][id];
    if(Object.keys(changed).length)patch[field]=changed;
   }
   if(entry.openingDraft)patch.wall_openings=structuredClone(entry.openingDraft);
   patch.calc_levels=Object.fromEntries([...entry.calcDirty].map(id=>[id,item.calc_levels[id]]));
   if(entry.footingsDirty.size)patch.simple_footings=true;
   return patch;
  }
  item.edit_levels=targets.length?targets:selectedLevels(null).map(lid);
  for(const field of ['members','levels','overrides','member_references','calc_levels','level_structures','footing_intersections'])if(item[field])item[field]=Object.fromEntries(Object.entries(item[field]).filter(([id])=>item.edit_levels.includes(id)));
  item.levels=Object.fromEntries(item.edit_levels.filter(id=>item.levels[id]||item.members[id]).map(id=>[id,true]));
  if(entry.openingDraft)item.wall_openings=structuredClone(entry.openingDraft);
  delete item.retired;delete item.unlink;
  return item;
 }

 function calcValue(entry,level){const id=lid(level);if(Object.hasOwn(entry.item.calc_levels,id))return entry.item.calc_levels[id];return !entry.item.levels[id]?false:value(entry,'calc_enabled',level)!==false&&!['existing','retained','removed'].includes(value(entry,'work_status',level));}
 function applyFilter(){const selected=selectedLevels(null);for(const entry of entries)entry.row.hidden=Boolean(entry.item.retired)||!selected.some(level=>{const id=lid(level);return entry.item.levels[id]||entry.item.members[id]||Object.keys(entry.item.overrides[id]||{}).length||Object.values(entry.dimensionDrafts).some(values=>Object.hasOwn(values,id));});const empty=document.getElementById('master-register-empty');if(empty){empty.hidden=entries.some(entry=>!entry.row.hidden);empty.textContent=model.selection_error||(!selected.length?'Select Level to retrieve measurements.':'No measurements are registered for this constituent and level.');}if(model.kind==='stairs')for(const entry of entries)refreshStairGeometry(entry);}
 function rerender(entry){const before=entry.row;render(entry);before.replaceWith(entry.row);applyFilter();}
 function beginEdit(entry){if(!selectedLevels(entry).length){fail('Select Level before editing.');return;}for(const other of entries)if(other!==entry&&other.editing){other.editing=false;rerender(other);}entry.editing=true;editingEntry=entry;rerender(entry);state();}
 function endEdit(){editingEntry=null;for(const entry of entries)if(entry.editing){entry.editing=false;rerender(entry);}applyFilter();}

 function render(entry){const row=document.createElement('tr');row.className='border-t';entry.row=row;const reference=document.createElement('td');reference.className='p-2 align-top';cell(entry,'reference',reference);row.append(reference);
 for(const field of fields){const td=document.createElement('td');td.className='p-2 align-top';cell(entry,field,td);td.addEventListener('input',()=>{if(field==='length_mm')entry.lengthEdited=true;});row.append(td);}
 if(model.kind==='strip'){const td=document.createElement('td');td.className='p-2 align-top';const counts=model.levels.filter(level=>entry.item.levels[lid(level)]).map(level=>(entry.item.footing_intersections?.[lid(level)]||[]).reduce((sum,row)=>sum+Number(row.count||0),0)),shown=new Set(counts).size>1?'Varies':String(counts[0]||0);if(!entry.editing)td.append(text('span',shown));else{const count=input(shown,'Intersecting footings');count.className='rounded border p-2 w-20';count.readOnly=true;count.setAttribute('aria-haspopup','dialog');const open=next=>{if(busy)return;try{window.BOQStripFootings?.openDraft(measurementItem(entry),(level,rows)=>{entry.item.footing_intersections??={};entry.item.footing_intersections[level]=rows;entry.footingsDirty.add(String(level));entry.editLevels.add(String(level));entry.item.simple_footings=true;changed(entry);rerender(entry);},next);}catch(failure){fail(failure.message);}};count.addEventListener('click',()=>open());count.addEventListener('keydown',event=>{if(event.key==='Enter'){event.preventDefault();open(event.key==='Enter'?raw(count):event.key);}});td.append(count);}row.append(td);}
 const calc=document.createElement('td');calc.className='p-2 align-top';const calcValues=(filterApplied?selectedLevels(entry):levels(entry)).map(level=>calcValue(entry,level)),choice=document.createElement('select');choice.className='rounded border border-slate-300 px-2 py-1';choice.setAttribute('aria-label','Calc Y/N for '+entry.item.reference);if(new Set(calcValues).size>1){const option=text('option','Varies');option.value='';choice.append(option);}for(const value of ['Y','N']){const option=text('option',value);option.value=value;choice.append(option);}choice.value=new Set(calcValues).size>1?'':calcValues[0]===false?'N':'Y';choice.addEventListener('change',()=>{if(choice.value==='')return;const selected=selectedLevels(entry);if(!selected.length){fail('Select Level before changing Calc Y/N.');return;}for(const level of selected){entry.item.calc_levels[lid(level)]=choice.value==='Y';entry.calcDirty.add(lid(level));entry.editLevels.add(lid(level));}changed(entry);});if(entry.editing)calc.append(choice);else calc.append(text('span',choice.value||'Varies'));row.append(calc);
 const actions=document.createElement('td');actions.className='p-2 align-top text-right';const bar=document.createElement('div');bar.className='flex justify-end gap-2';const remove=text('button','Cancel');remove.type='button';remove.className='rounded border px-2 py-1';const canCancel=!entry.item.id&&!Object.keys(entry.item.members).length;remove.hidden=!canCancel;remove.addEventListener('click',()=>{if(busy||!canCancel)return;entries.splice(entries.indexOf(entry),1);row.remove();if(editingEntry===entry)endEdit();applyFilter();state();});const edit=text('button','Edit');edit.type='button';edit.className='rounded border px-2 py-1';edit.disabled=entry.editing;edit.addEventListener('click',()=>{beginEdit(entry);entry.row.querySelector('input')?.focus();});bar.append(edit,remove);actions.append(bar);row.append(actions);body.append(row);}
 function make(item,groupIndex=null,isNew=false){const entry={item:structuredClone(item),groupIndex,dirty:isNew,editing:isNew,footingsDirty:new Set(),stairDirty:new Set(),calcDirty:new Set(),referenceDirty:new Set(),editLevels:new Set(),dimensionDrafts:{},lengthEdited:false};for(const field of ['members','levels','overrides','base','member_references','connections','level_structures','calc_levels'])entry.item[field]??={};entry.item.direct_register=true;for(const level of model.levels)if(!Object.hasOwn(entry.item.levels,lid(level)))entry.item.levels[lid(level)]=Boolean(entry.item.members[lid(level)]);entries.push(entry);render(entry);return entry;}
 for(const item of model.items)if(item.kind===model.kind&&!item.retired)make(item);
 for(const [i,group]of model.groups.entries())make({reference:group[0].reference,base:structuredClone(group[0]),members:Object.fromEntries(group.map(row=>[String(row.level_id),row.key])),levels:Object.fromEntries(group.map(row=>[String(row.level_id),true])),overrides:{}},i);
 function nextReference(){if(model.kind==='stairs'){const refs=[...model.rows.map(r=>r.reference),...model.items.map(r=>r.reference),...entries.map(r=>r.item.reference)];let highest=0n;for(const ref of refs){const match=String(ref||'').match(/^ST(\d+)$/i);if(match&&BigInt(match[1])>highest)highest=BigInt(match[1]);}return 'ST'+String(highest+1n).padStart(2,'0');}const used=new Set([...model.rows.map(row=>row.reference),...model.items.flatMap(item=>[item.reference,item.canonical_reference]),...entries.map(entry=>entry.item.reference)].filter(Boolean).map(value=>value.toUpperCase()));let n=1;while(used.has((model.profile.prefix+String(n)).toUpperCase()))n++;return model.profile.prefix+String(n);}
 add.addEventListener('click',()=>{if(busy)return;if(!selectedLevels(null).length){fail('Select Level before adding a measurement.');return;}register.hidden=false;save.hidden=false;const entry=make({reference:nextReference(),base:{},members:{},levels:filterApplied?structuredClone(filterLevels):{},overrides:{}},null,true);if(model.kind==='stairs')for(const level of selectedLevels(entry)){entry.item.level_structures[lid(level)]=stairData(entry,level);entry.stairDirty.add(lid(level));entry.editLevels.add(lid(level));}beginEdit(entry);state();entry.row.querySelector('input')?.focus();});
 async function saveMeasurements(){if(busy)return;for(const control of register.querySelectorAll('input'))if(!control.reportValidity())return false;if(!dirty()){endEdit();state();if(model.measurement_return_url)location.assign(model.measurement_return_url);return;}busy=true;state();const token=window.BOQProcessing?.begin('Saving\u2026 Please wait.');try{const response=await fetch(location.href,{method:'POST',credentials:'same-origin',headers:{'Content-Type':'application/json','X-CSRFToken':model.csrf},body:JSON.stringify({save_measurements:true,versions:model.versions,items:entries.filter(entry=>entry.dirty).map(entry=>{const item=measurementPatch(entry);for(const key of ['display_members','association_history'])delete item[key];if(entry.footingsDirty.size)item.footing_intersections=Object.fromEntries([...entry.footingsDirty].map(level=>[level,item.footing_intersections[level]]));else{delete item.footing_intersections;delete item.simple_footings;}return item;})})});await saveResult(response);try{sessionStorage.setItem(feedbackKey,String(Date.now()));}catch(_ignored){}const destination=new URL(model.measurement_return_url||location.href,location.href);destination.searchParams.delete('add');if(filterApplied)destination.searchParams.set('selected_levels',selectedLevels(null).map(lid).join(','));location.assign(destination);return true;}catch(failure){fail(failure.message);return false;}finally{window.BOQProcessing?.end(token);busy=false;state();}}
 save.addEventListener('click',saveMeasurements);
 const heading=document.getElementById('master-heading'),measurementHeading=heading.textContent;
 const measureActions=document.getElementById('master-measure-actions'),costActions=document.getElementById('master-cost-actions'),savedCost=document.getElementById('master-saved-cost');
 function restore(){heading.textContent=measurementHeading;generation.hidden=true;const report=document.getElementById('strip-generated-report');if(report)report.hidden=true;if(window.BOQStripReport)window.BOQStripReport.active=false;register.hidden=false;measureActions.hidden=false;costActions.hidden=true;constituent.disabled=false;topLevels.details.disabled=model.auto_level||!model.levels.length;applyFilter();state();}
 close.addEventListener('click',()=>{if(busy)return;if(model.measurement_return_url){location.assign(model.measurement_return_url);return;}if(model.costing_return_url){location.assign(model.costing_return_url);return;}const destination=new URL(location.href);for(const key of ['kind','level_id','selected_levels'])destination.searchParams.delete(key);location.assign(destination);});
 let costContext=null,costRows=[],savedLookup=0;
 const costRates=document.getElementById('master-cost-rates'),ratesPane=document.getElementById('master-item-rates');
 const costSave=document.getElementById('master-cost-save'),costEdit=document.getElementById('master-cost-edit'),costStatus=document.getElementById('master-cost-status');
 async function costRequest(url,payload){const response=await fetch(url,{method:payload?'POST':'GET',credentials:'same-origin',headers:payload?{'Content-Type':'application/json','X-CSRFToken':model.csrf}:{},body:payload?JSON.stringify(payload):undefined});const content=await response.text();let result;try{result=JSON.parse(content);}catch(_){throw Error('Unable to retrieve costing (HTTP '+response.status+').');}if(!response.ok)throw Error(result.error||result.description||'Costing failed (HTTP '+response.status+').');return result;}
 function selectedCostUrl(){const selected=selectedLevels(null);if(!model.kind||selected.length!==1)return null;const url=new URL(model.cost_url,location.href);url.searchParams.set('part',model.kind);url.searchParams.set('level_id',lid(selected[0]));url.searchParams.set('workspace','master');return url;}
 function showSavedCost(payload){const saved=payload.saved_cost||payload.retained_cost;savedCost.textContent=saved?'Saved Cost: '+model.currency_symbol+' '+saved.total+(payload.requires_recosting?' - Update required':''):'Saved Cost: Not yet costed.';}
 async function refreshSavedCost(){const requestId=++savedLookup,url=selectedCostUrl();if(!url){savedCost.textContent='Saved Cost: Select one constituent and level.';return;}savedCost.textContent='Retrieving saved cost...';try{const payload=await costRequest(url);if(requestId===savedLookup)showSavedCost(payload);}catch(failure){if(requestId===savedLookup)savedCost.textContent='Saved Cost: Unavailable. '+failure.message;}}
 function costPayload(preview){const {calculation_token,sources,revision,rate_versions}=costContext.payload;return {calculation_token,sources,revision,rate_versions,overrides:costContext.overrides,inline_preview:preview,save_costing:!preview};}
 function money(value){return Number(value).toLocaleString('en-ZA',{minimumFractionDigits:2,maximumFractionDigits:2});}
 function costCells(row){return [...generation.querySelectorAll('[data-cost-key]')].filter(td=>td.dataset.costKey===row.key);}
 function costCell(row,key){return costCells(row).find(td=>td.dataset.costField===key);}
 function costDescription(row){return row.description+(row.allowance_editable?' \u2014 '+(row.steel_allowance==null?'Varies':money(row.steel_allowance))+' kg/m\u00b3':'');}
 function pinRates(rows){for(const row of rows)if(row.rate_raw!==''&&row.rate_raw!=null){costContext.overrides[row.key]??={};costContext.overrides[row.key].rate??=String(row.rate_raw);}}
 function openingRateControl(row){
  const control=input(costContext.overrides[row.key]?.rate??row.rate_raw,'Rate for '+row.opening_reference);
  control.dataset.openingRate=row.key;
  setOpeningRate(control,costContext.overrides[row.key]?.rate??row.rate_raw);
  control.addEventListener('input',()=>{delete control.dataset.exactValue;delete control.dataset.displayValue;editValue(row,'rate',control);});
  return control;
 }
 function setOpeningRate(control,value){
  const display=value===''||value==null?'':Number(value).toLocaleString('en-US',{useGrouping:false,minimumFractionDigits:2,maximumFractionDigits:2});
  control.value=display;control.dataset.exactValue=String(value??'');control.dataset.displayValue=display;
 }
 function showCost(result){costRows=result.rows;pinRates(costRows);costContext.incomplete=result.incomplete;costContext.measurementIncomplete=result.measurements_incomplete;const tbody=document.getElementById('master-cost-rows');tbody.replaceChildren();for(const row of costRows){const tr=document.createElement('tr');tr.className='border-t';for(const key of ['description','unit','quantity','rate','total']){const td=document.createElement('td'),value=text('span',key==='description'?costDescription(row):row[key]);td.className='p-2'+(['quantity','rate','total'].includes(key)?' text-right':'');td.dataset.costField=key;td.dataset.costKey=row.key;value.dataset.costValue='';td.append(value);if(key==='rate'&&row.opening_price&&!row.excluded_work){value.hidden=true;td.append(openingRateControl(row));}if(key==='description'&&row.allowance_editable)td.title='Provisional estimate, subject to engineering specifications.';tr.append(td);}tbody.append(tr);}document.getElementById('master-cost-total').textContent=result.total;costSave.disabled=result.incomplete;costStatus.textContent=result.incomplete?'Measurements or rates incomplete.':'';costStatus.hidden=!result.incomplete;costEdit.disabled=false;if(!ratesPane.hidden)renderRates();}
 function costDirty(){costContext.unchangedSaved=false;costStatus.textContent='';costStatus.hidden=true;}
 function validCostInputs(){return [...generation.querySelectorAll('input')].every(control=>control.checkValidity());}
 function editValue(row,field,control){const value=raw(control),number=Number(value),valid=value!==''&&Number.isFinite(number)&&number>=0&&number<=1e12;control.setCustomValidity(valid?'':'Enter a finite non-negative value within 1e12.');costDirty();if(valid){costContext.overrides[row.key]={...costContext.overrides[row.key],[field]:value};if(field==='steel_allowance'&&costContext.overrides[row.key].net_quantity!=null)costContext.overrides[row.key].net_quantity=null;}queueCostPreview();}
 function renderRates(){const body=document.getElementById('master-item-rate-rows');body.replaceChildren();const groups=new Map();for(const row of costRows){if(!row.rate_editable)continue;const key=row.opening_price?row.key:row.common_material+'|'+row.unit;if(!groups.has(key))groups.set(key,[]);groups.get(key).push(row);}for(const rows of groups.values()){const row=rows[0],tr=document.createElement('tr');tr.className='border-t';tr.append(text('td',row.description),text('td',row.unit));const td=document.createElement('td'),values=rows.map(item=>costContext.overrides[item.key]?.rate??item.rate_raw),control=input(new Set(values.map(String)).size===1?values[0]:'','Rate for '+row.description);control.placeholder='Varies';control.addEventListener('input',()=>{for(const item of rows)editValue(item,'rate',control);});td.append(control);tr.append(td);for(const cell of tr.children)cell.className='p-2';body.append(tr);}if(!groups.size){const tr=document.createElement('tr'),td=text('td','No material rates apply to this costing.');td.colSpan=3;td.className='p-2';tr.append(td);body.append(tr);}}
 function renderCostEditors(){costEdit.disabled=true;for(const row of costRows){
  if(row.allowance_editable){const control=input(costContext.overrides[row.key]?.steel_allowance??row.steel_allowance??'','Provisional reinforcement allowance in kg per cubic metre');control.className='inline-block w-20 rounded border border-slate-300 px-2 py-1';control.placeholder='Varies';control.addEventListener('input',()=>editValue(row,'steel_allowance',control));costCell(row,'description').replaceChildren(document.createTextNode(row.description+' \u2014 '),control,document.createTextNode(' kg/m\u00b3'));}
  if(row.quantity_editable){const control=input(costContext.overrides[row.key]?.net_quantity??row.quantity_raw??'','Net costing quantity for '+row.description+' ('+row.unit+')');control.dataset.quantityKey=row.key;control.addEventListener('input',()=>editValue(row,'net_quantity',control));costCell(row,'quantity').querySelector('[data-cost-value]').hidden=true;costCell(row,'quantity').append(control);}
 }}
 // Immediate draft display only; the existing selected-constituent Save is authoritative.
 function localCostTotals(){
  let total=0,complete=true;const evaluated=new Map();
  for(const row of costRows){
   const override=costContext.overrides[row.key]||{};
   let quantity=override.net_quantity??row.quantity_raw;
   const rate=override.rate??row.rate_raw;
   const dependencyChanged=row.depends_on&&evaluated.has(row.depends_on);
   const allowanceChanged=row.allowance_editable&&override.steel_allowance!=null&&String(override.steel_allowance)!==String(row.steel_allowance);
   if((allowanceChanged||dependencyChanged)&&override.net_quantity==null&&(row.allowance_volume!=null||dependencyChanged))quantity=Number(dependencyChanged?evaluated.get(row.depends_on):row.allowance_volume)*Number(override.steel_allowance??row.steel_allowance)-Number(override.deduction||0);
   if(row.excluded_work)quantity=0;
   if(quantity==null||quantity===''||rate==null||rate===''||!Number.isFinite(Number(quantity))||Number(quantity)<0){const span=costCell(row,'total')?.querySelector('[data-cost-value]');if(span)span.textContent='—';complete=false;continue;}
   const edited=allowanceChanged||dependencyChanged||(row.quantity_editable&&override.net_quantity!=null)||(row.rate_editable&&override.rate!=null&&String(override.rate)!==String(row.rate_raw));
   const amount=row.excluded_work?0:edited?Number(quantity)*Number(rate):Number(String(row.total).replace(/,/g,''));
   if(!Number.isFinite(amount)){complete=false;continue;}
   for(const [field,value]of Object.entries({quantity:money(quantity),rate:money(rate),total:money(amount)})){
    const span=costCell(row,field)?.querySelector('[data-cost-value]');if(span)span.textContent=value;
   }
   const rateControl=costCell(row,'rate')?.querySelector('[data-opening-rate]');if(rateControl&&document.activeElement!==rateControl)setOpeningRate(rateControl,rate);
   total+=amount;evaluated.set(row.key,Number(quantity));
  }
  document.getElementById('master-cost-total').textContent=complete?money(total):'Incomplete';return complete;
 }
 function queueCostPreview(){
  const complete=localCostTotals();costContext.pending=false;
  costSave.disabled=costContext.measurementIncomplete||!complete||!validCostInputs();
 }
 function openMeasurements(addRow=false){
  if(busy)return;
  if(model.measurement_url){const url=new URL(model.measurement_url,location.href);if(addRow)url.searchParams.set('capture_add','1');location.assign(url);return;}
  const url=new URL(location.href);url.searchParams.set('capture','1');url.searchParams.set('pricing_return','1');
  url.searchParams.delete('open_pricing');if(addRow)url.searchParams.set('add','1');else url.searchParams.delete('add');
  location.assign(url);
 }
 document.getElementById('master-cost-measure-add')?.addEventListener('click',()=>openMeasurements(true));
 costRates.addEventListener('click',()=>{if(busy||!costContext)return;ratesPane.hidden=!ratesPane.hidden;costRates.setAttribute('aria-expanded',String(!ratesPane.hidden));if(!ratesPane.hidden)renderRates();});

 function finishCosting(){if(costContext)clearTimeout(costContext.previewTimer);if(model.costing_return_url){location.assign(model.costing_return_url);return;}restore();ratesPane.hidden=true;document.getElementById('master-item-rate-rows').replaceChildren();costRates.setAttribute('aria-expanded','false');error.hidden=true;costContext=null;}
 generate.addEventListener('click',async()=>{
  if(busy||dirty())return;const url=selectedCostUrl();if(!url){fail('Select one Level for Pricing.');return;}
  busy=true;state();constituent.disabled=true;topLevels.details.disabled=true;const token=window.BOQProcessing?.begin('Retrieving pricing... Please wait.');
  try{const payload=await costRequest(url);costContext={url,payload,overrides:structuredClone(payload.overrides),unchangedSaved:Boolean(payload.saved_cost&&!payload.requires_recosting)};showSavedCost(payload);
   if(costContext.unchangedSaved){showCost(payload.saved_cost);}
   else{showCost(await costRequest(url,costPayload(true)));}
   generation.hidden=false;register.hidden=true;document.getElementById('master-register-empty').hidden=true;measureActions.hidden=true;costActions.hidden=false;topLevels.details.disabled=true;heading.textContent='Item Pricing \u2014 '+model.block_name+' / '+selectedLevels(null)[0].name+' / '+model.profile.name;error.hidden=true;
  }catch(failure){costContext=null;constituent.disabled=false;topLevels.details.disabled=model.auto_level||!model.levels.length;fail(failure.message);}finally{window.BOQProcessing?.end(token);busy=false;state();}
 });
 costEdit.addEventListener('click',()=>openMeasurements());
 costSave.addEventListener('click',async()=>{
  if(busy||!costContext||costContext.pending)return;
  for(const control of generation.querySelectorAll('input'))if(!control.reportValidity())return;
  if(costContext.unchangedSaved){finishCosting();return;}
  busy=true;costSave.disabled=true;costEdit.disabled=true;const token=window.BOQProcessing?.begin('Saving... Please wait.');
  try{const result=await costRequest(costContext.url,costPayload(false));if(!result.saved)throw Error('Costing save was not confirmed.');++savedLookup;showSavedCost({saved_cost:result.saved_cost,requires_recosting:false});finishCosting();savedMessage();}
  catch(failure){fail(failure.message);costSave.disabled=false;costEdit.disabled=false;}
  finally{window.BOQProcessing?.end(token);busy=false;state();}
 });
 document.getElementById('master-cost-close').addEventListener('click',()=>{if(busy)return;finishCosting();});
 topLevels=levelPicker(null,values=>{if(busy||costContext){topLevels.set(filterLevels);return;}if(dirty()){topLevels.set(filterLevels);fail('Save measurements before changing level.');return;}const selected=model.levels.find(level=>values[lid(level)]);const destination=new URL(location.href);destination.searchParams.set('selected_levels',selected?lid(selected):'');destination.searchParams.delete('level_id');busy=true;state();location.assign(destination);});
 topLevels.details.setAttribute('aria-label','Level Selection');document.getElementById('master-levels-selection').append(topLevels.details);

 constituent.addEventListener('change',()=>{if(busy)return;if(dirty()&&!confirm('Discard unsaved register changes and change constituent?')){constituent.value=model.kind;return;}const form=document.getElementById('master-selection-form');if(filterApplied){const context=document.createElement('input');context.type='hidden';context.name='selected_levels';context.value=selectedLevels(null).map(lid).join(',');form.append(context);}form.requestSubmit();});
 const selectionParams=new URL(location.href).searchParams;
 const requested=selectionParams.has('selected_levels')?selectionParams.get('selected_levels').split(','):model.initial_level_id?[String(model.initial_level_id)]:[];
 const eligible=requested.filter(id=>model.levels.some(level=>lid(level)===id));
 const initial=model.auto_level&&model.levels.length===1?[lid(model.levels[0])]:eligible.length===1?eligible:[];
 filterLevels=Object.fromEntries(model.levels.map(level=>[lid(level),initial.includes(lid(level))]));filterApplied=true;topLevels.set(filterLevels);for(const entry of entries)rerender(entry);applyFilter();

 if(model.capture_mode&&new URL(location.href).searchParams.get('add')==='1')add.click();
 state();if(model.kind){if(!model.capture_mode&&(model.costing_return_url||model.open_pricing))generate.click();else refreshSavedCost();}else{register.hidden=true;savedCost.hidden=true;measureActions.hidden=true;document.getElementById('master-register-empty').hidden=true;}
 function levelPicker(initial,changed){
  const select=document.createElement('select');select.id='master-level';select.className='block w-full rounded border border-green-200 bg-white p-2 text-sm';
  if(!model.auto_level||!model.levels.length){const option=text('option','Select Level');option.value='';select.append(option);}
  for(const level of model.levels){const option=text('option',level.name);option.value=lid(level);select.append(option);}
  select.disabled=model.auto_level||!model.levels.length;
  const value=()=>Object.fromEntries(model.levels.map(level=>[lid(level),lid(level)===select.value]));
  const set=values=>{const chosen=model.levels.filter(level=>values?.[lid(level)]);select.value=chosen.length===1?lid(chosen[0]):model.auto_level&&model.levels.length===1?lid(model.levels[0]):'';};
  select.addEventListener('change',()=>changed?.(value()));set(initial);return {details:select,value,set};
 }
})();
