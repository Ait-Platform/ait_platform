/* The register is the capture workspace. Source identities remain immutable. */
(()=>{
 const host=document.getElementById('boq-master');if(!host)return;
 const model=JSON.parse(document.getElementById('master-data').textContent),body=document.getElementById('master-rows'),register=document.getElementById('master-register'),error=document.getElementById('master-error'),add=document.getElementById('master-add'),save=document.getElementById('master-save'),generate=document.getElementById('master-generate'),close=document.getElementById('master-close'),generation=document.getElementById('master-generate-workspace'),constituent=document.getElementById('master-constituent');let busy=false,editingEntry=null,filterApplied=false,filterLevels={};const entries=[];let topLevels=null;
 const text=(tag,value)=>{const el=document.createElement(tag);el.textContent=value;return el;},raw=input=>input.value.trim().replace(/^(\d*),(\d*)$/,'$1.$2'),lid=level=>String(level.id),fields=model.dimension_fields,labels=model.dimension_labels;
 const rawRows=new Map(model.rows.map(row=>[String(row.level_id)+':'+row.key,row]));
 async function saveResult(response){const body=await response.text();let result=null;try{result=JSON.parse(body);}catch(_ignored){}if(!response.ok){const doc=result?null:new DOMParser().parseFromString(body,'text/html'),message=result?.error||result?.message||doc?.querySelector('[role=alert],.alert-danger,p')?.textContent?.trim();throw Error(message||'Save failed (HTTP '+response.status+').');}if(!result?.saved||result.persisted!==true)throw Error(result?.error||'Save response did not confirm persistence.');return result;}
 function fail(message){error.textContent=message;error.hidden=false;}
 function dirty(){return entries.some(entry=>entry.dirty);}
 function state(){add.disabled=busy||!model.kind||!selectedLevels(null).length;save.disabled=busy||(!dirty()&&!editingEntry);generate.disabled=busy||dirty()||!model.kind||!selectedLevels(null).length;generate.title=dirty()?'Save measurements before costing from saved records.':'';}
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
 function cell(entry,field,parent){
  if(field==='reference'){const context=filterApplied?selectedLevels(entry):levels(entry),shown=sameValue(context.map(level=>value(entry,'reference',level)));if(!entry.editing)parent.append(text('span',shown.varies?'Varies':shown.current||entry.item.reference));else{const control=input(shown.varies?'':shown.current||entry.item.reference,'Reference');control.inputMode='text';parent.append(control);control.addEventListener('input',()=>{if(!entry.item.id)entry.item.reference=control.value.trim();for(const level of selectedLevels(entry)){setValue(entry,'reference',level,control.value.trim());entry.editLevels.add(lid(level));entry.referenceDirty.add(lid(level));}changed(entry);});}return;}
  const relevant=filterApplied?selectedLevels(entry):levels(entry),values=dimensionValues(entry,field,relevant),display=sameValue(values.length?values:[entry.dimensionDrafts[field]?.['*']??entry.item.base[field]??'']);
  if(!entry.editing){parent.append(text('span',display.varies?'Varies':display.current||'\u2014'));return;}
  const control=input(display.varies?'':display.current,labels[field]||field);
  control.placeholder=display.varies?'Varies':'';control.title='Edited dimensions apply only to Level Selection.';parent.append(control);
  control.addEventListener('input',()=>{const selected=selectedLevels(entry);if(!selected.length&&(entry.item.id||Object.keys(entry.item.members).length)){fail('Select Level before editing dimensions.');return;}entry.dimensionDrafts[field]??={};for(const key of selected.length?selected.map(lid):['*']){entry.dimensionDrafts[field][key]=raw(control);if(key!=='*')entry.editLevels.add(key);}changed(entry);});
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
    else for(const id of targets)if(Object.hasOwn(item[field]||{},id)&&(field!=='member_references'||entry.referenceDirty.has(id))&&(field!=='level_structures'||dimensionLevels.has(id))&&(field!=='footing_intersections'||entry.footingsDirty.has(id)))changed[id]=item[field][id];
    if(Object.keys(changed).length)patch[field]=changed;
   }
   patch.calc_levels=Object.fromEntries([...entry.calcDirty].map(id=>[id,item.calc_levels[id]]));
   if(entry.footingsDirty.size)patch.simple_footings=true;
   return patch;
  }
  item.edit_levels=targets.length?targets:selectedLevels(null).map(lid);
  for(const field of ['members','levels','overrides','member_references','calc_levels','level_structures','footing_intersections'])if(item[field])item[field]=Object.fromEntries(Object.entries(item[field]).filter(([id])=>item.edit_levels.includes(id)));
  item.levels=Object.fromEntries(item.edit_levels.filter(id=>item.levels[id]||item.members[id]).map(id=>[id,true]));
  delete item.retired;delete item.unlink;
  return item;
 }

 function calcValue(entry,level){const id=lid(level);if(Object.hasOwn(entry.item.calc_levels,id))return entry.item.calc_levels[id];return !entry.item.levels[id]?false:value(entry,'calc_enabled',level)!==false&&!['existing','retained','removed'].includes(value(entry,'work_status',level));}
 function applyFilter(){const selected=selectedLevels(null);for(const entry of entries)entry.row.hidden=Boolean(entry.item.retired)||!selected.some(level=>{const id=lid(level);return entry.item.levels[id]||entry.item.members[id]||Object.keys(entry.item.overrides[id]||{}).length||Object.values(entry.dimensionDrafts).some(values=>Object.hasOwn(values,id));});const empty=document.getElementById('master-register-empty');if(empty){empty.hidden=entries.some(entry=>!entry.row.hidden);empty.textContent=model.selection_error||(!selected.length?'Select Level to retrieve measurements.':'No measurements are registered for this constituent and level.');}}
 function rerender(entry){const before=entry.row;render(entry);before.replaceWith(entry.row);applyFilter();}
 function beginEdit(entry){if(!selectedLevels(entry).length){fail('Select Level before editing.');return;}for(const other of entries)if(other!==entry&&other.editing){other.editing=false;rerender(other);}entry.editing=true;editingEntry=entry;rerender(entry);state();}
 function endEdit(){editingEntry=null;for(const entry of entries)if(entry.editing){entry.editing=false;rerender(entry);}applyFilter();}

 function render(entry){const row=document.createElement('tr');row.className='border-t';entry.row=row;const reference=document.createElement('td');reference.className='p-2 align-top';cell(entry,'reference',reference);row.append(reference);
 for(const field of fields){const td=document.createElement('td');td.className='p-2 align-top';cell(entry,field,td);td.addEventListener('input',()=>{if(field==='length_mm')entry.lengthEdited=true;});row.append(td);}
 if(model.kind==='strip'){const td=document.createElement('td');td.className='p-2 align-top';const counts=model.levels.filter(level=>entry.item.levels[lid(level)]).map(level=>(entry.item.footing_intersections?.[lid(level)]||[]).reduce((sum,row)=>sum+Number(row.count||0),0)),shown=new Set(counts).size>1?'Varies':String(counts[0]||0);if(!entry.editing)td.append(text('span',shown));else{const count=input(shown,'Intersecting footings');count.className='rounded border p-2 w-20';count.setAttribute('aria-haspopup','dialog');const open=next=>{if(busy)return;try{window.BOQStripFootings?.openDraft(measurementItem(entry),(level,rows)=>{entry.item.footing_intersections??={};entry.item.footing_intersections[level]=rows;entry.footingsDirty.add(String(level));entry.editLevels.add(String(level));entry.item.simple_footings=true;changed(entry);rerender(entry);},next);}catch(failure){fail(failure.message);}};count.addEventListener('click',()=>open());count.addEventListener('change',()=>open(raw(count)));count.addEventListener('keydown',event=>{if(event.key==='Enter'||/^[0-9]$/.test(event.key)){event.preventDefault();open(event.key==='Enter'?raw(count):event.key);}});td.append(count);}row.append(td);}
 const calc=document.createElement('td');calc.className='p-2 align-top';const calcValues=(filterApplied?selectedLevels(entry):levels(entry)).map(level=>calcValue(entry,level)),choice=document.createElement('select');choice.className='rounded border border-slate-300 px-2 py-1';choice.setAttribute('aria-label','Calc Y/N for '+entry.item.reference);if(new Set(calcValues).size>1){const option=text('option','Varies');option.value='';choice.append(option);}for(const value of ['Y','N']){const option=text('option',value);option.value=value;choice.append(option);}choice.value=new Set(calcValues).size>1?'':calcValues[0]===false?'N':'Y';choice.addEventListener('change',()=>{if(choice.value==='')return;const selected=selectedLevels(entry);if(!selected.length){fail('Select Level before changing Calc Y/N.');return;}for(const level of selected){entry.item.calc_levels[lid(level)]=choice.value==='Y';entry.calcDirty.add(lid(level));entry.editLevels.add(lid(level));}changed(entry);});if(entry.editing)calc.append(choice);else calc.append(text('span',choice.value||'Varies'));row.append(calc);
 const actions=document.createElement('td');actions.className='p-2 align-top text-right';const bar=document.createElement('div');bar.className='flex justify-end gap-2';const remove=text('button','Cancel');remove.type='button';remove.className='rounded border px-2 py-1';const canCancel=!entry.item.id&&!Object.keys(entry.item.members).length;remove.hidden=!canCancel;remove.addEventListener('click',()=>{if(busy||!canCancel)return;entries.splice(entries.indexOf(entry),1);row.remove();if(editingEntry===entry)endEdit();applyFilter();state();});const edit=text('button','Edit');edit.type='button';edit.className='rounded border px-2 py-1';edit.disabled=entry.editing;edit.addEventListener('click',()=>{beginEdit(entry);entry.row.querySelector('input')?.focus();});bar.append(edit,remove);actions.append(bar);row.append(actions);body.append(row);}
 function make(item,groupIndex=null,isNew=false){const entry={item:structuredClone(item),groupIndex,dirty:isNew,editing:isNew,footingsDirty:new Set(),calcDirty:new Set(),referenceDirty:new Set(),editLevels:new Set(),dimensionDrafts:{},lengthEdited:false};for(const field of ['members','levels','overrides','base','member_references','connections','level_structures','calc_levels'])entry.item[field]??={};entry.item.direct_register=true;for(const level of model.levels)if(!Object.hasOwn(entry.item.levels,lid(level)))entry.item.levels[lid(level)]=Boolean(entry.item.members[lid(level)]);entries.push(entry);render(entry);return entry;}
 for(const item of model.items)if(item.kind===model.kind&&!item.retired)make(item);
 for(const [i,group]of model.groups.entries())make({reference:group[0].reference,base:structuredClone(group[0]),members:Object.fromEntries(group.map(row=>[String(row.level_id),row.key])),levels:Object.fromEntries(group.map(row=>[String(row.level_id),true])),overrides:{}},i);
 function nextReference(){const used=new Set([...model.rows.map(row=>row.reference),...model.items.flatMap(item=>[item.reference,item.canonical_reference]),...entries.map(entry=>entry.item.reference)].filter(Boolean).map(value=>value.toUpperCase()));let n=1;while(used.has((model.profile.prefix+String(n)).toUpperCase()))n++;return model.profile.prefix+String(n);}
 add.addEventListener('click',()=>{if(busy)return;if(!selectedLevels(null).length){fail('Select Level before adding a measurement.');return;}register.hidden=false;save.hidden=false;const entry=make({reference:nextReference(),base:{},members:{},levels:filterApplied?structuredClone(filterLevels):{},overrides:{}},null,true);beginEdit(entry);state();entry.row.querySelector('input')?.focus();});
 save.addEventListener('click',async()=>{if(busy)return;if(!dirty()){endEdit();state();return;}busy=true;state();const token=window.BOQProcessing?.begin('Saving\u2026 Please wait.');try{const response=await fetch(location.href,{method:'POST',credentials:'same-origin',headers:{'Content-Type':'application/json','X-CSRFToken':model.csrf},body:JSON.stringify({versions:model.versions,items:entries.filter(entry=>entry.dirty).map(entry=>{const item=measurementPatch(entry);for(const key of ['display_members','association_history'])delete item[key];if(entry.footingsDirty.size)item.footing_intersections=Object.fromEntries([...entry.footingsDirty].map(level=>[level,item.footing_intersections[level]]));else{delete item.footing_intersections;delete item.simple_footings;}return item;})})});await saveResult(response);const destination=new URL(location.href);if(filterApplied)destination.searchParams.set('selected_levels',selectedLevels(null).map(lid).join(','));location.assign(destination);}catch(failure){fail(failure.message);}finally{window.BOQProcessing?.end(token);busy=false;state();}});
 const heading=document.getElementById('master-heading'),measurementHeading=heading.textContent;
 const measureActions=document.getElementById('master-measure-actions'),costActions=document.getElementById('master-cost-actions'),savedCost=document.getElementById('master-saved-cost');
 function restore(){heading.textContent=measurementHeading;generation.hidden=true;const report=document.getElementById('strip-generated-report');if(report)report.hidden=true;if(window.BOQStripReport)window.BOQStripReport.active=false;register.hidden=false;measureActions.hidden=false;costActions.hidden=true;constituent.disabled=false;topLevels.details.disabled=model.auto_level||!model.levels.length;applyFilter();state();}
 close.addEventListener('click',()=>{if(busy)return;endEdit();restore();error.hidden=true;});
 let costContext=null,costRows=[],savedLookup=0;
 const costSave=document.getElementById('master-cost-save'),costEdit=document.getElementById('master-cost-edit'),costStatus=document.getElementById('master-cost-status');
 async function costRequest(url,payload){const response=await fetch(url,{method:payload?'POST':'GET',credentials:'same-origin',headers:payload?{'Content-Type':'application/json','X-CSRFToken':model.csrf}:{},body:payload?JSON.stringify(payload):undefined});const content=await response.text();let result;try{result=JSON.parse(content);}catch(_){throw Error('Unable to retrieve costing (HTTP '+response.status+').');}if(!response.ok)throw Error(result.error||result.description||'Costing failed (HTTP '+response.status+').');return result;}
 function selectedCostUrl(){const selected=selectedLevels(null);if(!model.kind||selected.length!==1)return null;const url=new URL(model.cost_url,location.href);url.searchParams.set('part',model.kind);url.searchParams.set('level_id',lid(selected[0]));url.searchParams.set('workspace','master');return url;}
 function showSavedCost(payload){savedCost.textContent=payload.saved_cost?'Saved Cost: R'+payload.saved_cost.total+(payload.requires_recosting?' - Update required':''):'Saved Cost: Not yet costed.';}
 async function refreshSavedCost(){const requestId=++savedLookup,url=selectedCostUrl();if(!url){savedCost.textContent='Saved Cost: Select one constituent and level.';return;}savedCost.textContent='Retrieving saved cost...';try{const payload=await costRequest(url);if(requestId===savedLookup)showSavedCost(payload);}catch(failure){if(requestId===savedLookup)savedCost.textContent='Saved Cost: Unavailable. '+failure.message;}}
 function costPayload(preview){const {calculation_token,sources,revision,rate_versions}=costContext.payload;return {calculation_token,sources,revision,rate_versions,overrides:costContext.overrides,inline_preview:preview};}
 function showCost(result){costRows=result.rows;costContext.incomplete=result.incomplete;const tbody=document.getElementById('master-cost-rows');tbody.replaceChildren();for(const row of costRows){const tr=document.createElement('tr');tr.className='border-t';for(const key of ['description','unit','quantity','rate','total']){let shown=row[key];if(key==='description'&&row.allowance_editable)shown+=' \u2014 '+(row.steel_allowance==null?'Varies':money(row.steel_allowance))+' kg/m\u00b3';const td=text('td',shown);td.className='p-2'+(['quantity','rate','total'].includes(key)?' text-right':'');td.dataset.costField=key;td.dataset.costKey=row.key;if(key==='description'&&row.allowance_editable)td.title='Provisional estimate, subject to engineering specifications.';tr.append(td);}tbody.append(tr);}document.getElementById('master-cost-total').textContent=result.total;costSave.disabled=result.incomplete;costStatus.textContent=result.incomplete?'Measurements or rates incomplete.':'';costStatus.hidden=!result.incomplete;costEdit.disabled=false;}
 function money(value){return Number(value).toLocaleString('en-ZA',{minimumFractionDigits:2,maximumFractionDigits:2});}
 function costDirty(){costContext.unchangedSaved=false;costStatus.textContent='Update required';costStatus.hidden=false;}
 function renderCostEditors(){
  costEdit.disabled=true;
  for(const row of costRows){
   const cells=[...generation.querySelectorAll('[data-cost-key]')].filter(td=>td.dataset.costKey===row.key),cell=key=>cells.find(td=>td.dataset.costField===key);
   if(row.common_material){const control=input(row.rate_raw,'Common project rate for '+row.description);control.disabled=busy;control.addEventListener('change',()=>applyCommonRate(row,control));cell('rate').replaceChildren(control);}
   if(row.allowance_editable){const control=input(row.steel_allowance??'','Provisional reinforcement allowance in kg per cubic metre');control.className='inline-block w-20 rounded border border-slate-300 px-2 py-1';control.placeholder='Varies';control.disabled=busy;
    control.addEventListener('input',()=>{const value=raw(control),allowance=Number(value),volume=Number(row.allowance_volume),valid=value!==''&&Number.isFinite(allowance)&&allowance>=0&&allowance<=1e12&&row.allowance_volume!=null;
     if(valid){costContext.overrides[row.key]={...costContext.overrides[row.key],steel_allowance:value};row.quantity_raw=String(volume*allowance);cell('quantity').textContent=money(row.quantity_raw);cell('total').textContent=money(Number(row.quantity_raw)*Number(row.rate_raw));document.getElementById('master-cost-total').textContent=money(costRows.reduce((sum,item)=>sum+(item.quantity_raw!=null&&item.rate_raw!==''&&Number.isFinite(Number(item.quantity_raw)*Number(item.rate_raw))?Number(item.quantity_raw)*Number(item.rate_raw):0),0));}
     control.setCustomValidity(valid?'':'Enter a finite non-negative allowance.');costDirty();costSave.disabled=!valid||costContext.incomplete;
    });cell('description').replaceChildren(document.createTextNode(row.description+' \u2014 '),control,document.createTextNode(' kg/m\u00b3'));
   }
  }
 }
 async function applyCommonRate(row,control){
  if(busy||!costContext)return;const rate=raw(control),value=Number(rate);if(rate===''||!Number.isFinite(value)||value<0||value>999999999999.99){control.setCustomValidity('Enter a valid non-negative rate.');control.reportValidity();return;}control.setCustomValidity('');
  for(const editor of generation.querySelectorAll('input'))if(editor!==control&&!editor.reportValidity()){control.value=row.rate_raw;return;}
  const price=costContext.payload.rate_versions[row.common_material];if(Number(price.rate)===value&&price.rate!=null){control.value=price.rate;return;}
  if(!confirm('Apply '+row.description+' at R'+money(value)+' project-wide? Affected saved costs will show Update required. Saved amounts will remain unchanged.')){control.value=row.rate_raw;return;}
  busy=true;costSave.disabled=true;costEdit.disabled=true;for(const editor of generation.querySelectorAll('input'))editor.disabled=true;const token=window.BOQProcessing?.begin('Saving common project rate...');
  try{const expected=Object.fromEntries(Object.entries(costContext.payload.rate_versions).map(([key,entry])=>[key,{rate:entry.rate,source:entry.source}]));const result=await costRequest(costContext.payload.common_rates_url,{confirmed:true,expected,rates:{[row.common_material]:{rate,source:price.source}}});if(!result.saved)throw Error('Common rate save was not confirmed.');
   const drafts=structuredClone(costContext.overrides),before=costContext.payload,payload=await costRequest(costContext.url);if(JSON.stringify(before.sources)!==JSON.stringify(payload.sources)||JSON.stringify(before.overrides)!==JSON.stringify(payload.overrides))throw Error('Measurements or saved costing changed during the rate update.');costContext.payload=payload;costContext.overrides=structuredClone(payload.overrides);for(const [key,entry] of Object.entries(drafts))if(entry.steel_allowance!=null)costContext.overrides[key]={...costContext.overrides[key],steel_allowance:entry.steel_allowance};showSavedCost(payload);showCost(await costRequest(costContext.url,costPayload(true)));costDirty();
  }catch(failure){costContext=null;fail(failure.message+' Reopen Costing before retrying.');costSave.disabled=true;costEdit.disabled=true;}
  finally{window.BOQProcessing?.end(token);busy=false;if(costContext)renderCostEditors();state();}
 }

 function finishCosting(){restore();error.hidden=true;costContext=null;}
 generate.addEventListener('click',async()=>{
  if(busy||dirty())return;const url=selectedCostUrl();if(!url){fail('Select one Level for Costing.');return;}
  busy=true;state();constituent.disabled=true;topLevels.details.disabled=true;const token=window.BOQProcessing?.begin('Retrieving costing... Please wait.');
  try{const payload=await costRequest(url);costContext={url,payload,overrides:structuredClone(payload.overrides),unchangedSaved:Boolean(payload.saved_cost&&!payload.requires_recosting)};showSavedCost(payload);
   if(costContext.unchangedSaved){showCost(payload.saved_cost);}
   else{showCost(await costRequest(url,costPayload(true)));}
   generation.hidden=false;register.hidden=true;document.getElementById('master-register-empty').hidden=true;measureActions.hidden=true;costActions.hidden=false;topLevels.details.disabled=true;heading.textContent='Item Costing \u2014 '+model.block_name+' / '+selectedLevels(null)[0].name+' / '+model.profile.name;error.hidden=true;
  }catch(failure){costContext=null;constituent.disabled=false;topLevels.details.disabled=model.auto_level||!model.levels.length;fail(failure.message);}finally{window.BOQProcessing?.end(token);busy=false;state();}
 });
 costEdit.addEventListener('click',async()=>{if(busy||!costContext)return;busy=true;costEdit.disabled=true;costSave.disabled=true;try{showCost(await costRequest(costContext.url,costPayload(true)));}catch(failure){fail(failure.message);costEdit.disabled=false;costSave.disabled=true;}finally{busy=false;if(costContext)renderCostEditors();state();}});
 costSave.addEventListener('click',async()=>{
  if(busy||!costContext)return;
  for(const control of generation.querySelectorAll('input'))if(!control.reportValidity())return;
  if(costContext.unchangedSaved){finishCosting();return;}
  busy=true;costSave.disabled=true;costEdit.disabled=true;const token=window.BOQProcessing?.begin('Saving... Please wait.');
  try{const result=await costRequest(costContext.url,costPayload(false));if(!result.saved)throw Error('Costing save was not confirmed.');++savedLookup;showSavedCost({saved_cost:result.saved_cost,requires_recosting:false});finishCosting();savedCost.textContent+=' Saved successfully.';}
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

 state();refreshSavedCost();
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
