/* Six-field strip capture; original lengths and historical step metadata remain preserved. */
(() => {
  const scope=document.getElementById('foundation-scope');
  scope?.querySelector('#foundation-block')?.addEventListener('change',()=>{scope.elements.measurement_node_id.disabled=true;scope.requestSubmit();});
  const form=document.getElementById('foundation-form');if(!form)return;
  const $=id=>document.getElementById(id),clone=value=>JSON.parse(JSON.stringify(value));
  const records=JSON.parse($('foundation-records').textContent),footprints=JSON.parse($('foundation-footprints').textContent),sharedPoints=JSON.parse($('foundation-points').textContent);
  const perimeterSource=JSON.parse($('foundation-perimeter').textContent);
  const layoutSource=JSON.parse($('foundation-run-source').textContent);
  const capture=$('foundation-capture'),register=$('foundation-register'),error=$('foundation-error'),unit=$('foundation-unit'),registerToggle=$('foundation-register-toggle');
  const menu=$('foundation-menu'),pointsPanel=$('foundation-shared-points'),groupsPanel=$('foundation-column-groups'),pointsToggle=$('foundation-points-toggle'),workspaceHeading=$('foundation-workspace-heading');
  let activeWorkspace='menu',captureParent='menu',reportParent='menu';
  function showWorkspace(name,title=''){
    menu.hidden=name!=='menu';scope.hidden=name!=='menu';$('foundation-menu-context').hidden=name!=='menu';
    $('foundation-level-heights').hidden=name!=='heights';
    capture.hidden=name!=='capture';register.hidden=name!=='register';pointsPanel.hidden=name!=='points';groupsPanel.hidden=name!=='groups';$('foundation-report').hidden=name!=='report';
    workspaceHeading.hidden=name==='menu'||name==='report';$('foundation-workspace-title').textContent=title;
    $('foundation-groups-toggle').setAttribute('aria-expanded',String(name==='groups'));registerToggle.setAttribute('aria-expanded',String(name==='register'));pointsToggle.setAttribute('aria-expanded',String(name==='points'));
    activeWorkspace=name;
    $('boq-foundation-workspace').classList.toggle('foundation-run-active',name==='capture'&&captureKind==='run');
    window.AITBOQWorkspaceHeader?.set(title||({menu:'Measurement',register:'Register',points:'Foundation Depths',groups:'Column Groups',heights:'Level Heights',report:'Generate Report'})[name],name==='menu'?null:backFromWorkspace);
  }
  function restoreWorkspace(name){
    showWorkspace(name,({register:'Register',points:'Foundation Depths',groups:'Column Groups',heights:'Level Heights',menu:'Measurement'})[name]);
    document.dispatchEvent(new Event('boq-capture-clean'));
  }
  function backFromWorkspace(){
    if(busy)return;
    if(removing){if(removalUncertain)window.location.reload();return;}
    const parent=activeWorkspace==='capture'?captureParent:activeWorkspace==='report'?reportParent:'menu';
    if(uncertain||activeWorkspace==='report'){
      // Reload changed data while retaining the explicitly selected parent view.
      const url=new URL(window.location.href);url.hash=parent==='menu'?'':'measurement-'+parent;
      document.dispatchEvent(new Event('boq-capture-clean'));window.history.replaceState(null,'',url);window.location.reload();return;
    }
    reportRequest++;restoreWorkspace(parent);
  }
  const fields={slab_thickness:'foundation-slab-thickness'};
  let draft={},side=null,source=null,busy=false,uncertain=false,editingReference=null;
  let run=null,pointEdit=null;
  const scheduleHub=document.getElementById('boq-foundation-workspace');
  scheduleHub?.addEventListener('click',event=>{
    const action=event.target.closest('[data-foundation-edit],[data-foundation-group-edit],[data-foundation-common-edit],[data-foundation-remove-record],[data-foundation-entry]');
    if(!action||!scheduleHub.dataset.scheduleUrl)return;
    let part=action.dataset.foundationCommonEdit!==undefined?'ground_slab':action.dataset.foundationGroupKind==='pile'?'piles':action.dataset.foundationGroupEdit?'footings':action.dataset.foundationEdit?'strip':action.dataset.foundationEntry==='side'?'strip':action.dataset.foundationEntry==='pile'?'piles':action.dataset.foundationEntry==='footing'?'footings':action.dataset.foundationRemoveSide?'strip':action.dataset.foundationRemoveKind==='common'?'ground_slab':action.dataset.foundationRemoveKind==='pile'?'piles':'footings';
    if(part==='piles'){
      const record=records.find(r=>String(r.id)===String(action.dataset.foundationGroupRecord||action.dataset.foundationRemoveRecord||action.dataset.entryRecord));
      const group=record?.data?.foundation_capture?.piles?.find(g=>String(g.id)===String(action.dataset.foundationGroupEdit||action.dataset.foundationRemoveGroup||action.dataset.entryId));
      if(group?.kind==='auger')part='auger_piles';
    }
    const url=new URL(scheduleHub.dataset.scheduleUrl,location.href);url.searchParams.set('part',part);event.preventDefault();event.stopImmediatePropagation();location.assign(url);
  },true);

  const overridden=new Set();
  let captureKind='side',group=null,editingGroupId=null,reportRequest=0;
  const steelScopes=[['strip','Strip foundations'],['footings','Column footings'],['columns','Columns'],['piles','Piling / augering'],['slab','Ground slab']];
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
  function parsedPoints(reference,labels=''){
    if(labels){const text=labels.trim().toUpperCase(),points=/[\s,;]/.test(text)?text.split(/[\s,;]+/):[...text];
      const matches=points.flatMap(a=>points.filter(b=>b!==a&&a+b===reference).map(b=>[a,b]));if(matches.length===1)return matches[0];}
    const match=reference.match(/^([A-Z][A-Z0-9]{0,7})[-/: ]([A-Z][A-Z0-9]{0,7})$/)||reference.match(/^([A-Z][0-9]*)([A-Z][0-9]*)$/);
    return match?[match[1],match[2]]:[];
  }
  function edgeKey(reference,labels=''){
    const points=parsedPoints(reference,labels);return JSON.stringify(points.length?['points',...points.sort()]:['reference',[reference,[...reference].reverse().join('')].sort()[0]]);
  }
  function sourceSegment(entry,reference){
    const footprint=entry.data.footprint,key=edgeKey(reference,footprint.labels);
    const matches=footprint.segments.filter(row=>edgeKey(row.reference,footprint.labels)===key);return matches.length===1?matches[0]:null;
  }
  function retrieveGeometry(reference){
    const existing=draft.sides.find(row=>row.reference===reference)||(draft.retired_sides||[]).find(row=>row.reference===reference);
    source=footprints.find(row=>row.id===existing?.source_geometry_id)||footprints.find(row=>row.id===draft.source_footprint_id&&sourceSegment(row,reference))||null;
    if(!source){const matches=footprints.filter(row=>sourceSegment(row,reference));source=matches.length===1?matches[0]:null;}
  }
  function endpoints(reference){
    const saved=draft.sides.find(row=>row.reference===reference);
    if(saved?.start_point&&saved?.end_point)return [saved.start_point,saved.end_point];
    const labels=[draft.footprint,...footprints.map(row=>row.data.footprint.labels)].filter(Boolean),known=[];
    for(const label of labels){const points=parsedPoints(reference,label);if(points.length)known.push(points);}
    const distinct=[...new Map(known.map(points=>[JSON.stringify(points),points])).values()];
    return distinct.length===1?distinct[0]:parsedPoints(reference);
  }
  function recordedDepth(row,end){
    return end?(row.display_depth_end??row.depth_end??row.end_bottom):(row.display_depth_start??row.depth_start??(row.continuous_start?row.resolved_start_bottom:row.start_bottom));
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
    side.reference=reference;side.depth_reference='slab_top';
    side.depth_start=side.display_depth_start??side.depth_start??(side.continuous_start?side.resolved_start_bottom??adjoining()?.end_bottom:side.start_bottom)??'';
    side.depth_end=side.display_depth_end??side.depth_end??side.end_bottom??'';
    if(!existing){
      const previous=draft.sides.find(row=>row.reference===draft.last_side_reference)||adjoining()||draft.sides[draft.sides.length-1];
      if(previous){side.width=previous.width??'';side.thickness=previous.thickness??'';}
      const points=endpoints(reference);side.depth_start=pointDefault(points[0]);side.depth_end=pointDefault(points[1]);
    }
    if(source){side.source_geometry_id=source.id;side.source_geometry_revision=source.revision;}
    if(existing)side.length=existing.horizontal_length??existing.length??existing.original_horizontal_length??'';
    else if(source){const segment=sourceSegment(source,reference),factor={mm:1,cm:10,m:1000}[unit.value];side.length=factor&&segment?.length_mm!=null&&segment.length_mm!==''?String(Number(segment.length_mm)/factor):'';}
    renderSide();
  }
  function parseRun(raw){
    const text=String(raw||'').trim().toUpperCase(),points=/[\s,;:/-]/.test(text)?text.split(/[\s,;:/-]+/):[...text];
    return points.length>=2&&points.length<=50&&new Set(points).size===points.length&&points.every(point=>/^[A-Z][A-Z0-9]{0,7}$/.test(point))?points:[];
  }
  function conflictCapture(host,point,known,state){
    const section=document.createElement('div');section.className='rounded border border-blue-200 bg-blue-50 p-3';
    const values=document.createElement('p');values.className='text-sm';values.textContent=point+' existing depths: '+(known.observations.length?known.observations.join(' / ')+' mm':'unavailable / invalid')+'.';section.append(values);
    let confirmation;
    const correct=input('Correct Depth ('+unit.value+' below slab top)',state.depth,value=>{state.depth=value;state.confirmed=false;confirmation.field.checked=false;},{required:true});
    confirmation=input('Confirm correct depth for '+point,state.confirmed,value=>state.confirmed=value,{checkbox:true,required:true});section.append(correct.wrap,confirmation.wrap);host.append(section);
  }
  function nextGroupReference(kind){
    const name=kind==='footing'?'columns':'piles',prefix=kind==='footing'?'FT':'PL';
    const used=records.flatMap(row=>[...(row.data.foundation_capture[name]||[]),...(row.data.foundation_capture['retired_'+name]||[])]).map(row=>String(row.reference||'').trim().toUpperCase());
    let next=used.reduce((max,ref)=>{if(!new RegExp('^'+prefix+'[0-9]+$').test(ref))return max;const value=BigInt(ref.slice(prefix.length));return value>max?value:max;},0n)+1n;
    while(used.includes(prefix+String(next).padStart(2,'0')))next++;
    return prefix+String(next).padStart(2,'0');
  }
  function knownRunLength(a,b){
    let candidates=footprints.flatMap(source=>source.data.footprint.segments.filter(segment=>edgeKey(segment.reference,source.data.footprint.labels)===edgeKey(a+'-'+b)).map(segment=>segment.length_mm));
    if(!candidates.length&&layoutSource){
      const matching=layoutSource.segments.filter(row=>edgeKey(row.a+'-'+row.b)===edgeKey(a+'-'+b));
      candidates=matching.map(row=>layoutSource.distances[[row.a,row.b].sort().join('|')]?.length_mm);
    }
    if(candidates.length!==1||!['mm','cm','m'].includes(toUnit))return '';
    const parsed=reportDecimal(candidates[0]);if(!parsed)return '';
    const scale=parsed.scale+({mm:0,cm:1,m:3}[toUnit]),digits=String(parsed.n).padStart(scale+1,'0');
    return scale?(digits.slice(0,-scale)+'.'+digits.slice(-scale)).replace(/\.?0+$/,''):digits;
  }
  function nextFoundationRun(){
    const captured=new Set(records.flatMap(record=>(record.data.foundation_capture.sides||[]).map(row=>edgeKey(row.start_point&&row.end_point?row.start_point+'-'+row.end_point:row.reference,record.data.foundation_capture.footprint||''))));
    for(const source of footprints)for(const segment of source.data.footprint.segments){
      const pair=parsedPoints(segment.reference,source.data.footprint.labels);
      if(pair.length&&!captured.has(edgeKey(pair.join('-'))))return pair.join(',');
    }
    for(const segment of layoutSource?.segments||[])if(!captured.has(edgeKey(segment.a+'-'+segment.b)))return segment.a+','+segment.b;
    return '';
  }
  function inCaptureUnit(raw,fromUnit,toUnit=unit.value){
    if(!['mm','cm','m'].includes(toUnit)||!['mm','cm','m'].includes(fromUnit))return '';
    const parsed=reportDecimal(raw);if(!parsed)return '';
    let scale=parsed.scale+({mm:0,cm:1,m:3}[toUnit])-({mm:0,cm:1,m:3}[fromUnit]),n=parsed.n;
    if(scale<0){n*=10n**BigInt(-scale);scale=0;}
    const digits=String(n).padStart(scale+1,'0');
    return scale?(digits.slice(0,-scale)+'.'+digits.slice(-scale)).replace(/\.?0+$/,''):digits;
  }
  function existingRun(a,b){
    const matches=records.flatMap(record=>(record.data.foundation_capture.sides||[]).filter(row=>edgeKey(row.start_point&&row.end_point?row.start_point+'-'+row.end_point:row.reference,record.data.foundation_capture.footprint||'')===edgeKey(a+'-'+b)).map(row=>({record,row})));
    if(editingReference&&run?.mapEndpoints&&!run.perimeter&&parseRun(run.reference).length===2&&edgeKey(parseRun(run.reference).join('-'))===edgeKey(a+'-'+b)){
      const record=records.find(record=>String(record.id)===form.elements.geometry_id.value),row=record?.data.foundation_capture.sides.find(row=>row.reference===editingReference);
      if(row&&!matches.some(item=>item.row.id===row.id&&item.record.id===record.id))matches.push({record,row});
    }
    return matches;
  }
  function perimeterRows(){
    if(!unit.value)return [];
    if(run.perimeter_rows)return run.perimeter_rows;
    run.perimeter_unit=unit.value;
    run.perimeter_rows=(perimeterSource.rows||[]).map(row=>{
      const matching=existingRun(row.point,row.next_point),old=matching.length===1?matching[0]:null;
      return {a:row.point,b:row.next_point,existing:Boolean(old),duplicate:matching.length>1,
        length:old?inCaptureUnit(old.row.horizontal_length??old.row.length??old.row.original_horizontal_length,old.record.data.foundation_capture.unit):inCaptureUnit(row.length_mm,'mm'),
        width:old?inCaptureUnit(old.row.width,old.record.data.foundation_capture.unit):'',
        thickness:old?inCaptureUnit(old.row.thickness,old.record.data.foundation_capture.unit):'',section_confirmed:false,length_edited:false};
    });
    return run.perimeter_rows;
  }
  function runTable(host,headers,rows){
    const table=document.createElement('table'),head=document.createElement('thead'),line=document.createElement('tr');headers.forEach(label=>{const th=document.createElement('th');th.textContent=label;line.append(th);});head.append(line);table.append(head);
    const body=document.createElement('tbody');rows.forEach(values=>{const tr=document.createElement('tr');values.forEach(value=>{const td=document.createElement('td');if(value instanceof Node)td.append(value);else td.textContent=value??'';tr.append(td);});body.append(tr);});table.append(body);host.append(table);
  }
  function sameMeasurement(a,b){
    const x=reportDecimal(a),y=reportDecimal(b);if(!x||!y)return String(a)===String(b);
    const scale=Math.max(x.scale,y.scale);return x.n*10n**BigInt(scale-x.scale)===y.n*10n**BigInt(scale-y.scale);
  }
  function selectedRunRows(){
    if(!unit.value)return [];
    if(run.perimeter)return perimeterRows();
    run.manual_rows??={};
    const points=parseRun(run.reference);
    return points.slice(0,-1).map((a,index)=>{
      const b=points[index+1],key=a+'-'+b,matching=existingRun(a,b),old=matching.length===1?matching[0]:null;
      return run.manual_rows[key]??= {a,b,
        length:old?inCaptureUnit(old.row.horizontal_length??old.row.length??old.row.original_horizontal_length,old.record.data.foundation_capture.unit):knownRunLength(a,b),
        width:old?inCaptureUnit(old.row.width,old.record.data.foundation_capture.unit):run.width,
        thickness:old?inCaptureUnit(old.row.thickness,old.record.data.foundation_capture.unit):run.thickness};
    });
  }
  function renderRun(){
    const host=$('foundation-sides');host.replaceChildren();$('foundation-save').textContent='Save';
    const choice=selection('Run Selection',run.perimeter?'perimeter':'manual',[['manual','Additional Foundation Run'],['perimeter','Complete Perimeter']],value=>{run.perimeter=value==='perimeter';renderRun();});
    choice.field.options[1].disabled=Boolean(perimeterSource.error)||!perimeterSource.rows.length;host.append(choice.wrap);
    if(!run.perimeter){
      const reference=input(run.mapEndpoints?'Existing segment endpoints (two points)':'Run reference',run.reference,value=>run.reference=value,{text:true,required:true});
      reference.field.readOnly=Boolean(editingReference)&&!run.mapEndpoints;reference.field.placeholder='Enter footprint point references';
      reference.field.addEventListener('change',()=>{run.reference=run.reference.toUpperCase();renderRun();});host.append(reference.wrap);
    }
    const rows=selectedRunRows(),points=[...new Set(rows.flatMap(row=>[row.a,row.b]))];
    if(points.some(ref=>sharedPoints.find(point=>point.reference===ref)?.conflict)){
      const note=document.createElement('p');note.textContent='Resolve conflicting saved depths in Foundation Depths before saving this run.';host.append(note);
    }
    const depthControls=new Map();
    function depthCell(ref){
      const known=sharedPoints.find(point=>point.reference===ref);
      const value=known?.conflict?'Conflict':known?known.depths?.mm??inCaptureUnit(known.depth,unit.value,'mm'):inCaptureUnit(run.depths[ref]??'',unit.value,'mm');
      const control=input(ref+' depth (mm)',value,raw=>{run.depths[ref]=inCaptureUnit(raw,'mm');for(const field of depthControls.get(ref)||[])field.value=raw;},{text:Boolean(known?.conflict),required:!known});
      if(known){const text=document.createElement('span');text.textContent=String(value)+' mm';return text;}
      const fields=depthControls.get(ref)||[];fields.push(control.field);depthControls.set(ref,fields);return control.wrap;
    }
    runTable(host,['Segment','Length (mm)','Width (mm)','Thickness (mm)','Start Depth','End Depth'],rows.map((row,index)=>{
      const matching=existingRun(row.a,row.b),old=matching.length===1?matching[0]:null;
      const length=input(row.a+'-'+row.b+' length',inCaptureUnit(row.length,unit.value,'mm'),raw=>{row.length=inCaptureUnit(raw,'mm');row.length_edited=true;},{required:true});
      length.field.readOnly=Boolean(old);
      const savedLength=Boolean(old)||(!row.length_edited&&Boolean(knownRunLength(row.a,row.b)));
      const lengthText=document.createElement('span');lengthText.textContent=inCaptureUnit(row.length,unit.value,'mm')+' mm';
      const width=input(row.a+'-'+row.b+' width',inCaptureUnit(row.width,unit.value,'mm'),raw=>row.width=inCaptureUnit(raw,'mm'),{required:true});
      const thickness=input(row.a+'-'+row.b+' thickness',inCaptureUnit(row.thickness,unit.value,'mm'),raw=>row.thickness=inCaptureUnit(raw,'mm'),{required:true});
      return [row.a+'-'+row.b+(run.perimeter&&index===rows.length-1?' (Closing)':''),savedLength?lengthText:length.wrap,width.wrap,thickness.wrap,depthCell(row.a),depthCell(row.b)];
    }));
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
    grid.append(input('Depth below slab top at Start Point',side.depth_start,value=>{overridden.add('depth_start');side.depth_start=value;renderEstimate();},{required:true}).wrap,input('Depth below slab top at End Point',side.depth_end,value=>{overridden.add('depth_end');side.depth_end=value;renderEstimate();},{required:true}).wrap);
    section.append(grid);const estimate=document.createElement('div');estimate.id='foundation-concrete-preview';estimate.className='mt-3 rounded border border-blue-200 bg-white p-3';section.append(estimate);host.append(section);renderEstimate();
  }
  function groupQuantities(){
    const read=value=>value===''||value==null?null:Number(value),count=read(group.count),scale={mm:1000,cm:100,m:1}[unit.value];
    const valid=values=>values.every(value=>value!==null&&Number.isFinite(value)&&value>0);
    if(captureKind==='pile'){
      const diameter=read(group.diameter),depth=read(group.depth);
      return {drilling:scale&&valid([count,depth])?count*depth/scale:null,concrete:scale&&valid([count,diameter,depth])?count*Math.PI*diameter*diameter*depth/(4*scale**3):null};
    }
    const footingCount=read(group.footing_count??group.count),length=read(group.length),width=read(group.width),thickness=read(group.thickness),slab=read($('foundation-slab-thickness').value),depth=read(group.depth);
    let height=group.column_height_mode==='manual'?read(group.column_height):depth!==null&&slab!==null&&thickness!==null?depth-slab-thickness:null;
    if(height!==null&&height<0)height=null;
    const a=read(group.column_length),b=read(group.column_width);
    return {height,footing:footingCount===0?0:scale&&valid([footingCount,length,width,thickness])?footingCount*length*width*thickness/scale**3:null,column:scale&&valid([count,a,b])&&height!==null&&height>=0?count*a*b*height/scale**3:null};
  }
  function groupPreview(){
    const host=$('foundation-group-preview');if(!host||!group)return;
    const quantities=groupQuantities(),rows=captureKind==='pile'?[['Total drilling length (m)',quantities.drilling],['Nominal concrete volume (m3)',quantities.concrete]]:[['Footing concrete (m3)',quantities.footing],['Column concrete to slab underside (m3)',quantities.column]];
    host.replaceChildren();rows.forEach(([label,value])=>{const line=document.createElement('p');line.textContent=label+': '+(value==null?'Measurement Required':value.toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2}));host.append(line);});
    const height=$('foundation-column-height');if(height&&group.column_height_mode!=='manual')height.textContent=quantities.height==null?'Measurement Required':String(quantities.height)+' '+unit.value;
  }
  function footingGroups(){return records.flatMap(record=>(record.data.foundation_capture.columns||[]).map(group=>({record,group})));}
  function renderGroup(){
    const host=$('foundation-group');host.replaceChildren();const grid=document.createElement('div');grid.className='foundation-fields';
    if(captureKind==='footing'){
      const groups=footingGroups(),choices=groups.map(({record,group})=>[record.id+':'+group.id,group.reference+' / '+group.count+' columns']);
      choices.push(['new','New Footing / Column Group']);
      host.append(selection('Footing Group',editingGroupId?form.elements.geometry_id.value+':'+editingGroupId:'new',choices,key=>{
        const chosen=groups.find(({record,group})=>record.id+':'+group.id===key),parent=captureParent;
        open(chosen?.record||records[0]||null,null,false,'footing',chosen?.group.id||null);captureParent=parent;
      }).wrap);
    }
    grid.append(input('Group Reference',group.reference,value=>group.reference=value,{text:true,required:true}).wrap);
    if(captureKind==='pile')grid.append(input('Quantity of identical entries',group.count,value=>{group.count=value;groupPreview();},{integer:true,max:100000,required:true}).wrap,selection('Type',group.kind||'piling',[['piling','Piling'],['auger','Augering']],value=>group.kind=value).wrap);
    else{
      const quantity=input('Column Quantity',group.count,value=>{group.count=value;if(!editingGroupId&&!group.footing_quantity_edited)group.footing_count=value;groupPreview();},{integer:true,max:100000,required:true});
      quantity.field.readOnly=Boolean(editingGroupId);grid.append(quantity.wrap);
      grid.append(input('Footing Quantity (adjust for shared / pile-supported columns)',group.footing_count??group.count,value=>{group.footing_count=value;group.footing_quantity_edited=true;groupPreview();},{integer:true,max:100000,required:true}).wrap);
    }
    const names=captureKind==='pile'?[['diameter','Diameter'],['depth','Depth']]:[['length','Footing Length'],['width','Footing Width'],['thickness','Footing Thickness'],['column_length','Column Length'],['column_width','Column Width']];
    names.forEach(([key,label])=>grid.append(input(label,group[key],value=>{group[key]=value;groupPreview();}).wrap));
    if(captureKind==='footing'){
      const choices=[['','Independent footing depth'],...sharedPoints.map(point=>[point.reference,point.reference+(point.conflict?' (resolve depth conflict)':'')])];
      grid.append(selection('Foundation Depth Source',group.shared_depth_reference||'',choices,ref=>{group.shared_depth_reference=ref;renderGroup();}).wrap);
      const known=sharedPoints.find(point=>point.reference===group.shared_depth_reference);
      if(known){
        const note=document.createElement('p');note.textContent=known.conflict?'Resolve this depth in Foundation Depths.':known.reference+': '+known.depths[unit.value]+' '+unit.value+' (Foundation Depths)';grid.append(note);
        if(!known.conflict)group.depth=known.depths[unit.value];
      }else grid.append(input('Independent footing depth below slab top',group.depth,value=>{group.depth=value;groupPreview();}).wrap);
      grid.append(selection('Column Height',group.column_height_mode||'derived',[['derived','Calculate to slab underside'],['manual','Manual override']],mode=>{group.column_height_mode=mode;renderGroup();}).wrap);
      if(group.column_height_mode==='manual')grid.append(input('Column Height to slab underside',group.column_height,value=>{group.column_height=value;groupPreview();}).wrap);
      else{const height=document.createElement('p');height.id='foundation-column-height';grid.append(height);}
    }
    host.append(grid);const preview=document.createElement('div');preview.id='foundation-group-preview';preview.className='mt-3 rounded border border-blue-200 bg-white p-3 text-sm';host.append(preview);groupPreview();
  }
  function renderSteel(){
    const host=$('foundation-steel');host.replaceChildren();draft.reinforcement=draft.reinforcement||{};
    steelScopes.filter(([key])=>key!=='slab').forEach(([key,label])=>{
      const spec=draft.reinforcement[key]=draft.reinforcement[key]||{};
      const allowance=spec.kg_per_m3==null||spec.kg_per_m3===''?(key==='strip'?'120':'80'):spec.kg_per_m3;
      const control=input(label+' estimating allowance (kg/m3)',spec.mode==='bars'?'':allowance,value=>{draft.allowance_edits[key]=value;});
      host.append(control.wrap);
      if(spec.mode==='bars'){const note=document.createElement('p');note.className='text-xs';note.textContent=label+': saved bar specifications retained unless an allowance is entered.';host.append(note);}
    });
  }
  function renderReportInputs(){
    const host=$('foundation-report-inputs');host.replaceChildren();const settings=draft.report_inputs=draft.report_inputs||{};
    host.append(input('BRC mesh reference',settings.mesh_reference||'Ref. 193',value=>settings.mesh_reference=value,{text:true}).wrap,input('Mesh overlap allowance (%)',settings.mesh_overlap_percent??'10',value=>settings.mesh_overlap_percent=value).wrap);
  }
  unit.addEventListener('change',()=>{
    if(captureKind==='run'&&run){const previous=run.table_unit;for(const row of [...(run.perimeter_rows||[]),...Object.values(run.manual_rows||{})])for(const key of ['length','width','thickness'])if(previous&&row[key]!=='')row[key]=inCaptureUnit(row[key],previous);if(previous)for(const ref of Object.keys(run.depths))run.depths[ref]=inCaptureUnit(run.depths[ref],previous);run.table_unit=unit.value;run.perimeter_unit=unit.value;renderRun();return;}
    if(captureKind==='footing'){renderGroup();return;}
    if(captureKind!=='side'){groupPreview();return;}
    if(source&&!overridden.has('length')){const segment=sourceSegment(source,side.reference),scale={mm:1,cm:10,m:1000}[unit.value];side.length=scale&&segment?.length_mm!=null&&segment.length_mm!==''?String(Number(segment.length_mm)/scale):'';renderSide();}else renderEstimate();
  });
  Object.values(fields).forEach(id=>$(id).addEventListener('input',()=>{if(group)groupPreview();}));
  function open(record,reference=null,add=false,kind='side',groupId=null){
    if(reportSaved){window.location.reload();return;}
    captureParent=activeWorkspace==='register'?'register':activeWorkspace==='points'?'points':activeWorkspace==='groups'?'groups':'menu';
    reportRequest++;captureKind=kind;group=null;editingGroupId=null;
    draft=clone(record?.data.foundation_capture||{unit:'',footprint:'',ffl:'',slab_top:'0',slab_thickness:'',sides:[],columns:[],piles:[]});
    draft.allowance_edits={};$('foundation-save').textContent='Save';
    form.elements.geometry_id.value=record?.id||'';form.elements.revision.value=record?.revision||'';
    unit.value=draft.unit;unit.disabled=Boolean(record);source=null;
    Object.entries(fields).forEach(([key,id])=>$(id).value=draft[key]??'');
    $('foundation-common-fields').hidden=kind!=='common'&&Boolean(record);
    $('foundation-common-settings').hidden=kind!=='common';$('foundation-sides').replaceChildren();$('foundation-group').replaceChildren();
    $('foundation-steel').replaceChildren();
    if(kind==='side'){
      captureKind='run';const existing=!add?draft.sides.find(row=>row.reference===reference):null;editingReference=existing?.reference||null;
      const points=existing?(existing.start_point&&existing.end_point?[existing.start_point,existing.end_point]:parsedPoints(existing.reference,draft.footprint||'')):[];points.forEach((point,index)=>points[index]=point.toUpperCase());
      run={reference:existing?points.join(','):nextFoundationRun(),mapEndpoints:Boolean(existing)&&points.length!==2,width:existing?.width??draft.sides.at(-1)?.width??'',thickness:existing?.thickness??draft.sides.at(-1)?.thickness??'',lengths:{},length_edits:[],width_edited:false,thickness_edited:false,section_confirmed:false,perimeter:!existing&&!perimeterSource.error&&Boolean(perimeterSource.rows.length),perimeter_rows:null,depths:{},corrections:{},legacy_length:existing?.horizontal_length??existing?.length??existing?.original_horizontal_length};
      if(existing&&points.length===2)run.lengths[points.join('-')]=existing.horizontal_length??existing.length??existing.original_horizontal_length??'';
      run.table_unit=unit.value;renderRun();
    }else if(kind==='point'){
      captureKind='point';pointEdit=reference;const known=sharedPoints.find(row=>row.reference===reference);
      if(known?.conflict){draft.point_correction={depth:'',confirmed:false};conflictCapture($('foundation-group'),reference,known,draft.point_correction);}
      else{const control=input(reference+' depth below slab top',known?.depth??'',value=>draft.point_depth=value,{required:true});draft.point_depth=control.field.value;$('foundation-group').append(control.wrap);}
    }else if(kind==='footing'||kind==='pile'){
      const list=kind==='footing'?draft.columns:draft.piles,existing=list.find(row=>row.id===groupId);
      group=clone(existing||{id:crypto.randomUUID(),reference:nextGroupReference(kind),count:1,kind:'piling',column_height_mode:'derived'});editingGroupId=existing?.id||null;
      if(kind==='footing'){group.depth=existing?.display_slab_depth??(existing?'':group.depth??'');group.depth_reference='slab_top';}
      if(existing&&!group.column_height_mode)group.column_height_mode=![undefined,null,''].includes(group.column_height)?'manual':'derived';
      renderGroup();
    }else{
      $('foundation-floor-area').value=draft.floor_area_m2??'';$('foundation-brickwork-width').value=draft.brickwork_thickness??'';renderSteel();renderReportInputs();
    }
    showWorkspace('capture',({side:'Add Foundation Run',footing:'Add Column Footings',pile:'Add Pile',point:'Foundation Depth '+reference,common:'Common Information'})[kind]);error.hidden=true;uncertain=false;$('foundation-save').disabled=false;
    (kind==='side'?$('foundation-sides').querySelector('input,select'):kind==='common'?(record?$('foundation-slab-thickness'):unit):$('foundation-group').querySelector('input')||unit).focus();
  }
  document.querySelectorAll('[data-foundation-point]').forEach(button=>button.addEventListener('click',()=>{if(!busy)open(records[0]||null,button.dataset.foundationPoint,false,'point');}));
  $('foundation-add').addEventListener('click',()=>{if(!busy)open(records[0]||null,null,true,'side');});
  $('foundation-add-footing').addEventListener('click',()=>{if(busy)return;const existing=footingGroups()[0];open(existing?.record||records[0]||null,null,false,'footing',existing?.group.id||null);});
  $('foundation-add-pile').addEventListener('click',()=>{if(!busy)open(records[0]||null,null,true,'pile');});
  document.querySelectorAll('[data-foundation-edit]').forEach(button=>button.addEventListener('click',()=>open(records.find(row=>String(row.id)===button.dataset.foundationEdit),button.dataset.foundationSide||null)));
  document.querySelectorAll('[data-foundation-common-edit]').forEach(button=>button.addEventListener('click',()=>open(records.find(row=>String(row.id)===button.dataset.foundationCommonEdit)||null,null,false,'common')));
  document.querySelectorAll('[data-foundation-group-edit]').forEach(button=>button.addEventListener('click',()=>open(records.find(row=>String(row.id)===button.dataset.foundationGroupRecord),null,false,button.dataset.foundationGroupKind,button.dataset.foundationGroupEdit)));
  registerToggle.addEventListener('click',()=>{if(!busy)showWorkspace('register','Register');});
  $('foundation-groups-toggle').addEventListener('click',()=>{if(!busy)showWorkspace('groups','Column Groups');});
  pointsToggle.addEventListener('click',()=>{if(!busy)showWorkspace('points','Foundation Depths');});
  $('foundation-workspace-close').addEventListener('click',()=>{
    if(window.AITBOQWorkspaceHeader)window.AITBOQWorkspaceHeader.goBack();else backFromWorkspace();
  });
  const levelHeights=JSON.parse($('foundation-height-register').textContent);
  let heightBusy=false,heightUncertain=false;
  function heightRegister(){
    const host=$('foundation-level-heights');host.replaceChildren();
    if(levelHeights.error){const error=document.createElement('p');error.textContent=levelHeights.error;host.append(error);}
    if(levelHeights.number_of_storeys==null){
      const setup=document.createElement('a'),url=new URL(window.location.href);url.searchParams.set('tab','project_setup');for(const key of ['component_id','activity_id','cost_workspace','measurement_node_id'])url.searchParams.delete(key);url.hash='';setup.href=url;setup.textContent='Set Number of Storeys in Project Setup';host.append(setup);
    }
    runTable(host,['Level','Name','Clear Headroom (mm)','Beam Projection (mm)','Slab Thickness (mm)','Floor-to-floor (mm)','Edit'],levelHeights.rows.map(row=>{
      const edit=document.createElement('button');edit.type='button';edit.textContent='Edit';edit.disabled=levelHeights.number_of_storeys==null||Boolean(levelHeights.error);edit.addEventListener('click',()=>heightEditor(row));
      return ['Level '+row.level_number,row.level_name,row.level_number===0?'Foundation Depths':row.clear_headroom_mm||'-',row.beam_projection_mm||'-',row.slab_thickness_mm||'Measurement Required',row.floor_height_mm||'-',edit];
    }));
    if(levelHeights.number_of_storeys!=null&&!levelHeights.error){const common=document.createElement('button');common.type='button';common.textContent='Common Values';common.className='bg-green-100';common.addEventListener('click',()=>heightEditor(null));host.append(common);}
  }
  function heightEditor(row){
    const host=$('foundation-level-heights');host.replaceChildren();
    const first=levelHeights.rows.find(item=>item.level_number===1),common=!row;
    const draft=clone(row||{floor_height_mm:levelHeights.common_height_mm||first?.floor_height_mm||'',slab_thickness_mm:levelHeights.common_slab_mm||first?.slab_thickness_mm||''});
    const editor=document.createElement('form'),grid=document.createElement('div');editor.className='space-y-3';grid.className='foundation-fields';editor.append(grid);host.append(editor);
    if(row){const name=document.createElement('p');name.textContent='Level '+row.level_number+' / '+row.level_name;grid.append(name);}
    if(row?.level_number===0){const slab=document.createElement('p');slab.textContent='Ground-bearing slab: '+(row.slab_thickness_mm||'Measurement Required')+' mm';grid.append(slab);const depths=document.createElement('button');depths.type='button';depths.textContent='Foundation Depths';depths.addEventListener('click',()=>{document.dispatchEvent(new Event('boq-capture-clean'));const url=new URL(window.location.href);url.searchParams.set('tab','foundation_measurements');url.searchParams.set('measurement_node_id',String(row.measurement_source_node_id||row.node_id));url.searchParams.set('block_id',form.elements.block_id.value);for(const key of ['component_id','activity_id','cost_workspace'])url.searchParams.delete(key);url.hash='measurement-points';window.location.assign(url);});grid.append(depths);}
    else{
      if(common)draft.floor_height_mm='';
      const computed=document.createElement('p');
      function heightTotal(){const values=[draft.clear_headroom_mm,draft.beam_projection_mm,draft.slab_thickness_mm];if(values.every(value=>value!==''&&value!=null)&&values.every(value=>Number.isFinite(Number(String(value).replace(',','.'))))){draft.floor_height_mm=String(values.reduce((sum,value)=>sum+Number(String(value).replace(',','.')),0));}computed.textContent='Floor-to-floor height: '+(draft.floor_height_mm||'Missing measurements')+(draft.floor_height_mm?' mm':'');}
      grid.append(input('Clear headroom (mm)',draft.clear_headroom_mm||'',value=>{draft.clear_headroom_mm=value;heightTotal();}).wrap,
        input('Beam projection below slab (mm)',draft.beam_projection_mm??'',value=>{draft.beam_projection_mm=value;heightTotal();}).wrap,
        input('Slab thickness (mm)',draft.slab_thickness_mm,value=>{draft.slab_thickness_mm=value;heightTotal();},{required:!common}).wrap,computed);heightTotal();

    }
    const status=document.createElement('p');status.setAttribute('role','alert');editor.append(status);
    const save=document.createElement('button');save.textContent=common?'Apply Common Values':'Save';save.className='rounded bg-slate-800 text-white px-4 py-2';
    const cancel=document.createElement('button');cancel.type='button';cancel.textContent='Cancel';cancel.addEventListener('click',()=>{if(!heightBusy){if(heightUncertain){window.location.reload();return;}document.dispatchEvent(new Event('boq-capture-clean'));heightRegister();}});if(row?.level_number!==0)editor.append(save);editor.append(cancel);
    editor.addEventListener('input',()=>document.dispatchEvent(new Event('boq-capture-dirty')));
    editor.addEventListener('submit',async event=>{
      event.preventDefault();if(heightBusy||heightUncertain)return;
      const changes=[];
      const targets=common?levelHeights.rows.filter(item=>item.level_number>0):[row];
      for(const target of targets){

        if(target.level_number===0)continue;
        for(const [key,label,override] of [['floor_height_mm','height','height_override'],['slab_thickness_mm','slab thickness','slab_override'],['clear_headroom_mm','clear headroom','height_override'],['beam_projection_mm','beam projection','height_override']]){
          if(common&&(target[override]||!draft[key]))continue;
          if(target[key]&&!sameMeasurement(target[key],draft[key]))changes.push('Level '+target.level_number+' '+label+': '+target[key]+' to '+draft[key]+' mm');
        }
        if(target.recovery_conflict)changes.push('Level '+target.level_number+': resolve saved measurement differences with the entered values.');
      }
      if(changes.length&&!window.confirm('Change existing measurements?\n\n'+changes.join('\n')))return;
      const payload=new FormData();payload.set('csrf_token',form.elements.csrf_token.value);payload.set('block_id',form.elements.block_id.value);payload.set('capture_data',JSON.stringify({mode:common?'common':'individual',node_id:row?.node_id,level_name:draft.level_name,floor_height_mm:draft.floor_height_mm,clear_headroom_mm:draft.clear_headroom_mm,beam_projection_mm:draft.beam_projection_mm,slab_thickness_mm:draft.slab_thickness_mm,versions:levelHeights.versions,node_signature:levelHeights.node_signature,confirmed:Boolean(changes.length)}));
      heightBusy=true;busy=true;save.disabled=true;cancel.disabled=true;
      try{
        const response=await fetch($('foundation-heights-toggle').dataset.saveUrl,{method:'POST',credentials:'same-origin',body:payload,headers:{Accept:'application/json'}});
        if(response.ok&&!response.redirected&&response.headers.get('content-type')?.includes('application/json')){const result=await response.json();if(result.saved){document.dispatchEvent(new Event('boq-capture-clean'));const url=new URL(window.location.href);url.hash='measurement-heights';window.location.assign(url);window.location.reload();return;}}
        if(response.redirected||response.ok||response.status>=500){heightUncertain=true;throw new Error('Save could not be confirmed. Reload Level Heights before trying again.');}
        const result=await response.json();throw new Error(result.error||'Unable to save Level Heights.');
      }catch(failure){if(failure instanceof TypeError)heightUncertain=true;status.textContent=heightUncertain?'Save could not be confirmed. Reload Level Heights before trying again.':failure.message;}
      finally{heightBusy=false;busy=false;save.disabled=heightUncertain;cancel.disabled=false;}
    });
  }
  $('foundation-heights-toggle').addEventListener('click',()=>{if(!busy){heightRegister();showWorkspace('heights','Level Heights');}});
  let removing=false,removalUncertain=false;
  document.querySelectorAll('[data-foundation-remove-side],[data-foundation-remove-kind]').forEach(button=>button.addEventListener('click',async()=>{
    if(removing)return;
    const record=records.find(row=>String(row.id)===button.dataset.foundationRemoveRecord);if(!record)return;
    const payload=new FormData();for(const name of ['csrf_token','node_id','block_id'])payload.set(name,form.elements[name].value);
    payload.set('geometry_id',String(record.id));payload.set('revision',String(record.revision));payload.set('remove_kind',button.dataset.foundationRemoveKind||'side');if(button.dataset.foundationRemoveSide)payload.set('remove_side',button.dataset.foundationRemoveSide);if(button.dataset.foundationRemoveId)payload.set('remove_id',button.dataset.foundationRemoveId);
    removing=true;button.disabled=true;const message=$('foundation-register-error');message.hidden=true;
    let confirmed=false,unknown=false;
    try{
      const response=await fetch(form.action,{method:'POST',credentials:'same-origin',body:payload,headers:{Accept:'application/json'}});
      if(response.ok&&!response.redirected&&response.headers.get('content-type')?.includes('application/json')){const result=await response.json();if(result.saved&&result.redirect){confirmed=true;window.location.assign(result.redirect);return;}}
      if(response.ok||response.redirected||response.status>=500){unknown=true;throw new Error('Removal could not be confirmed. Reload Measurement before trying again.');}
      const body=new DOMParser().parseFromString(await response.text(),'text/html');throw new Error(body.querySelector('p')?.textContent?.trim()||'The side could not be removed. Reload the register.');
    }catch(failure){if(failure instanceof TypeError)unknown=true;message.textContent=unknown?'Removal could not be confirmed. Reload Measurement before trying again.':failure.message;message.hidden=false;}
    finally{removalUncertain=unknown;removing=confirmed||unknown;button.disabled=removing;}
  }));
  $('foundation-cancel').addEventListener('click',()=>{if(busy)return;document.dispatchEvent(new Event('boq-capture-clean'));if(uncertain){window.location.reload();return;}restoreWorkspace(captureKind==='run'?'menu':captureParent);if(captureKind==='run'||captureParent==='menu')$('foundation-add').focus();});
  form.addEventListener('submit',async event=>{
    event.preventDefault();if(busy||uncertain)return;
    draft.unit=unit.value;Object.entries(fields).forEach(([key,id])=>draft[key]=$(id).value);
    let body={...draft,capture_kind:captureKind};
    if(captureKind==='run'){
      const points=run.perimeter?[...new Set(perimeterRows().flatMap(row=>[row.a,row.b]))]:parseRun(run.reference);
      if(!points.length){fail('Select Complete Perimeter or enter a genuinely new run.');return;}
      const rows=selectedRunRows().map(row=>({...row,section_confirmed:false}));
      if(rows.some(row=>existingRun(row.a,row.b).length>1)){fail('Duplicate saved segments require review in Register. No segments were changed.');return;}
      const updating=rows.some(row=>existingRun(row.a,row.b).length===1),changes=[];
      for(const row of rows){
        const old=existingRun(row.a,row.b)[0];if(!old)continue;
        for(const key of ['width','thickness']){
          const before=inCaptureUnit(old.row[key],old.record.data.foundation_capture.unit,'mm'),after=inCaptureUnit(row[key],unit.value,'mm');
          if(!sameMeasurement(before,after))changes.push(row.a+'-'+row.b+' '+key+': '+before+' to '+after+' mm');
        }
      }
      if(points.some(point=>sharedPoints.find(row=>row.reference===point)?.conflict)){fail('Resolve saved depth conflicts in Foundation Depths before saving.');return;}
      if(changes.length&&!window.confirm('Save these changes to existing foundation dimensions?\n\n'+changes.join('\n')))return;
      if(changes.length)rows.forEach(row=>row.section_confirmed=true);
      const corrections={};
      Object.assign(body,{structural_source:layoutSource?{id:layoutSource.id,revision:layoutSource.revision}:undefined,
        complete_perimeter:run.perimeter,update_existing:updating,editing_side:run.perimeter?null:editingReference,run_segments:rows,
        point_corrections:corrections,run_reference:run.reference,point_depths:run.depths,
        network_revisions:records.map(row=>({id:row.id,revision:row.revision})),network_sources:footprints.map(row=>({id:row.id,revision:row.revision}))});
    }else if(captureKind==='point'){
      const known=sharedPoints.find(row=>row.reference===pointEdit);if(known&&!known.conflict&&!sameMeasurement(known.depths[unit.value],draft.point_depth)&&!window.confirm('Change Foundation Depth '+pointEdit+' from '+known.depths[unit.value]+' to '+draft.point_depth+' '+unit.value+'?'))return;
      if(draft.point_correction&&(!draft.point_correction.confirmed||draft.point_correction.depth==='')){fail('Enter and confirm the correct point depth.');return;}
      Object.assign(body,{point:pointEdit,depth:draft.point_correction?.depth??draft.point_depth,depth_confirmed:draft.point_correction?.confirmed===true,network_revisions:records.map(row=>({id:row.id,revision:row.revision}))});
    }else if(captureKind==='common'){
      delete body.reinforcement;
      Object.assign(body,{floor_area_m2:$('foundation-floor-area').value,brickwork_thickness:$('foundation-brickwork-width').value,estimating_allowances:draft.allowance_edits,report_inputs:{mesh_reference:draft.report_inputs?.mesh_reference??'Ref. 193',mesh_overlap_percent:draft.report_inputs?.mesh_overlap_percent??'10'}});
    }else{
      const old=footingGroups().find(({record,group:row})=>String(record.id)===form.elements.geometry_id.value&&row.id===editingGroupId)?.group;
      if(captureKind==='footing'&&group.shared_depth_reference){const known=sharedPoints.find(point=>point.reference===group.shared_depth_reference);if(!known||known.conflict){fail('Resolve the selected Foundation Depth before saving.');return;}group.depth=known.depths[unit.value];}
      const changes=[];
      if(old)for(const key of ['reference','count','footing_count','length','width','thickness','depth','column_length','column_width','column_height_mode','column_height','shared_depth_reference']){
        if(key==='column_height'&&group.column_height_mode!=='manual')continue;
        const before=key==='depth'?old.display_slab_depth:key==='footing_count'?old.footing_count??old.count:key==='column_height_mode'?old.column_height_mode||(old.column_height!==''&&old.column_height!=null?'manual':'derived'):old[key]??'',after=key==='footing_count'?group.footing_count??group.count:group[key]??'';
        if(!sameMeasurement(before,after))changes.push(key.replaceAll('_',' ')+': '+before+' to '+after);
      }
      if(changes.length&&!window.confirm('Change existing footing measurements?\n\n'+changes.join('\n')))return;
      Object.assign(body,{group,editing_group_id:editingGroupId,measurements_confirmed:Boolean(changes.length),network_revisions:records.map(row=>({id:row.id,revision:row.revision}))});
    }
    form.elements.capture_data.value=JSON.stringify(body);
    const payload=new FormData(form);busy=true;$('foundation-save').disabled=true;$('foundation-cancel').disabled=true;error.hidden=true;
    let confirmed=false;
    try{
      const response=await fetch(form.action,{method:'POST',credentials:'same-origin',body:payload,headers:{Accept:'application/json'}});
      if(response.ok&&!response.redirected&&response.headers.get('content-type')?.includes('application/json')){
        const result=await response.json();if(result.saved&&result.redirect){confirmed=true;document.dispatchEvent(new Event('boq-capture-clean'));window.location.assign(result.redirect+(captureKind==='footing'&&captureParent!=='menu'?'#measurement-'+captureParent:''));return;}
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
  function reportTable(host,headers,rows){
    const table=document.createElement('table'),head=document.createElement('thead'),line=document.createElement('tr');
    headers.forEach(text=>{const cell=document.createElement('th');cell.textContent=text;line.append(cell);});head.append(line);table.append(head);
    const body=document.createElement('tbody');rows.forEach(values=>{const row=document.createElement('tr');values.forEach(text=>{const cell=document.createElement('td');cell.textContent=text;row.append(cell);});body.append(row);});table.append(body);host.append(table);
  }
  let reportSaved=false;
  // Exact decimal arithmetic for live totals; quantities are never read from rounded cells.
  function reportDecimal(raw){
    if(String(raw??'').length>1024)return null;
    const match=String(raw??'').trim().match(/^(\d+(?:\.\d*)?|\.\d+)(?:e([+-]?\d+))?$/i);if(!match)return null;
    const parts=match[1].split('.'),exponent=Number(match[2]||0);if(!Number.isSafeInteger(exponent)||Math.abs(exponent)>500)return null;
    let scale=(parts[1]||'').length-exponent,n=BigInt(parts.join(''));if(scale<0){n*=10n**BigInt(-scale);scale=0;}return {n,scale};
  }
  function reportMultiply(a,b){return a&&b?{n:a.n*b.n,scale:a.scale+b.scale}:null;}
  function reportAdd(a,b){const scale=Math.max(a.scale,b.scale);return {n:a.n*10n**BigInt(scale-a.scale)+b.n*10n**BigInt(scale-b.scale),scale};}
  function reportMoney(amount){
    if(!amount)return 'Measurement Required';let cents;
    if(amount.scale<=2)cents=amount.n*10n**BigInt(2-amount.scale);
    else{const divisor=10n**BigInt(amount.scale-2);cents=(amount.n+divisor/2n)/divisor;}
    const digits=String(cents).padStart(3,'0');return digits.slice(0,-2).replace(/\B(?=(\d{3})+(?!\d))/g,',')+'.'+digits.slice(-2);
  }
  function showReport(data){
    showWorkspace('report',data.requirements.length?'Additional Measurements':data.entry_report?'Report '+data.entry_reference:'Generate Report');
    if(data.project_total_display&&$('boq-header-total'))$('boq-header-total').textContent=data.project_total_display;
    const host=$('foundation-report-body');host.replaceChildren();
    const title=document.createElement('p');title.className='font-semibold mb-3';title.textContent=data.block+' / '+data.level;host.append(title);
    const symbol=unit=>unit==='m3'?'m\u00b3':unit==='m2'?'m\u00b2':unit;
    if(data.requirements.length){additionalMeasurements(data,host);return;}
    if(data.entry_report){
      $('foundation-report-close').hidden=false;title.textContent+=' / '+data.entry_reference;
      reportTable(host,['Description','Quantity','Rate (R)','Total (R)'],data.rows.map(row=>[row.description+' ('+symbol(row.unit)+')',row.quantity,row.rate,row.total]));
      const grand=document.createElement('p');grand.className='font-semibold text-right';grand.textContent='Total: R '+data.grand_total;host.append(grand);
      reportTable(host,['Calculation','Quantity'],data.details.map(row=>[row.description+' ('+symbol(row.unit)+')',row.quantity]));
      [...(data.warnings||[]),...data.notes].forEach(text=>{const note=document.createElement('p');note.className='text-xs mt-2';note.textContent=text;host.append(note);});return;
    }
    $('foundation-report-close').hidden=true;
    const panel=document.createElement('form');panel.className='foundation-priced-report';
    const table=document.createElement('table'),head=document.createElement('thead'),header=document.createElement('tr');
    ['Description','Quantity','Rate (R)','Total (R)'].forEach(text=>{const cell=document.createElement('th');cell.textContent=text;header.append(cell);});head.append(header);table.append(head);
    const body=document.createElement('tbody'),lines=[],changes={};
    data.rows.forEach(item=>{
      const row=document.createElement('tr');[item.description+' ('+symbol(item.unit)+')',item.quantity].forEach(text=>{const cell=document.createElement('td');cell.textContent=text;row.append(cell);});
      const rateCell=document.createElement('td'),rate=document.createElement('input'),basis=document.createElement('small');
      rate.type='number';rate.min='0';rate.max='1000000000000';rate.step='any';rate.required=true;rate.setAttribute('aria-label',item.description+' rate');
      rate.value=reportMoney(reportDecimal(item.rate_raw)).replaceAll(',','');basis.textContent=item.rate_basis;basis.className=item.provisional?'text-amber-900':'text-slate-600';rateCell.append(rate,basis);row.append(rateCell);
      const amount=document.createElement('td');amount.textContent=item.total;row.append(amount);body.append(row);
      const line={item,rate,amount,raw:item.rate_raw};lines.push(line);
      rate.addEventListener('focus',()=>{rate.value=line.raw;});
      rate.addEventListener('input',()=>{line.raw=rate.value;changes[item.rate_key]=line.raw;basis.textContent='Contractor override';basis.className='text-slate-600';recalculate();document.dispatchEvent(new Event('boq-capture-dirty'));});
      rate.addEventListener('blur',()=>{const parsed=reportDecimal(line.raw);if(parsed)rate.value=reportMoney(parsed).replaceAll(',','');});
    });table.append(body);panel.append(table);
    const total=document.createElement('p');total.className='font-semibold text-right mt-3';panel.append(total);
    function recalculate(){let sum={n:0n,scale:0},complete=data.rows.length>0;lines.forEach(line=>{const amount=reportMultiply(reportDecimal(line.item.quantity_raw),reportDecimal(line.raw));line.amount.textContent=reportMoney(amount);if(amount)sum=reportAdd(sum,amount);else complete=false;});total.textContent='Grand Total: R '+(complete?reportMoney(sum):'Measurement Required');}
    recalculate();
    const status=document.createElement('p');status.role='status';status.className='text-sm mt-2';panel.append(status);
    const actions=document.createElement('div');actions.className='flex justify-end gap-2 mt-3';const save=document.createElement('button');save.textContent='Save';save.className='rounded bg-slate-800 px-4 py-2 text-white';const close=document.createElement('button');close.type='button';close.textContent='Close';close.className='rounded border border-slate-300 px-4 py-2';close.addEventListener('click',()=>{if(!busy)$('foundation-report-close').click();});actions.append(save,close);panel.append(actions);host.append(panel);
    panel.addEventListener('submit',async event=>{
      event.preventDefault();if(busy)return;
      busy=true;save.disabled=true;close.disabled=true;status.textContent='Saving...';let unknown=false;
      try{
        const response=await fetch($('foundation-generate-report').dataset.url,{method:'POST',credentials:'same-origin',headers:{'Content-Type':'application/json','X-CSRFToken':form.elements.csrf_token.value,Accept:'application/json'},body:JSON.stringify({mode:'rates',rates:changes,records:data.records,sources:data.sources||[]})});
        if(!response.ok||response.redirected||!response.headers.get('content-type')?.includes('application/json')){unknown=response.status>=500||response.redirected;const text=await response.text(),body=new DOMParser().parseFromString(text,'text/html');throw new Error(body.querySelector('p')?.textContent||'Report rates could not be saved.');}
        const result=await response.json();reportSaved=true;document.dispatchEvent(new Event('boq-capture-clean'));showReport(result);const saved=document.createElement('p');saved.role='status';saved.textContent='Report saved successfully';$('foundation-report-body').append(saved);
      }catch(failure){unknown=unknown||failure instanceof TypeError;status.textContent=unknown?'Save could not be confirmed. Close and reopen Measurement before retrying.':failure.message;}
      finally{busy=false;save.disabled=unknown;close.disabled=false;}
    });
    if((data.warnings||[]).length){const warning=document.createElement('p');warning.className='text-amber-900 mt-2';warning.textContent='Measurement Required: complete the missing saved measurements.';host.append(warning);}
    const detail=document.createElement('details');detail.className='mt-4';const summary=document.createElement('summary');summary.textContent='Measurement breakdown';detail.append(summary);
    reportTable(detail,['Description','Quantity'],data.details.map(row=>[row.description+' ('+symbol(row.unit)+')',row.quantity]));host.append(detail);
    data.notes.forEach(text=>{const note=document.createElement('p');note.className='text-xs mt-2';note.textContent=text;host.append(note);});
  }
  function additionalMeasurements(data,host){
    $('foundation-report-close').hidden=false;
    const panel=document.createElement('form');panel.className='rounded border border-blue-200 bg-blue-50 p-4 space-y-3';
    const heading=document.createElement('h4');heading.className='font-semibold';heading.textContent='Additional Measurements';panel.append(heading);
    const message=document.createElement('p');message.textContent='Enter the slab area from the drawing and the foundation brickwork thickness. Saved measurements and contractor overrides are retained.';panel.append(message);
    const grid=document.createElement('div');grid.className='grid grid-cols-1 sm:grid-cols-2 gap-3';const readers={};
    data.requirements.forEach(field=>{
      const label=document.createElement('label');label.textContent=field.label;
      const entry=document.createElement('input');entry.type='number';entry.required=true;entry.step='any';entry.min='0';entry.value=field.value??'';label.append(entry);readers[field.key]=()=>entry.value;
      grid.append(label);
    });panel.append(grid);
    const error=document.createElement('p');error.role='alert';error.className='text-rose-900';panel.append(error);
    const actions=document.createElement('div');actions.className='flex justify-end gap-2';const save=document.createElement('button');save.textContent='Save & Generate Report';save.className='rounded bg-slate-800 px-4 py-2 text-white';
    const cancel=document.createElement('button');cancel.type='button';cancel.textContent='Cancel';cancel.className='rounded border border-slate-300 bg-white px-4 py-2';cancel.addEventListener('click',()=>{if(!busy)$('foundation-report-close').click();});actions.append(save,cancel);panel.append(actions);host.append(panel);
    panel.addEventListener('input',()=>document.dispatchEvent(new Event('boq-capture-dirty')));
    panel.addEventListener('submit',async event=>{
      event.preventDefault();if(busy)return;
      const changes=Object.fromEntries(Object.entries(readers).map(([key,read])=>[key,read()]));
      busy=true;save.disabled=true;cancel.disabled=true;const requestId=reportRequest;let unknown=false;
      try{
        const response=await fetch($('foundation-generate-report').dataset.url,{method:'POST',credentials:'same-origin',headers:{'Content-Type':'application/json','X-CSRFToken':form.elements.csrf_token.value,Accept:'application/json'},body:JSON.stringify({records:data.records,sources:data.sources||[],changes})});
        if(!response.ok||response.redirected||!response.headers.get('content-type')?.includes('application/json')){
          unknown=response.status>=500||response.redirected;
          const text=await response.text(),body=new DOMParser().parseFromString(text,'text/html');throw new Error(body.querySelector('p')?.textContent||'Additional measurements could not be saved.');
        }
        const result=await response.json();reportSaved=true;document.dispatchEvent(new Event('boq-capture-clean'));
        if(requestId===reportRequest)showReport(result);
      }catch(failure){unknown=unknown||failure instanceof TypeError;error.textContent=unknown?'Save could not be confirmed. Reopen Measurement before trying again.':failure.message;}
      finally{busy=false;save.disabled=unknown;cancel.disabled=false;}
    });
    grid.querySelector('input,select')?.focus();
  }
  document.querySelectorAll('[data-foundation-entry]').forEach(button=>button.addEventListener('click',async()=>{
    if(busy)return;reportParent=activeWorkspace;showWorkspace('report');$('foundation-report-close').hidden=false;const requestId=++reportRequest,host=$('foundation-report-body');host.textContent='Retrieving entry report...';
    const url=new URL($('foundation-generate-report').dataset.url,window.location.href);url.searchParams.set('entry_kind',button.dataset.foundationEntry);url.searchParams.set('geometry_id',button.dataset.entryRecord);url.searchParams.set('entry_id',button.dataset.entryId);
    try{const response=await fetch(url,{credentials:'same-origin',headers:{Accept:'application/json'}});if(!response.ok||response.redirected)throw new Error('Entry report unavailable. Reload Measurement.');const result=await response.json();if(requestId===reportRequest)showReport(result);}catch(error){if(requestId===reportRequest)host.textContent=error.message;}
  }));
  $('foundation-generate-report').addEventListener('click',async()=>{
    if(busy)return;reportParent=activeWorkspace;showWorkspace('report');$('foundation-report-close').hidden=false;document.dispatchEvent(new Event('boq-capture-clean'));
    const requestId=++reportRequest,host=$('foundation-report-body');host.textContent='Retrieving saved measurements and material rates...';
    try{const response=await fetch($('foundation-generate-report').dataset.url,{credentials:'same-origin',headers:{Accept:'application/json'}});if(!response.ok||response.redirected||!response.headers.get('content-type')?.includes('application/json'))throw new Error('Report unavailable. Reopen Measurement and check your access.');const result=await response.json();if(requestId===reportRequest)showReport(result);}catch(failure){if(requestId===reportRequest)host.textContent=failure.message;}
  });
  $('foundation-report-close').addEventListener('click',()=>{if(busy)return;reportRequest++;document.dispatchEvent(new Event('boq-capture-clean'));const url=new URL(window.location.href);url.hash=reportParent==='menu'?'':'measurement-'+reportParent;window.history.replaceState(null,'',url);window.location.reload();});

  const returnView=({'#measurement-register':'register','#measurement-points':'points','#measurement-groups':'groups','#measurement-heights':'heights'})[window.location.hash];
  if(returnView){if(returnView==='heights')heightRegister();restoreWorkspace(returnView);const url=new URL(window.location.href);url.hash='';window.history.replaceState(null,'',url);}else showWorkspace('menu');
})();
