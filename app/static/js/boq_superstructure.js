/* Independent footprint / structural measurement networks. No financial integration. */
(()=>{
  const $=id=>document.getElementById(id),form=$('lgf-form');if(!form)return;
  const record=JSON.parse($('lgf-record').textContent),seed=JSON.parse($('lgf-seed').textContent),saved=record?.data.superstructure_capture;
  const clone=value=>JSON.parse(JSON.stringify(value)),fields=$('lgf-fields'),register=$('lgf-register'),error=$('lgf-error');
  let draft=null,mode='common',entry=null,editingId=null,useFoundation='',sourceLevel='',networkRole='floor',parentView='menu',busy=false,uncertain=false;
  const list=raw=>String(raw||'').split(/[\s,;]+/).filter(Boolean).map(ref=>ref.toUpperCase()),edge=(a,b)=>[a,b].sort().join('|');
  function pairs(beam){return beam.pairs||[{a:beam.a,b:beam.b}];}
  function beamLength(data,a,b){
    const links=data.structural_points||{},x=links[a]?.footprint_point,y=links[b]?.footprint_point;
    if(x&&y&&x!==y&&data.distances[edge(x,y)]?.length_mm)return data.distances[edge(x,y)].length_mm;
    return data.structural_distances?.[edge(a,b)]?.length_mm||'';
  }
  function decimal(raw){const match=String(raw??'').match(/^(\d+(?:\.\d*)?|\.\d+)(?:e([+-]?\d+))?$/i);if(!match)return null;const parts=match[1].split('.'),exponent=Number(match[2]||0);if(Math.abs(exponent)>100)return null;let scale=(parts[1]||'').length-exponent,n=BigInt(parts.join(''));if(scale<0){n*=10n**BigInt(-scale);scale=0;}return {n,scale};}
  function underside(data){const a=decimal(data.floor_height_mm),b=decimal(data.slab_thickness_mm);if(!a||!b)return 'Measurement Required';const scale=Math.max(a.scale,b.scale),n=a.n*10n**BigInt(scale-a.scale)-b.n*10n**BigInt(scale-b.scale),sign=n<0n?'-':'',digits=String(n<0n?-n:n).padStart(scale+1,'0');return scale?sign+(digits.slice(0,-scale)+'.'+digits.slice(-scale)).replace(/\.?0+$/,''):sign+digits;}
  function field(label,value,change,options={}){
    const wrap=document.createElement('label'),control=document.createElement('input');wrap.append(document.createTextNode(label));control.type=options.text?'text':'number';control.value=value??'';
    if(!options.text){control.step=options.integer?'1':'any';control.min='0';control.max=options.integer?'500':'1000000000000';}else control.maxLength=options.long?5000:80;
    control.required=Boolean(options.required);control.readOnly=Boolean(options.readonly);control.addEventListener('input',()=>change?.(control.value));wrap.append(control);return {wrap,control};
  }
  function select(label,value,choices,change){const wrap=document.createElement('label'),control=document.createElement('select');wrap.textContent=label;control.required=true;control.append(new Option('Select',''));choices.forEach(([key,text])=>control.append(new Option(text,key)));control.value=value||'';control.addEventListener('change',()=>change(control.value));wrap.append(control);return {wrap,control};}
  function heading(host,text){const title=document.createElement('h4');title.className='font-semibold';title.textContent=text;host.append(title);}
  function button(label,action){const node=document.createElement('button');node.type='button';node.textContent=label;node.addEventListener('click',()=>{if(!busy)action();});return node;}
  function table(host,headers,rows){const t=document.createElement('table'),head=document.createElement('thead'),tr=document.createElement('tr');headers.forEach(text=>{const th=document.createElement('th');th.textContent=text;tr.append(th);});head.append(tr);t.append(head);const body=document.createElement('tbody');rows.forEach(values=>{const row=document.createElement('tr');values.forEach(value=>{const cell=document.createElement('td');if(value instanceof Node)cell.append(value);else cell.textContent=value??'Measurement Required';row.append(cell);});body.append(row);});t.append(body);host.append(t);}
  function actions(group,kind){const host=document.createElement('span');host.append(button('Edit',()=>open(kind,group)),button('Remove',()=>submit({mode:'remove_'+kind,entry_id:group.id})));return host;}
  function drawRegister(){
    register.replaceChildren();$('lgf-column').disabled=!saved;$('lgf-beam').disabled=!saved||!saved.columns.some(group=>group.positions?.length);
    if(!saved){register.textContent='Choose a source layout or start fresh. Foundation alignments carry no costs.';return;}
    if(saved.network_role!=='foundation')table(register,['Floor-to-floor (mm)','Slab thickness (mm)','To slab underside (mm)','Slab area (m2)'],[[saved.floor_height_mm,saved.slab_thickness_mm,underside(saved),saved.slab_area_m2||'Measurement Required']]);
    const points=document.createElement('p');points.className='text-sm';points.textContent='Footprint points: '+Object.keys(saved.points).join(', ');register.append(points);
    heading(register,'Footprint segments');table(register,['From','To','Length (mm)'],saved.segments.map(row=>[row.a,row.b,saved.distances[edge(row.a,row.b)]?.length_mm||'Measurement Required']));
    heading(register,'Grouped Columns');table(register,['Reference','Qty','Length (mm)','Width (mm)','Height (mm)','Column references','Actions'],saved.columns.map(group=>[group.reference,group.quantity,group.length_mm||'Measurement Required',group.width_mm||'Measurement Required',saved.network_role==='foundation'?(group.foundation_column_height_mm||'\u2014'):underside(saved),group.positions?.join(', ')||'Unassigned (optional)',actions(group,'column')]));
    heading(register,'Structural beam runs');table(register,['Connections','Centre-to-centre (mm)','Width (mm)','Depth (mm)','Actions'],saved.beams.map(beam=>[pairs(beam).map(pair=>pair.a+'-'+pair.b).join(', '),pairs(beam).map(pair=>beamLength(saved,pair.a,pair.b)||'Measurement Required').join(', '),beam.width_mm||'\u2014',beam.depth_mm||'\u2014',actions(beam,'beam')]));
    const links=document.createElement('p');links.className='text-sm';links.textContent='Column / footprint links: '+Object.entries(saved.structural_points||{}).filter(([,row])=>row.footprint_point).map(([ref,row])=>ref+' = '+row.footprint_point).join(', ');register.append(links);
  }
  function commonFields(host){
    const grid=document.createElement('div');grid.className='lgf-fields';
    const preview=field('Height to slab underside (mm)',underside(draft),null,{readonly:true,text:true});
    if(networkRole!=='foundation')grid.append(field('Floor-to-floor height (mm)',draft.floor_height_mm,value=>{draft.floor_height_mm=value;preview.control.value=underside(draft);},{required:true}).wrap,field('Suspended slab thickness (mm)',draft.slab_thickness_mm??'170',value=>{draft.slab_thickness_mm=value;preview.control.value=underside(draft);},{required:true}).wrap,preview.wrap,field('Supplied slab area (m2)',draft.slab_area_m2,value=>draft.slab_area_m2=value).wrap);grid.append(field('Footprint point references (comma separated)',Object.keys(draft.points).join(', '),value=>draft.point_input=value,{text:true,long:true}).wrap);host.append(grid);draft.point_input=Object.keys(draft.points).join(', ');
    heading(host,'Footprint segments');const rows=document.createElement('div');host.append(rows);
    function draw(){rows.replaceChildren();draft.segments.forEach((segment,index)=>{
      const line=document.createElement('div');line.className='lgf-fields mt-2';
      line.append(field('From',segment.a,value=>{segment.a=value.toUpperCase();segment.edit_length='';},{text:true,required:true}).wrap,field('To',segment.b,value=>{segment.b=value.toUpperCase();segment.edit_length='';},{text:true,required:true}).wrap);
      const length=field('Horizontal length (mm)',segment.edit_length??draft.distances[edge(segment.a,segment.b)]?.length_mm??'',value=>segment.edit_length=value);line.append(length.wrap);
      line.querySelectorAll('input[type=text]').forEach(control=>control.addEventListener('change',()=>{length.control.value=draft.distances[edge(segment.a,segment.b)]?.length_mm??'';segment.edit_length=length.control.value;}));
      line.append(button('Remove segment',()=>{draft.segments.splice(index,1);draw();}));rows.append(line);
    });}
    draw();host.append(button('Add segment',()=>{draft.segments.push({id:crypto.randomUUID(),a:'',b:'',edit_length:''});draw();}));
  }
  function drawCommon(){
    fields.replaceChildren();heading(fields,'Footprint and vertical measurements');
    const details=document.createElement('div');fields.append(details);
    if(!saved){
      function redraw(){details.replaceChildren();if(useFoundation&&(useFoundation==='no'||sourceLevel))commonFields(details);}
      fields.prepend(select('Network use',networkRole,[['foundation','Foundation layout (alignments only)'],['floor','Floor measurements']],value=>{networkRole=value;redraw();}).wrap);
      const source=select('Copy from Level',sourceLevel,seed.map(option=>[option.id,option.name]),value=>{
        sourceLevel=value;const option=seed.find(option=>option.id===value);draft=option?clone(option.seed):draft;redraw();
      });source.control.required=useFoundation==='yes';
      fields.insertBefore(source.wrap,details);
      fields.prepend(select('Use an existing footprint and structural layout?',useFoundation,[['yes','Yes'],['no','No']],value=>{
        useFoundation=value;source.wrap.hidden=value!=='yes';source.control.required=value==='yes';
        if(value==='no'){sourceLevel='';source.control.value='';const names=['A','B','C','D','E'];draft={points:Object.fromEntries(names.map(ref=>[ref,{}])),segments:names.map((a,index)=>({id:crypto.randomUUID(),a,b:names[(index+1)%names.length]})),distances:{},columns:[],beams:[],structural_points:{},structural_distances:{},slab_area_m2:'',floor_height_mm:'',slab_thickness_mm:'170'};}
        redraw();
      }).wrap);
      source.wrap.hidden=useFoundation!=='yes';
    }else commonFields(details);
  }

  function columnReferences(quantity,current=[]){
    const count=Number(quantity);if(!Number.isInteger(count)||count<1||count>500)return current;
    const used=new Set(draft.columns.filter(group=>group.id!==entry.id).flatMap(group=>group.positions||[]));
    const result=current.slice(0,count);result.forEach(ref=>used.add(ref));
    const numbers=[...used,...current].filter(ref=>/^C[1-9][0-9]*$/.test(ref)).map(ref=>Number(ref.slice(1)));
    let next=Math.max(0,...numbers)+1;
    while(result.length<count){const ref='C'+next++;if(!used.has(ref)){result.push(ref);used.add(ref);}}
    return result;
  }
  function drawColumn(){
    heading(fields,'Grouped columns');const grid=document.createElement('div');grid.className='lgf-fields';
    entry.positions=columnReferences(entry.quantity,entry.positions||[]);
    entry.positions_input=entry.positions.join(', ');
    const references=field('Column References',entry.positions_input,value=>entry.positions_input=value,{text:true,long:true,required:true});
    grid.append(
      field('Group Reference',entry.reference,value=>entry.reference=value,{text:true,required:true}).wrap,
      field('Quantity',entry.quantity,value=>{entry.quantity=value;entry.positions=columnReferences(value,list(entry.positions_input));entry.positions_input=entry.positions.join(', ');references.control.value=entry.positions_input;},{integer:true,required:true}).wrap,
      field('Column Length (mm)',entry.length_mm,value=>entry.length_mm=value,{required:true}).wrap,
      field('Column Width (mm)',entry.width_mm,value=>entry.width_mm=value,{required:true}).wrap,
      references.wrap,
      field('Column Height (mm)',networkRole==='foundation'?(entry.foundation_column_height_mm||'Measurement Required'):underside(draft),null,{readonly:true,text:true}).wrap
    );
    if(entry.source_group_id&&networkRole==='foundation')grid.querySelectorAll('input').forEach((input,index)=>{if([1,2,3].includes(index)){input.readOnly=true;input.required=false;}});
    fields.append(grid);
  }
  function drawBeam(){
    heading(fields,'Continuous / grouped beam runs');
    const note=document.createElement('p');note.className='text-sm';note.textContent='Enter endpoints only (C1-C5); intermediate column spacing is unnecessary. For transverse groups enter C1-C6, C2-C7 with one common centre-to-centre length. Blank length reuses known measurements.';fields.append(note);
    const grid=document.createElement('div');grid.className='lgf-fields';
    const initial=entry.a?pairs(entry).map(pair=>pair.a+'-'+pair.b).join(', '):'';
    entry.pairs_input=initial;
    const lengths=entry.a?[...new Set(pairs(entry).map(pair=>beamLength(draft,pair.a,pair.b)))]:[];const measured=lengths.length===1?lengths[0]:'';entry.length_mm=measured;
    grid.append(field('Column connections',initial,value=>entry.pairs_input=value,{text:true,long:true,required:true}).wrap,field('Common centre-to-centre length (mm; blank = known)',measured,value=>entry.length_mm=value).wrap,field('Beam width (mm)',entry.width_mm,value=>entry.width_mm=value,{required:networkRole!=='foundation'}).wrap,field('Beam depth (mm)',entry.depth_mm,value=>entry.depth_mm=value,{required:networkRole!=='foundation'}).wrap);fields.append(grid);
  }

  function showMenu(){
    form.hidden=true;register.hidden=true;$('lgf-menu').hidden=false;
    window.AITBOQWorkspaceHeader?.set('Footprint');
  }
  function showRegister(){
    form.hidden=true;$('lgf-menu').hidden=true;register.hidden=false;
    window.AITBOQWorkspaceHeader?.set('Register',()=>{if(!busy)showMenu();});
  }
  function backFromCapture(){
    if(busy)return;if(uncertain){window.location.reload();return;}
    document.dispatchEvent(new Event('boq-capture-clean'));
    if(parentView==='register')showRegister();else showMenu();
  }
  function open(kind,group=null){
    if(busy)return;if(uncertain){window.location.reload();return;}
    parentView=register.hidden?'menu':'register';
    mode=kind;editingId=group?.id||null;draft=clone(saved||{points:{},segments:[],distances:{},columns:[],beams:[]});entry=group?clone(group):{id:crypto.randomUUID(),reference:'',quantity:1,length_mm:draft.columns.at(-1)?.length_mm??'',width_mm:draft.columns.at(-1)?.width_mm??'',positions:[]};
    useFoundation=saved?.use_foundation||'';networkRole=saved?.network_role||'floor';sourceLevel='';fields.replaceChildren();error.hidden=true;
    if(kind==='common')drawCommon();else if(kind==='column')drawColumn();else drawBeam();window.AITBOQWorkspaceHeader?.set(({common:'Footprint & Heights',column:'Column References',beam:'Add Beam Run'})[kind],backFromCapture);$('lgf-menu').hidden=true;register.hidden=true;form.hidden=false;fields.querySelector('input,select')?.focus();
  }
  function close(){if(busy)return;if(uncertain){window.location.reload();return;}showMenu();document.dispatchEvent(new Event('boq-capture-clean'));}
  async function submit(payload){
    if(busy||uncertain)return;form.elements.capture_data.value=JSON.stringify(payload);busy=true;error.hidden=true;$('lgf-save').disabled=true;$('lgf-cancel').disabled=true;
    try{
      const response=await fetch(form.action,{method:'POST',credentials:'same-origin',body:new FormData(form),headers:{Accept:'application/json'}});
      if(response.ok&&!response.redirected&&response.headers.get('content-type')?.includes('application/json')){const result=await response.json();if(result.saved&&result.redirect){document.dispatchEvent(new Event('boq-capture-clean'));window.location.assign(result.redirect);return;}}
      uncertain=response.ok||response.redirected||response.status>=500;const body=new DOMParser().parseFromString(await response.text(),'text/html');throw new Error(body.querySelector('p')?.textContent||'Capture could not be saved.');
    }catch(failure){uncertain=uncertain||failure instanceof TypeError;error.textContent=uncertain?'Save could not be confirmed. Close and reopen this workspace before retrying.':failure.message;error.hidden=false;busy=false;$('lgf-save').disabled=uncertain;$('lgf-cancel').disabled=false;}
  }
  form.addEventListener('input',()=>document.dispatchEvent(new Event('boq-capture-dirty')));
  form.addEventListener('submit',event=>{
    event.preventDefault();let payload;
    if(mode==='common')payload={mode,use_foundation:useFoundation,source_level_id:sourceLevel,source_versions:seed.find(option=>option.id===sourceLevel)?.seed.source_versions,network_role:networkRole,points:list(draft.point_input),segments:draft.segments.map(segment=>({...segment,length_mm:segment.edit_length??draft.distances[edge(segment.a,segment.b)]?.length_mm??''})),floor_height_mm:draft.floor_height_mm,slab_thickness_mm:draft.slab_thickness_mm,slab_area_m2:draft.slab_area_m2};
    else {
      if(mode==='column')entry.positions=list(entry.positions_input);
      const connections=mode==='beam'?String(entry.pairs_input||'').split(/[,;]+/).map(text=>{const parts=text.trim().toUpperCase().split(/\s*[-\u2013\u2014]\s*/);return {a:parts.length===2?parts[0]:'',b:parts[1]};}):undefined;
      payload={mode,editing_id:editingId,entry:{...entry,positions:mode==='column'?entry.positions:undefined,pairs:connections}};
    }
    submit(payload);
  });
  $('lgf-common').addEventListener('click',()=>open('common'));$('lgf-column').addEventListener('click',()=>open('column'));$('lgf-beam').addEventListener('click',()=>open('beam'));$('lgf-cancel').addEventListener('click',close);$('lgf-register-toggle').addEventListener('click',()=>{if(!busy)showRegister();});
  $('lgf-workspace-close').addEventListener('click',event=>{if(busy){event.preventDefault();return;}if(window.AITBOQWorkspaceHeader){event.preventDefault();window.AITBOQWorkspaceHeader.goBack();}});
  drawRegister();showMenu();
})();
