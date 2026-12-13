/* LGF Stage 1 capture/register only. No quantity takeoff or financial integration. */
(()=>{
  const $=id=>document.getElementById(id),form=$('lgf-form');if(!form)return;
  const record=JSON.parse($('lgf-record').textContent),seed=JSON.parse($('lgf-seed').textContent),saved=record?.data.superstructure_capture;
  const clone=value=>JSON.parse(JSON.stringify(value)),fields=$('lgf-fields'),register=$('lgf-register'),error=$('lgf-error');
  let draft=null,mode='common',entry=null,editingId=null,useFoundation='',busy=false,uncertain=false;
  const list=raw=>String(raw||'').split(/[\s,;]+/).filter(Boolean).map(ref=>ref.toUpperCase()),edge=(a,b)=>[a,b].sort().join('|');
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
    register.replaceChildren();$('lgf-column').disabled=!saved;$('lgf-beam').disabled=!saved||!saved.columns.some(group=>group.positions.length);
    if(!saved){register.textContent='Choose whether to copy the foundation footprint, then capture the LGF heights.';return;}
    table(register,['Floor-to-floor (mm)','Slab thickness (mm)','To slab underside (mm)','Slab area (m2)'],[[saved.floor_height_mm,saved.slab_thickness_mm,underside(saved),saved.slab_area_m2||'Measurement Required']]);
    const points=document.createElement('p');points.className='text-sm';points.textContent='Points: '+Object.keys(saved.points).join(', ');register.append(points);
    heading(register,'Footprint segments');table(register,['From','To','Length (mm)'],saved.segments.map(row=>[row.a,row.b,saved.distances[edge(row.a,row.b)]?.length_mm||'Measurement Required']));
    heading(register,'Grouped Columns');table(register,['Reference','Qty','Length (mm)','Width (mm)','Height (mm)','Positions','Actions'],saved.columns.map(group=>[group.reference,group.quantity,group.length_mm||'Measurement Required',group.width_mm||'Measurement Required',group.height_override_mm||underside(saved),group.positions.length===Number(group.quantity)?group.positions.join(', '):'Positions required: '+group.positions.join(', '),actions(group,'column')]));
    heading(register,'Beams');table(register,['From','To','Length (mm)','Width (mm)','Depth (mm)','Actions'],saved.beams.map(beam=>[beam.a,beam.b,saved.distances[edge(beam.a,beam.b)]?.length_mm||'Measurement Required',beam.width_mm,beam.depth_mm,actions(beam,'beam')]));
  }
  function commonFields(host){
    const grid=document.createElement('div');grid.className='lgf-fields';
    const preview=field('Height to slab underside (mm)',underside(draft),null,{readonly:true,text:true});
    grid.append(field('Floor-to-floor height (mm)',draft.floor_height_mm,value=>{draft.floor_height_mm=value;preview.control.value=underside(draft);},{required:true}).wrap,field('Suspended slab thickness (mm)',draft.slab_thickness_mm??'170',value=>{draft.slab_thickness_mm=value;preview.control.value=underside(draft);},{required:true}).wrap,preview.wrap,field('Supplied slab area (m2)',draft.slab_area_m2,value=>draft.slab_area_m2=value).wrap,field('Point references (comma separated)',Object.keys(draft.points).join(', '),value=>draft.point_input=value,{text:true,long:true}).wrap);host.append(grid);draft.point_input=Object.keys(draft.points).join(', ');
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
      const choice=select('Use existing foundation footprint?',useFoundation,[['yes','Yes'],['no','No']],value=>{useFoundation=value;details.replaceChildren();draft=value==='yes'?clone(seed):{points:{},segments:[],distances:{},columns:[],beams:[],slab_area_m2:'',floor_height_mm:'',slab_thickness_mm:'170'};if(value)commonFields(details);});fields.prepend(choice.wrap);
    }else commonFields(details);
  }
  function drawColumn(){
    heading(fields,'Grouped columns');const grid=document.createElement('div');grid.className='lgf-fields';
    grid.append(field('Group reference',entry.reference,value=>entry.reference=value,{text:true,required:true}).wrap,field('Quantity',entry.quantity,value=>entry.quantity=value,{integer:true,required:true}).wrap,field('Column length (mm)',entry.length_mm,value=>entry.length_mm=value,{required:true}).wrap,field('Column width (mm)',entry.width_mm,value=>entry.width_mm=value,{required:true}).wrap,field('Positions - one unique point per column',entry.positions.join(', '),value=>entry.positions_input=value,{text:true,long:true,required:true}).wrap,field('Column height override (mm, optional)',entry.height_override_mm,value=>entry.height_override_mm=value).wrap);
    entry.positions_input=entry.positions.join(', ');fields.append(grid);const derived=document.createElement('p');derived.className='text-sm';derived.textContent='Height to slab underside: '+underside(draft)+' mm';fields.append(derived);
  }
  function drawBeam(){
    heading(fields,'Beam measurements');const grid=document.createElement('div');grid.className='lgf-fields';const positions=[...new Set(draft.columns.flatMap(group=>group.positions))].sort(),choices=positions.map(point=>[point,point]);
    const length=field('Horizontal length (mm)',draft.distances[edge(entry.a||'',entry.b||'')]?.length_mm??'',value=>entry.length_mm=value,{required:true});entry.length_mm=length.control.value;
    function known(){entry.length_mm=draft.distances[edge(entry.a||'',entry.b||'')]?.length_mm??'';length.control.value=entry.length_mm;}
    grid.append(select('From column point',entry.a,choices,value=>{entry.a=value;known();}).wrap,select('To column point',entry.b,choices,value=>{entry.b=value;known();}).wrap,length.wrap,field('Beam width (mm)',entry.width_mm,value=>entry.width_mm=value,{required:true}).wrap,field('Beam depth (mm)',entry.depth_mm,value=>entry.depth_mm=value,{required:true}).wrap);fields.append(grid);
  }
  function open(kind,group=null){
    if(busy)return;if(uncertain){window.location.reload();return;}
    mode=kind;editingId=group?.id||null;draft=clone(saved||{points:{},segments:[],distances:{},columns:[],beams:[]});entry=group?clone(group):{id:crypto.randomUUID(),reference:'',quantity:1,length_mm:draft.columns.at(-1)?.length_mm??'',width_mm:draft.columns.at(-1)?.width_mm??'',positions:[]};
    useFoundation=saved?.use_foundation||'';fields.replaceChildren();error.hidden=true;
    if(kind==='common')drawCommon();else if(kind==='column')drawColumn();else drawBeam();register.hidden=true;form.hidden=false;fields.querySelector('input,select')?.focus();
  }
  function close(){if(busy)return;if(uncertain){window.location.reload();return;}form.hidden=true;register.hidden=false;document.dispatchEvent(new Event('boq-capture-clean'));}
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
    if(mode==='common')payload={mode,use_foundation:useFoundation,source_versions:seed?.source_versions,points:list(draft.point_input),segments:draft.segments.map(segment=>({...segment,length_mm:segment.edit_length??draft.distances[edge(segment.a,segment.b)]?.length_mm??''})),floor_height_mm:draft.floor_height_mm,slab_thickness_mm:draft.slab_thickness_mm,slab_area_m2:draft.slab_area_m2};
    else payload={mode,editing_id:editingId,entry:{...entry,positions:mode==='column'?list(entry.positions_input):undefined}};
    submit(payload);
  });
  $('lgf-common').addEventListener('click',()=>open('common'));$('lgf-column').addEventListener('click',()=>open('column'));$('lgf-beam').addEventListener('click',()=>open('beam'));$('lgf-cancel').addEventListener('click',close);$('lgf-register-toggle').addEventListener('click',close);
  drawRegister();if(!record)open('common');
})();
