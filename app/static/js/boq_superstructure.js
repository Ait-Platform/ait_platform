/* Independent footprint / structural measurement networks. No financial integration. */
(()=>{
  const $=id=>document.getElementById(id),form=$('lgf-form');if(!form)return;
  const record=JSON.parse($('lgf-record').textContent),seed=JSON.parse($('lgf-seed').textContent),saved=record?.data.superstructure_capture;
  const columnClearances=JSON.parse($('lgf-clearances').textContent);
  const sharedHeights=JSON.parse($('lgf-heights').textContent);
  const foundation=JSON.parse($('lgf-foundation').textContent),isFoundation=()=> foundation.role==='foundation';
  const clone=value=>JSON.parse(JSON.stringify(value)),fields=$('lgf-fields'),register=$('lgf-register'),error=$('lgf-error');
  let draft=null,mode='common',entry=null,editingId=null,useFoundation='',sourceLevel='',networkRole='floor',parentView='menu',busy=false,uncertain=false;
  const list=raw=>String(raw||'').split(/[\s,;]+/).filter(Boolean).map(ref=>ref.toUpperCase()),edge=(a,b)=>[a,b].sort().join('|');
  function pairs(beam){return beam.pairs||[{a:beam.a,b:beam.b}];}
  function beamLength(data,a,b){
    const distance=data.structural_distances?.[edge(a,b)],actual=distance?.actual_length_mm;if(actual)return actual;if(distance?.additional_connection_id)return distance.length_mm||'';
    const links=data.structural_points||{},x=links[a]?.footprint_point,y=links[b]?.footprint_point;
    if(x&&y&&x!==y&&data.distances[edge(x,y)]?.length_mm)return data.distances[edge(x,y)].length_mm;
    return data.structural_distances?.[edge(a,b)]?.length_mm||'';
  }
  function decimal(raw){const match=String(raw??'').match(/^(\d+(?:\.\d*)?|\.\d+)(?:e([+-]?\d+))?$/i);if(!match)return null;const parts=match[1].split('.'),exponent=Number(match[2]||0);if(Math.abs(exponent)>100)return null;let scale=(parts[1]||'').length-exponent,n=BigInt(parts.join(''));if(scale<0){n*=10n**BigInt(-scale);scale=0;}return {n,scale};}
  function vertical(data){return sharedHeights&&sharedHeights.level_number>1?{...data,floor_height_mm:sharedHeights.floor_height_mm,slab_thickness_mm:sharedHeights.slab_thickness_mm}:data;}
  function underside(data){data=vertical(data);const a=decimal(data.floor_height_mm),b=decimal(data.slab_thickness_mm);if(!a||!b)return 'Measurement Required';const scale=Math.max(a.scale,b.scale),n=a.n*10n**BigInt(scale-a.scale)-b.n*10n**BigInt(scale-b.scale),sign=n<0n?'-':'',digits=String(n<0n?-n:n).padStart(scale+1,'0');return scale?sign+(digits.slice(0,-scale)+'.'+digits.slice(-scale)).replace(/\.?0+$/,''):sign+digits;}
  function field(label,value,change,options={}){
    const wrap=document.createElement('label'),control=document.createElement('input');wrap.append(document.createTextNode(label));control.type=options.text?'text':'number';control.value=value??'';
    if(!options.text){control.step=options.integer?'1':'any';control.min='0';control.max=options.integer?'500':'1000000000000';}else control.maxLength=options.long?5000:80;
    control.required=Boolean(options.required);control.readOnly=Boolean(options.readonly);control.addEventListener('input',()=>change?.(control.value));wrap.append(control);return {wrap,control};
  }
  function select(label,value,choices,change){const wrap=document.createElement('label'),control=document.createElement('select');wrap.textContent=label;control.required=true;control.append(new Option('Select',''));choices.forEach(([key,text])=>control.append(new Option(text,key)));control.value=value||'';control.addEventListener('change',()=>change(control.value));wrap.append(control);return {wrap,control};}
  function heading(host,text){const title=document.createElement('h4');title.className='font-semibold';title.textContent=text;host.append(title);}
  function button(label,action){const node=document.createElement('button');node.type='button';node.textContent=label;node.addEventListener('click',()=>{if(!busy)action();});return node;}
  function table(host,headers,rows){const t=document.createElement('table'),head=document.createElement('thead'),tr=document.createElement('tr');headers.forEach(text=>{const th=document.createElement('th');th.textContent=text;tr.append(th);});head.append(tr);t.append(head);const body=document.createElement('tbody');rows.forEach(values=>{const row=document.createElement('tr');values.forEach(value=>{const cell=document.createElement('td');if(value instanceof Node)cell.append(value);else cell.textContent=value??'Measurement Required';row.append(cell);});body.append(row);});t.append(body);host.append(t);}
  function actions(group,kind){const host=document.createElement('span');host.append(button('Edit',()=>open(kind==='beam'&&isFoundation()?'extra':kind,group)),button('Remove',()=>submit({mode:'remove_'+kind,entry_id:group.id})));return host;}
  function columnHeight(group){
    const values=columnClearances[group.id];if(!values||!Object.keys(values).length)return group.height_override_mm||underside(saved);
    const unique=[...new Set(Object.values(values))];return unique.length===1?unique[0]||'Measurement Required':Object.entries(values).map(([ref,height])=>ref+': '+(height||'Measurement Required')).join('; ');
  }
  function drawRegister(){
    register.replaceChildren();$('lgf-column').disabled=!saved&&!isFoundation();$('lgf-beam').textContent=isFoundation()?'Beam Alignment':'Add Beam Run';$('lgf-beam').disabled=isFoundation()?Boolean(foundation.error)||!foundation.columns.some(group=>group.positions?.length):!saved||!saved.columns.some(group=>group.positions?.length);
    if(!saved){register.textContent='Choose a source layout or start fresh. Foundation alignments carry no costs.';return;}
    if(!isFoundation())table(register,['Floor-to-floor (mm)','Slab thickness (mm)','To slab underside (mm)','Slab area (m2)'],[[vertical(saved).floor_height_mm,vertical(saved).slab_thickness_mm,underside(saved),saved.slab_area_m2||'Measurement Required']]);
    const points=document.createElement('p');points.className='text-sm';points.textContent='Footprint points: '+Object.keys(saved.points).join(', ');register.append(points);
    heading(register,'Footprint segments');table(register,['From','To','Length (mm)'],saved.segments.map(row=>[row.a,row.b,saved.distances[edge(row.a,row.b)]?.length_mm||'Measurement Required']));
    heading(register,'Grouped Columns');table(register,['Reference','Qty','Length (mm)','Width (mm)','Height (mm)','Column references','Actions'],saved.columns.map(group=>[group.reference,group.quantity,group.length_mm||'Measurement Required',group.width_mm||'Measurement Required',isFoundation()?(group.foundation_column_height_mm||'\u2014'):columnHeight(group),group.positions?.join(', ')||'Unassigned (optional)',actions(group,'column')]));
    if(saved.footprint_alignment){
      heading(register,'Footprint and Structural Alignment');
      const map=saved.footprint_alignment;
      table(register,['Footprint Point','Column Reference','Segment','Inherited Length (mm)','Actual Structural Length (mm)'],map.spans.map((row,index)=>[row.point+(index===0?' (Start)':''),map.assignments[row.point]||'No column',row.point+'-'+row.next_point,row.length_mm||'Measurement Required',row.actual_length_mm||'Inherited']));
      if(map.additional_connections?.length)table(register,['From Column','To Column','Reference Segment','Inherited Length (mm)'],map.additional_connections.map(row=>[row.a,row.b,row.reference_segment||'Manual',row.inherited_length_mm||row.manual_length_mm]));
      const controls=document.createElement('p');controls.append(button('Edit',()=>open('beam')),button('Remove',()=>submit({mode:'remove_footprint_alignment'})));register.append(controls);
    }
    heading(register,isFoundation()?'Beam Alignments':'Structural beam runs');
    if(isFoundation())table(register,['Connections','Centre-to-centre (mm)','Actions'],saved.beams.map(beam=>[pairs(beam).map(pair=>pair.a+'-'+pair.b).join(', '),pairs(beam).map(pair=>beamLength(saved,pair.a,pair.b)||'Measurement Required').join(', '),actions(beam,'beam')]));
    else table(register,['Connections','Centre-to-centre (mm)','Width (mm)','Depth (mm)','Actions'],saved.beams.map(beam=>[pairs(beam).map(pair=>pair.a+'-'+pair.b).join(', '),pairs(beam).map(pair=>beamLength(saved,pair.a,pair.b)||'Measurement Required').join(', '),beam.width_mm||'\u2014',beam.depth_mm||'\u2014',actions(beam,'beam')]));
    const links=document.createElement('p');links.className='text-sm';links.textContent='Column / footprint links: '+Object.entries(saved.structural_points||{}).filter(([,row])=>row.footprint_point).map(([ref,row])=>ref+' = '+row.footprint_point).join(', ');register.append(links);
  }
  function commonFields(host){
    const pointOrder=[...(draft.point_sequence||[]),...Object.keys(draft.points).filter(ref=>!(draft.point_sequence||[]).includes(ref))];
    const grid=document.createElement('div');grid.className='lgf-fields';
    const preview=field('Height to slab underside (mm)',underside(draft),null,{readonly:true,text:true});
    if(networkRole!=='foundation'&&sharedHeights){const note=document.createElement('p');note.textContent='Level Heights: '+sharedHeights.level_name+' / floor-to-floor '+sharedHeights.floor_height_mm+' mm; slab '+sharedHeights.slab_thickness_mm+' mm; underside '+sharedHeights.underside_mm+' mm. Edit through Measurement / Level Heights.';grid.append(note,field('Supplied slab area (m2)',draft.slab_area_m2,value=>draft.slab_area_m2=value).wrap);}
    if(networkRole!=='foundation'&&!sharedHeights)grid.append(field('Floor-to-floor height (mm)',draft.floor_height_mm,value=>{draft.floor_height_mm=value;preview.control.value=underside(draft);},{required:true}).wrap,field('Suspended slab thickness (mm)',draft.slab_thickness_mm??'170',value=>{draft.slab_thickness_mm=value;preview.control.value=underside(draft);},{required:true}).wrap,preview.wrap,field('Supplied slab area (m2)',draft.slab_area_m2,value=>draft.slab_area_m2=value).wrap);grid.append(field('Footprint point references (comma separated)',pointOrder.join(', '),value=>draft.point_input=value,{text:true,long:true}).wrap);host.append(grid);draft.point_input=pointOrder.join(', ');
    heading(host,'Footprint segments');const rows=document.createElement('div');host.append(rows);
    function draw(){rows.replaceChildren();draft.segments.forEach((segment,index)=>{
      const line=document.createElement('div');line.className='lgf-segment-row mt-2';
      line.append(field('From',segment.a,value=>{segment.a=value.toUpperCase();segment.edit_length='';},{text:true,required:true}).wrap,field('To',segment.b,value=>{segment.b=value.toUpperCase();segment.edit_length='';},{text:true,required:true}).wrap);
      const length=field('Horizontal length (mm)',segment.edit_length??draft.distances[edge(segment.a,segment.b)]?.length_mm??'',value=>segment.edit_length=value);line.append(length.wrap);
      line.querySelectorAll('input[type=text]').forEach(control=>control.addEventListener('change',()=>{length.control.value=draft.distances[edge(segment.a,segment.b)]?.length_mm??'';segment.edit_length=length.control.value;}));
      const remove=button('Remove Segment',()=>{draft.segments.splice(index,1);document.dispatchEvent(new Event('boq-capture-dirty'));draw();});remove.className='lgf-remove-segment';line.append(remove);rows.append(line);
    });}
    draw();const add=button('Add Segment',()=>{draft.segments.push({id:crypto.randomUUID(),a:'',b:'',edit_length:''});document.dispatchEvent(new Event('boq-capture-dirty'));draw();});add.className='lgf-add-segment';host.append(add);
  }
  function drawCommon(){
    fields.replaceChildren();heading(fields,'Footprint and vertical measurements');
    const details=document.createElement('div');fields.append(details);
    if(!saved){
      function redraw(){details.replaceChildren();if(useFoundation&&(useFoundation==='no'||sourceLevel))commonFields(details);}
      fields.prepend(select('Network use',networkRole,[['foundation','Foundation layout (alignments only)'],['floor','Floor measurements']],value=>{networkRole=value;form.elements.layout_scope.value=value;redraw();}).wrap);
      const source=select('Copy from Level',sourceLevel,seed.map(option=>[option.id,option.name]),value=>{
        sourceLevel=value;const option=seed.find(option=>option.id===value);draft=option?clone(option.seed):draft;redraw();
      });source.control.required=useFoundation==='yes';
      fields.insertBefore(source.wrap,details);
      fields.prepend(select('Use an existing footprint and structural layout?',useFoundation,[['yes','Yes'],['no','No']],value=>{
        useFoundation=value;source.wrap.hidden=value!=='yes';source.control.required=value==='yes';
        if(value==='no'){sourceLevel='';source.control.value='';const names=['A','B','C','D','E'];draft={points:Object.fromEntries(names.map(ref=>[ref,{}])),segments:names.map((a,index)=>({id:crypto.randomUUID(),a,b:names[(index+1)%names.length]})),distances:{},columns:[],beams:[],structural_points:{},structural_distances:{},slab_area_m2:'',floor_height_mm:'',slab_thickness_mm:'170'};}
        redraw();
      }).wrap);
      source.wrap.hidden=useFoundation!=='yes';if(useFoundation&&(useFoundation==='no'||sourceLevel))commonFields(details);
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
  function drawFoundationColumns(){
    heading(fields,'Existing Foundation Column Groups');
    if(foundation.error){const message=document.createElement('p');message.textContent=foundation.error;fields.append(message);$('lgf-save').disabled=true;return;}
    draft.column_entries=clone(foundation.columns);
    if(!draft.column_entries.length){const message=document.createElement('p');message.textContent='No foundation footing groups are available. Save them in Measurement first.';fields.append(message);$('lgf-save').disabled=true;return;}
    const note=document.createElement('p');note.className='text-sm';note.textContent='Existing groups, quantities and column dimensions are retrieved automatically. Save their references without recapturing the groups.';fields.append(note);
    const detail=document.createElement('div');fields.append(detail);
    let selected=draft.column_entries.find(group=>group.id===editingId)||draft.column_entries[0];
    function drawSelected(){
      detail.replaceChildren();const grid=document.createElement('div');grid.className='lgf-fields';
      grid.append(
        field('Group Reference',selected.reference,null,{readonly:true,text:true}).wrap,
        field('Quantity',selected.quantity,null,{readonly:true,text:true}).wrap,
        field('Column Length (mm)',selected.length_mm||'Measurement Required',null,{readonly:true,text:true}).wrap,
        field('Column Width (mm)',selected.width_mm||'Measurement Required',null,{readonly:true,text:true}).wrap,
        field('Column References',(selected.positions||[]).join(', '),value=>selected.positions=list(value),{text:true,long:true,required:true}).wrap,
        field('Column Height (mm)',selected.foundation_column_height_mm||'Measurement Required',null,{readonly:true,text:true}).wrap
      );detail.append(grid);
    }
    if(draft.column_entries.length>1){
      const choice=select('Foundation Footing Group',selected.id,draft.column_entries.map(group=>[group.id,group.reference+' ('+group.quantity+' columns)']),value=>{
        const match=draft.column_entries.find(group=>group.id===value);if(match){selected=match;drawSelected();}
      });choice.control.remove(0);fields.insertBefore(choice.wrap,detail);
    }
    drawSelected();
  }
  function sameLength(a,b){
    const x=decimal(a),y=decimal(b);if(!x||!y)return false;
    const scale=Math.max(x.scale,y.scale);return x.n*10n**BigInt(scale-x.scale)===y.n*10n**BigInt(scale-y.scale);
  }
  function drawFootprintAlignment(){
    heading(fields,'Footprint and Structural Alignment');
    const boundary=foundation.boundary||[];
    if(foundation.boundary_error||!boundary.length){
      const message=document.createElement('p');message.textContent=foundation.boundary_error||'Save the boundary in Footprint & Heights before linking its columns.';fields.append(message);$('lgf-save').disabled=true;return;
    }
    const positions=[...new Set(foundation.columns.flatMap(group=>group.positions||[]))].sort((a,b)=>a.localeCompare(b,undefined,{numeric:true}));
    const prior=saved?.footprint_alignment||{};
    draft.footprint_assignments={};draft.actual_lengths={};draft.additional_connections=clone(prior.additional_connections||[]);
    const referenceSegments=foundation.reference_segments||[];
    let connectionFrom='',connectionTo='',connectionReference='',connectionManual='',editingConnection=null,editingIndex=-1;
    const legacyPairs=new Set((saved?.beams||[]).flatMap(beam=>pairs(beam).map(pair=>edge(pair.a,pair.b))));
    const legacyColumns=new Set((saved?.beams||[]).flatMap(beam=>pairs(beam).flatMap(pair=>[pair.a,pair.b])));
    for(const row of boundary){
      const candidates=Object.entries(foundation.structural_points||{}).filter(([ref,metadata])=>positions.includes(ref)&&metadata.footprint_point===row.point).map(([ref])=>ref);
      draft.footprint_assignments[row.point]=prior.assignments?.[row.point]??(candidates.length===1?candidates[0]:'');
      draft.actual_lengths[row.segment_key]=prior.spans?.find(span=>span.segment_key===row.segment_key)?.actual_length_mm||'';
    }
    const note=document.createElement('p');note.className='text-sm';note.textContent='A footprint point may have no column. Inherited lengths remain read-only. Enter an actual structural length separately only where column centres are offset.';fields.append(note);
    const editedLengths=new Set();
    const rows=document.createElement('div'),additional=document.createElement('div'),actuals=document.createElement('div'),available=document.createElement('p');actuals.className='lgf-fields mt-3';additional.id='lgf-additional-connections';available.className='text-sm';
    fields.append(rows);heading(fields,'Additional Column Connections');fields.append(additional);const adjustments=document.createElement('details');const adjustmentTitle=document.createElement('summary');adjustmentTitle.textContent='Adjust Inherited Lengths';adjustmentTitle.className='font-semibold cursor-pointer';adjustments.append(adjustmentTitle,actuals);fields.append(adjustments,available);
    function accounted(){
      return new Set([...Object.values(draft.footprint_assignments).filter(Boolean),...legacyColumns,...draft.additional_connections.flatMap(row=>[row.a,row.b])]);
    }
    function perimeterPairs(){
      return new Set(boundary.flatMap(row=>{const a=draft.footprint_assignments[row.point],b=draft.footprint_assignments[row.next_point];return a&&b?[edge(a,b)]:[];}));
    }
    function clearConnection(){connectionFrom='';connectionTo='';connectionReference='';connectionManual='';editingConnection=null;editingIndex=-1;}
    function drawConnections(){
      additional.replaceChildren();
      const used=accounted(),ownPair=editingConnection?edge(editingConnection.a,editingConnection.b):null,occupied=new Set([...legacyPairs].filter(pair=>pair!==ownPair).concat([...perimeterPairs(),...draft.additional_connections.map(row=>edge(row.a,row.b))]));
      const fromChoices=positions.filter(ref=>!used.has(ref)||ref===editingConnection?.a);
      if(!fromChoices.includes(connectionFrom))connectionFrom='';
      const toChoices=positions.filter(ref=>ref!==connectionFrom&&(!connectionFrom||!occupied.has(edge(connectionFrom,ref))));
      if(!toChoices.includes(connectionTo))connectionTo='';
      const from=select('From Column',connectionFrom,fromChoices.map(ref=>[ref,ref]),value=>{connectionFrom=value;connectionTo='';drawConnections();});
      const to=select('To Column',connectionTo,toChoices.map(ref=>[ref,ref]),value=>{connectionTo=value;drawConnections();});
      from.control.required=false;to.control.required=false;to.control.disabled=!connectionFrom;
      const reference=select('Reference Segment',connectionReference,referenceSegments.map(row=>[row.id,row.reference]),value=>{connectionReference=value;connectionManual='';drawConnections();});
      reference.control.required=false;reference.control.options[0].text='Manual / No reference segment';
      const selected=referenceSegments.find(row=>row.id===connectionReference);
      if(connectionReference&&!selected){reference.control.append(new Option('Saved reference unavailable',connectionReference));reference.control.value=connectionReference;}
      const inherited=selected?.length_mm||'';
      const measured=connectionReference?inherited:connectionManual;
      let add;
      const length=field('Inherited Length (mm)',measured,value=>{connectionManual=value;const amount=decimal(value);if(add)add.disabled=!connectionFrom||!connectionTo||!amount||amount.n<=0n;},{readonly:Boolean(connectionReference)});
      length.control.placeholder=connectionReference?'No saved length; select Manual':'Enter manual length';
      add=button(editingConnection?'Update':'Add',()=>{
        const amount=decimal(connectionReference?inherited:connectionManual);
        if(!connectionFrom||!connectionTo||!amount||amount.n<=0n)return;
        const row={...(editingConnection||{}),id:editingConnection?.id||crypto.randomUUID(),a:connectionFrom,b:connectionTo,
          reference_segment_id:connectionReference,reference_segment:selected?.reference||'',inherited_length_mm:inherited,
          manual_length_mm:connectionReference?'':connectionManual};
        if(editingConnection)draft.additional_connections.splice(editingIndex,0,row);else draft.additional_connections.push(row);
        clearConnection();document.dispatchEvent(new Event('boq-capture-dirty'));draw();
      });
      const amount=decimal(measured);add.disabled=!connectionFrom||!connectionTo||!amount||amount.n<=0n;
      table(additional,['From Column','To Column','Reference Segment','Inherited Length (mm)',editingConnection?'Update':'Add'],[[from.wrap,to.wrap,reference.wrap,length.wrap,add]]);
      if(editingConnection)additional.append(button('Cancel Edit',()=>{draft.additional_connections.splice(editingIndex,0,editingConnection);clearConnection();draw();}));
      else if(connectionFrom||connectionTo||connectionReference||connectionManual)additional.append(button('Clear',()=>{clearConnection();draw();}));
      if(draft.additional_connections.length)table(additional,['From Column','To Column','Reference Segment','Inherited Length (mm)','Actions'],draft.additional_connections.map((row,index)=>{
        const actions=document.createElement('span');
        actions.append(button('Edit',()=>{
          if(editingConnection)draft.additional_connections.splice(editingIndex,0,editingConnection);
          editingConnection=row;editingIndex=draft.additional_connections.findIndex(item=>item.id===row.id);draft.additional_connections.splice(editingIndex,1);
          connectionFrom=row.a;connectionTo=row.b;connectionReference=row.reference_segment_id||'';connectionManual=row.manual_length_mm||'';
          draw();
        }),button('Remove',()=>{draft.additional_connections.splice(index,1);if(editingConnection&&index<editingIndex)editingIndex--;document.dispatchEvent(new Event('boq-capture-dirty'));draw();}));
        actions.querySelector('button').disabled=Boolean(editingConnection);
        return [row.a,row.b,row.reference_segment||'Manual',row.inherited_length_mm||row.manual_length_mm,actions];
      }));
    }
    function draw(){
      rows.replaceChildren();actuals.replaceChildren();
      const chosen=Object.values(draft.footprint_assignments).filter(Boolean);
      const values=boundary.map((row,index)=>{
        const current=draft.footprint_assignments[row.point];
        const choice=select('Column at '+row.point,current,positions.filter(ref=>ref===current||!chosen.includes(ref)).map(ref=>[ref,ref]),value=>{
          draft.footprint_assignments[row.point]=value;draw();
        });choice.control.required=false;choice.control.options[0].text='No column';
        const a=draft.footprint_assignments[row.point],b=draft.footprint_assignments[row.next_point];
        if(a&&b&&!draft.actual_lengths[row.segment_key]&&!editedLengths.has(row.segment_key)){
          const measured=saved?.structural_distances?.[edge(a,b)];
          if(measured?.actual_length_mm)draft.actual_lengths[row.segment_key]=measured.actual_length_mm;
          else if(measured?.length_mm&&!sameLength(measured.length_mm,row.length_mm))draft.actual_lengths[row.segment_key]=measured.length_mm;
        }
        actuals.append(field(row.point+'-'+row.next_point+' actual structural length (mm, optional)',draft.actual_lengths[row.segment_key],value=>{draft.actual_lengths[row.segment_key]=value;editedLengths.add(row.segment_key);}).wrap);
        return [row.point+(index===0?' (Start)':''),choice.wrap,row.point+'-'+row.next_point,row.length_mm||'Measurement Required'];
      });
      const start=boundary[0].point;
      values.push([start+' (Close to Start)',draft.footprint_assignments[start]||'No column','Closed','\u2014']);
      table(rows,['Footprint Point','Column Reference','Segment','Inherited Length (mm)'],values);
      drawConnections();const used=accounted();available.textContent='Remaining unassigned columns: '+(positions.filter(ref=>!used.has(ref)).join(', ')||'None');
    }
    draft.pending_additional=()=>Boolean(connectionFrom||connectionTo||connectionReference||connectionManual||editingConnection);
    draw();
  }
  function drawAlignment(){
    draft.columns=clone(foundation.columns);draft.structural_points=clone(foundation.structural_points);if(!saved)draft.distances=clone(foundation.distances);
    heading(fields,'Beam Alignment - Existing Connection Group');
    entry.alignment_pairs=entry.a?clone(pairs(entry)):[];
    const positions=[...new Set(draft.columns.flatMap(group=>group.positions||[]))].sort((a,b)=>a.localeCompare(b,undefined,{numeric:true}));
    const occupied=new Set(draft.beams.filter(beam=>beam.id!==entry.id).flatMap(beam=>pairs(beam).map(pair=>edge(pair.a,pair.b))));
    const currentPairs=new Set(entry.a?pairs(entry).map(pair=>edge(pair.a,pair.b)):[]);
    for(const pair of saved?.footprint_alignment?.connections||[]){const key=edge(pair.a,pair.b);if(!currentPairs.has(key))occupied.add(key);}
    let from='',to='',editingPair=null;
    const note=document.createElement('p');note.className='text-sm';note.textContent='Capture additional connections, including unassigned internal columns. Enter end columns only for a continuous run, or several pairs with one common length. No longitudinal/transverse classification is required.';fields.append(note);
    const selectors=document.createElement('div');selectors.className='lgf-fields';fields.append(selectors);
    const paired=document.createElement('div');fields.append(paired);
    const known=entry.alignment_pairs.map(pair=>beamLength(draft,pair.a,pair.b)).filter(Boolean);
    entry.length_mm=known.length&&known.length===entry.alignment_pairs.length&&new Set(known).size===1?known[0]:'';
    const length=field('Common Centre-to-Centre Length (mm; blank = known)',entry.length_mm,value=>entry.length_mm=value);
    fields.append(length.wrap);
    function choices(refs){return refs.map(ref=>[ref,ref]);}
    function drawChoices(){
      selectors.replaceChildren();paired.replaceChildren();
      const used=new Set(entry.alignment_pairs.flatMap(pair=>[pair.a,pair.b]));
      const available=positions.filter(ref=>!used.has(ref));
      if(!available.includes(from))from='';
      const possible=available.filter(ref=>ref!==from&&!occupied.has(edge(from||'?',ref)));
      if(!possible.includes(to))to='';
      const fromField=select('From Column',from,choices(available),value=>{from=value;to='';drawChoices();});
      const toField=select('To Column',to,choices(from?possible:[]),value=>{to=value;drawChoices();});
      // Choosing a pair is optional until Add Pair; existing pairs can be saved on their own.
      fromField.control.required=false;toField.control.required=false;toField.control.disabled=!from;
      toField.control.disabled=!from;
      const add=button(editingPair?'Update Pair':'Add Pair',()=>{
        if(!from||!to)return;
        const pair={a:from,b:to};
        entry.alignment_pairs.push(pair);editingPair=null;from='';to='';
        if(!entry.length_mm){const measured=beamLength(draft,pair.a,pair.b);if(measured){entry.length_mm=measured;length.control.value=measured;}}
        document.dispatchEvent(new Event('boq-capture-dirty'));drawChoices();
      });add.disabled=!from||!to;
      selectors.append(fromField.wrap,toField.wrap,add);
      if(editingPair)selectors.append(button('Cancel Pair Edit',()=>{entry.alignment_pairs.push(editingPair);editingPair=null;from='';to='';drawChoices();}));
      table(paired,['From Column','To Column','Actions'],entry.alignment_pairs.map((pair,index)=>{
        const actions=document.createElement('span');
        actions.append(button('Edit',()=>{if(editingPair)entry.alignment_pairs.push(editingPair);entry.alignment_pairs.splice(index,1);from=pair.a;to=pair.b;editingPair=pair;document.dispatchEvent(new Event('boq-capture-dirty'));drawChoices();}),
          button('Remove',()=>{entry.alignment_pairs.splice(index,1);document.dispatchEvent(new Event('boq-capture-dirty'));drawChoices();}));
        return [pair.a,pair.b,actions];
      }));
    }
    drawChoices();
    entry.pendingAlignment=()=>Boolean(from||to||editingPair);
  }
  function drawBeam(){
    heading(fields,'Continuous / grouped beam runs');
    const note=document.createElement('p');note.className='text-sm';note.textContent='Enter endpoints only (C1-C5); intermediate column spacing is unnecessary. For transverse groups enter C1-C6, C2-C7 with one common centre-to-centre length. Blank length reuses known measurements.';fields.append(note);
    const grid=document.createElement('div');grid.className='lgf-fields';
    const initial=entry.a?pairs(entry).map(pair=>pair.a+'-'+pair.b).join(', '):'';
    entry.pairs_input=initial;
    const lengths=entry.a?[...new Set(pairs(entry).map(pair=>beamLength(draft,pair.a,pair.b)))]:[];const measured=lengths.length===1?lengths[0]:'';entry.length_mm=measured;
    grid.append(field('Column connections',initial,value=>entry.pairs_input=value,{text:true,long:true,required:true}).wrap,field('Common centre-to-centre length (mm; blank = known)',measured,value=>entry.length_mm=value).wrap,field('Beam width (mm)',entry.width_mm,value=>entry.width_mm=value,{required:networkRole!=='foundation'}).wrap,field('Total beam depth from slab top (mm)',entry.depth_mm,value=>entry.depth_mm=value,{required:networkRole!=='foundation'}).wrap);fields.append(grid);
  }

  const measurementParent=foundation.parent_menu==='measurement';
  function returnToMeasurement(){document.dispatchEvent(new Event('boq-capture-clean'));window.location.assign($('lgf-workspace-close').href);}
  function showMenu(){
    form.elements.layout_scope.value=foundation.role;
    form.hidden=true;register.hidden=true;$('lgf-menu').hidden=false;
    window.AITBOQWorkspaceHeader?.set('Footprint');
  }
  function showRegister(){
    form.hidden=true;$('lgf-menu').hidden=true;register.hidden=false;
    window.AITBOQWorkspaceHeader?.set('Register',()=>{if(!busy){if(measurementParent)returnToMeasurement();else showMenu();}});
  }
  function backFromCapture(){
    if(busy)return;if(uncertain){window.location.reload();return;}
    document.dispatchEvent(new Event('boq-capture-clean'));
    if(parentView==='register')showRegister();else if(parentView==='measurement')returnToMeasurement();else showMenu();
  }
  function open(kind,group=null){
    if(busy)return;if(uncertain){window.location.reload();return;}
    parentView=register.hidden?(measurementParent?'measurement':'menu'):'register';
    mode=kind==='column'&&isFoundation()?'columns':kind==='beam'&&isFoundation()?'footprint_alignment':kind==='extra'?'beam':kind;editingId=group?.id||null;draft=clone(saved||{points:{},segments:[],distances:{},columns:[],beams:[]});entry=group?clone(group):{id:crypto.randomUUID(),reference:'',quantity:1,length_mm:draft.columns.at(-1)?.length_mm??'',width_mm:draft.columns.at(-1)?.width_mm??'',positions:[]};
    useFoundation=saved?.use_foundation||(seed.some(option=>option.shared_height_source)?'yes':'');networkRole=foundation.role||saved?.network_role||'floor';form.elements.layout_scope.value=networkRole;sourceLevel=seed.find(option=>option.shared_height_source)?.id||'';fields.replaceChildren();error.hidden=true;$('lgf-save').disabled=false;
    if(kind==='common'&&!saved){
      const local=seed.find(option=>option.shared_height_source)||seed.find(option=>option.id===String(form.elements.node_id.value));
      if(local){useFoundation='yes';sourceLevel=local.id;draft=clone(local.seed);}
    }
    if(kind==='common')drawCommon();else if(kind==='column'){if(isFoundation())drawFoundationColumns();else drawColumn();}else if(kind==='beam'&&isFoundation())drawFootprintAlignment();else if(isFoundation())drawAlignment();else drawBeam();window.AITBOQWorkspaceHeader?.set(({common:'Footprint & Heights',column:'Column References',beam:isFoundation()?'Perimeter Alignment':'Add Beam Run',extra:'Beam Alignment'})[kind],backFromCapture);$('lgf-menu').hidden=true;register.hidden=true;form.hidden=false;fields.querySelector('input,select')?.focus();
  }
  function close(){backFromCapture();}
  async function submit(payload){
    if(busy||uncertain)return;payload.level_height_revision=sharedHeights?.revision;form.elements.capture_data.value=JSON.stringify(payload);busy=true;error.hidden=true;$('lgf-save').disabled=true;$('lgf-cancel').disabled=true;
    try{
      const response=await fetch(form.action,{method:'POST',credentials:'same-origin',body:new FormData(form),headers:{Accept:'application/json'}});
      if(response.ok&&!response.redirected&&response.headers.get('content-type')?.includes('application/json')){const result=await response.json();if(result.saved&&result.redirect){document.dispatchEvent(new Event('boq-capture-clean'));window.location.assign(result.redirect);return;}}
      uncertain=response.ok||response.redirected||response.status>=500;const body=new DOMParser().parseFromString(await response.text(),'text/html');throw new Error(body.querySelector('p')?.textContent||'Capture could not be saved.');
    }catch(failure){uncertain=uncertain||failure instanceof TypeError;error.textContent=uncertain?'Save could not be confirmed. Close and reopen this workspace before retrying.':failure.message;error.hidden=false;busy=false;$('lgf-save').disabled=uncertain;$('lgf-cancel').disabled=false;}
  }
  form.addEventListener('input',()=>document.dispatchEvent(new Event('boq-capture-dirty')));
  form.addEventListener('change',()=>document.dispatchEvent(new Event('boq-capture-dirty')));
  form.addEventListener('submit',event=>{
    event.preventDefault();let payload;
    if(mode==='common')payload={mode,use_foundation:useFoundation,source_level_id:sourceLevel,source_versions:seed.find(option=>option.id===sourceLevel)?.seed.source_versions,network_role:networkRole,points:list(draft.point_input),segments:draft.segments.map(segment=>({...segment,length_mm:segment.edit_length??draft.distances[edge(segment.a,segment.b)]?.length_mm??''})),floor_height_mm:draft.floor_height_mm,slab_thickness_mm:draft.slab_thickness_mm,slab_area_m2:draft.slab_area_m2};
    else if(mode==='footprint_alignment'){
      if(draft.pending_additional?.()){error.textContent='Add or update the pending connection, or cancel its edit, before saving.';error.hidden=false;return;}
      payload={mode,source_versions:foundation.source_versions,point_sequence:foundation.boundary.map(row=>row.point),assignments:draft.footprint_assignments,actual_lengths:draft.actual_lengths,additional_connections:draft.additional_connections.map(row=>({id:row.id,a:row.a,b:row.b,reference_segment_id:row.reference_segment_id,manual_length_mm:row.manual_length_mm}))};
    }
    else if(mode==='columns')payload={mode,source_versions:foundation.source_versions,entries:(draft.column_entries||[]).map(group=>({id:group.id,positions:group.positions}))};
    else {
      if(mode==='beam'&&isFoundation()&&!entry.alignment_pairs.length){error.textContent='Add at least one column pair to this alignment group.';error.hidden=false;return;}
      if(mode==='beam'&&isFoundation()&&entry.pendingAlignment?.()){error.textContent='Add or update the selected pair before saving this alignment group.';error.hidden=false;return;}
      if(mode==='column')entry.positions=list(entry.positions_input);
      const connections=mode==='beam'&&isFoundation()?entry.alignment_pairs:mode==='beam'?String(entry.pairs_input||'').split(/[,;]+/).map(text=>{const parts=text.trim().toUpperCase().split(/\s*[-\u2013\u2014]\s*/);return {a:parts.length===2?parts[0]:'',b:parts[1]};}):undefined;
      payload={mode,source_versions:mode==='beam'&&isFoundation()?foundation.source_versions:undefined,editing_id:editingId,entry:{...entry,positions:mode==='column'?entry.positions:undefined,pairs:connections}};
    }
    submit(payload);
  });
  $('lgf-common').addEventListener('click',()=>open('common'));$('lgf-column').addEventListener('click',()=>open('column'));$('lgf-beam').addEventListener('click',()=>open('beam'));$('lgf-cancel').addEventListener('click',close);$('lgf-register-toggle').addEventListener('click',()=>{if(!busy)showRegister();});
  $('lgf-workspace-close').addEventListener('click',event=>{if(busy){event.preventDefault();return;}if(window.AITBOQWorkspaceHeader){event.preventDefault();window.AITBOQWorkspaceHeader.goBack();}});
  drawRegister();showMenu();
  const entryView=foundation.entry_view;
  if(entryView==='register')showRegister();
  else if(entryView==='columns')open('column');
  else if(entryView==='common')open('common');
  else if(entryView==='beam'||entryView==='connections'){
    open('beam');
    if(entryView==='connections'){window.AITBOQWorkspaceHeader?.set('Additional Column Connections',backFromCapture);$('lgf-additional-connections')?.scrollIntoView({block:'start'});}
  }
})();
