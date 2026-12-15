/* Capture references are readable; permanent identities stay in saved data. */
(() => {
  'use strict';
  const form=document.getElementById('boq-geometry-form');if(!form)return;
  const sharedHeights=JSON.parse(document.getElementById('boq-geometry-heights')?.textContent||'null');
  const records=JSON.parse(document.getElementById('boq-geometry-records').textContent);
  const inherited=JSON.parse(document.getElementById('boq-geometry-inheritance')?.textContent || '[]');
  const all=[...records,...inherited],register=document.getElementById('boq-geometry-select');
  const sections=document.getElementById('boq-geometry-sections'),results=document.getElementById('boq-geometry-results');
  const field=name=>form.elements.namedItem(name),kind=form.querySelector('[data-measurement-type]');
  const defaultNode=field('node_id').value;
  const rawNumbers=new WeakMap();let current=null;
  const display=value=>value==null ? 'Incomplete' : Number(value).toFixed(2);
  const ref=(section,index)=>section.reference || String.fromCharCode(65+index%26)+String.fromCharCode(65+(index+1)%26);
  const raw=el=>{const saved=rawNumbers.get(el);return saved && saved.display===el.value ? saved.raw : el.value;};
  function format(el){const value=raw(el),shown=value==='' ? '' : Number(value).toFixed(2);el.value=shown;rawNumbers.set(el,{raw:value,display:shown});}
  form.addEventListener('input',e=>{if(e.target.type==='number')rawNumbers.delete(e.target);});
  form.addEventListener('focusout',e=>{if(e.target.type==='number')format(e.target);});
  function text(tag,value,parent){const el=document.createElement(tag);el.textContent=value;parent.append(el);return el;}
  function grid(parent){const el=document.createElement('div');el.className='geometry-grid';parent.append(el);return el;}
  function details(label,parent){const el=document.createElement('details');text('summary',label,el);parent.append(el);return el;}
  function input(parent,key,label,value='',options=null,type='number'){
    const wrap=text('label',label,parent),el=document.createElement(options ? 'select' : 'input');el.dataset.key=key;
    if(options)options.forEach(([v,name])=>el.add(new Option(name,v)));else {el.type=type;if(type==='number'){el.min='0';el.step='any';}}
    el.value=value ?? '';wrap.append(el);if(el.type==='number')format(el);return el;
  }
  function parentRecord(){return all.find(g=>String(g.id)===field('inherits_id').value);}
  function addSection(saved={}){
    const row=document.createElement('div');row.className='geometry-section';row.saved=structuredClone(saved);
    row.dataset.id=saved.id || Array.from(crypto.getRandomValues(new Uint8Array(16)),b=>b.toString(16).padStart(2,'0')).join('');
    const g=grid(row),reference=input(g,'reference','Section',ref(saved,sections.children.length),null,'text');reference.maxLength=40;
    const purpose=input(g,'purpose','Type',saved.purpose || 'trench',[['trench','Trench segment'],['base','Column base']]);purpose.parentElement.dataset.foundation='';
    input(g,'count','Quantity',saved.count ?? '1');
    input(g,'length_mm','Length (mm)',saved.length_mm);input(g,'width_mm','Width (mm)',saved.width_mm);input(g,'height_mm','Depth / Height (mm)',saved.height_mm??(!current&&kind.value==='general'&&sharedHeights?.level_number>0&&/slab/i.test(form.dataset.sharedComponent)?sharedHeights.slab_thickness_mm:undefined));
    const foundation=document.createElement('div');foundation.dataset.foundation='';row.append(foundation);
    const concrete=details('Concrete',foundation),cg=grid(concrete);
    const follows=input(cg,'concrete_follows_segment','Use measured segment length',saved.concrete_follows_segment ? '1':'',[['','Enter concrete length'],['1','Use segment length']]);
    const length=input(cg,'concrete_length_mm','Concrete length (mm)',saved.concrete_length_mm);
    follows.addEventListener('change',()=>length.parentElement.hidden=follows.value==='1');length.parentElement.hidden=follows.value==='1';
    input(cg,'concrete_width_mm','Concrete width (mm)',saved.concrete_width_mm);input(cg,'concrete_depth_mm','Concrete depth (mm)',saved.concrete_depth_mm);
    const steel=details('Reinforcement',foundation),bars=document.createElement('div');bars.dataset.bars='';steel.append(bars);
    function addBar(bar={}){const bg=grid(bars);bg.saved=structuredClone(bar);input(bg,'bar_count','Bar count',bar.bar_count);input(bg,'bar_length_mm','Bar length (mm)',bar.bar_length_mm);input(bg,'bar_mass_kg_m','Specified kg/m',bar.bar_mass_kg_m);const remove=text('button','Remove bars',bg);remove.type='button';remove.addEventListener('click',()=>bg.remove());}
    const savedBars=saved.bars || (saved.bar_count!=null ? [saved] : []);savedBars.forEach(addBar);
    const add=text('button','+ Add Bars',steel);add.type='button';add.addEventListener('click',()=>addBar());
    const shutter=grid(details('Formwork',foundation));input(shutter,'formed_length_mm','Formed length (mm)',saved.formed_length_mm);input(shutter,'formed_height_mm','Formed height (mm)',saved.formed_height_mm);input(shutter,'formed_faces','Number of faces',saved.formed_faces);
    const fill=grid(details('Backfilling',foundation));input(fill,'other_displacement_m3','Other displaced volume (m\u00b3; 0 if none)',saved.other_displacement_m3);
    const more=grid(details('Section options',row));
    const operation=input(more,'operation','Operation',saved.operation || 'add',[['add','Addition'],['modify','Modify inherited section'],['deduct','Deduction'],['overlap','Overlap']]);
    const targets=(parentRecord()?.sections || []).map((s,i)=>[s.id,ref(s,i)]);
    if(saved.target && !targets.some(([id])=>id===saved.target))targets.push([saved.target,'Unavailable section']);
    const target=input(more,'target','Inherited section',saved.target || '',[['','Select section'],...targets]);
    const shape=input(more,'shape','Shape',saved.shape || 'rectangle',[['rectangle','Rectangle'],['triangle','Right triangle'],['circle','Circle (diameter)'],['line','Line']]);shape.parentElement.dataset.general='';
    const height=input(more,'height_reference','Height reference',saved.height_reference || (!current&&kind.value==='general'&&sharedHeights?.level_number>0&&/wall|column/i.test(form.dataset.sharedComponent)?'underside_slab':''),[['','Entered height / depth'],['floor_to_floor','Floor-to-floor'],['underside_slab','Underside of slab'],['underside_beam','Underside of beam'],['finished_ceiling','Finished ceiling']]);height.parentElement.dataset.general='';
    input(more,'classification','Area classification',saved.classification || '',null,'text');
    const update=()=>{target.parentElement.hidden=operation.value!=='modify';};operation.addEventListener('change',update);update();
    target.addEventListener('change',()=>{const base=parentRecord()?.sections.find(s=>s.id===target.value);if(base){const replacement=addSection({...base,id:row.dataset.id,target:target.value,operation:'modify'});row.replaceWith(replacement);}});
    const remove=text('button','Remove Section',row);remove.type='button';remove.className='underline mt-2';remove.addEventListener('click',()=>row.remove());
    sections.append(row);visibility();return row;
  }
  function visibility(){form.querySelectorAll('[data-foundation]').forEach(el=>el.hidden=kind.value!=='foundations');form.querySelectorAll('[data-general]').forEach(el=>el.hidden=kind.value==='foundations');}
  function render(record){
    results.replaceChildren();if(!record)return;
    const table=document.createElement('table');table.className='geometry-quantities';const head=table.createTHead().insertRow();['Quantity','Gross','Overlap','Net'].forEach(label=>text('th',label,head));
    const body=table.createTBody();let warnings=[];
    if(record.foundation?.quantities){Object.values(record.foundation.quantities).filter(q=>!q.scope).forEach(q=>{const row=body.insertRow();text('td',q.label+' ('+q.unit+')',row);['gross','overlap','net'].forEach(b=>text('td',display(q[b]),row));warnings.push(...q.warnings);});}
    else {[['linear','Length (m)'],['area','Area (m\u00b2)'],['volume','Volume (m\u00b3)']].forEach(([key,label])=>{const row=body.insertRow();text('td',label,row);['gross','overlap','net'].forEach(b=>text('td',display(record[b][key]),row));});warnings=record.warnings;}
    results.append(table);text('p','Quotation quantities use Gross.',results);
    if(record.foundation?.quantities){const grouped=details('Trenches / Column bases',results);Object.values(record.foundation.quantities).filter(q=>q.scope).forEach(q=>text('p',q.label+': Gross '+display(q.gross)+' | Overlap '+display(q.overlap)+' | Net '+display(q.net)+' '+q.unit,grouped));}
    const checks=details('Missing information / Checks',results);[...new Set(warnings)].forEach(w=>text('p',w,checks));
    const area=details('Area classifications',results);text('p','FAR area: '+display(record.far_area)+' m\u00b2. Exclusions: '+(record.far_exclusions.join(', ') || 'None'),area);
    if(record.inherits_id || field('inherits_id').value){const source=parentRecord() || record;text('p','Inherited sections: '+source.sections.map(ref).join(', '),results);}
  }
  function load(record){
    current=record || null;form.reset();field('node_id').value=record?.node_id || defaultNode;sections.replaceChildren();
    field('geometry_id').value=record?.id || '';field('revision').value=record?.revision || '';field('label').value=record?.label || '';
    field('inherits_id').value=record?.inherits_id || '';field('inherits_id').disabled=Boolean(record);
    kind.value=record?.measurement_type || record?.data.measurement_type || form.dataset.defaultType;kind.disabled=false;
    const data=record?.data || {};
    form.querySelectorAll('[data-height]').forEach(el=>{rawNumbers.delete(el);const defaults=!record&&sharedHeights?.level_number>0?{floor_to_floor:sharedHeights.floor_height_mm,underside_slab:sharedHeights.underside_mm}:{};el.value=data.heights?.[el.dataset.height] ?? defaults[el.dataset.height] ?? '';format(el);});
    form.querySelector('[data-far-exclusions]').value=(data.far_exclusions || []).join(', ');form.querySelector('[data-overlap-reviewed]').checked=data.overlap_reviewed===true;
    (data.sections || []).forEach(addSection);if(!record)addSection();render(record);visibility();
  }
  register.addEventListener('change',()=>load(records.find(r=>String(r.id)===register.value)));
  document.getElementById('boq-add-section').addEventListener('click',()=>addSection());kind.addEventListener('change',visibility);
  document.getElementById('boq-shared-beam')?.addEventListener('change',event=>{if(!event.target.value)return;const control=form.querySelector('[data-height=underside_beam]');if(current&&Number(raw(control))!==Number(event.target.value)&&!window.confirm('Change this layout beam underside to '+event.target.value+' mm?'))return;rawNumbers.delete(control);control.value=event.target.value;format(control);});
  field('inherits_id').addEventListener('change',()=>{const parent=parentRecord();if(parent){kind.value=parent.measurement_type || parent.data.measurement_type || 'general';if(!field('label').value)field('label').value=parent.label;const blank=sections.children.length===1 && !sections.querySelector('[data-key=length_mm]').value;if(blank)sections.replaceChildren();}render(parent);visibility();});
  form.addEventListener('submit',()=>{
    const data=structuredClone(current?.data || {});data.measurement_type=kind.value;
    data.sections=[...sections.children].map(row=>{const section=structuredClone(row.saved || {});section.id=row.dataset.id;
      row.querySelectorAll('[data-key]').forEach(el=>{if(!el.closest('[data-bars]'))section[el.dataset.key]=el.type==='number' ? raw(el) : el.value;});
      section.concrete_follows_segment=section.concrete_follows_segment==='1';
      section.bars=[...row.querySelector('[data-bars]').children].map(bg=>{const bar=structuredClone(bg.saved || {});bg.querySelectorAll('[data-key]').forEach(el=>bar[el.dataset.key]=raw(el));return bar;});return section;});
    data.heights={};form.querySelectorAll('[data-height]').forEach(el=>data.heights[el.dataset.height]=raw(el));
    data.far_exclusions=form.querySelector('[data-far-exclusions]').value.split(',').map(x=>x.trim()).filter(Boolean);data.overlap_reviewed=form.querySelector('[data-overlap-reviewed]').checked;
    field('geometry_data').value=JSON.stringify(data);field('inherits_id').disabled=false;
  });
  const selected=records.find(record=>String(record.id)===form.dataset.selectedRecord);
  register.value=selected ? String(selected.id):'';load(selected);
})();
