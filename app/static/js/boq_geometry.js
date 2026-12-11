/* Geometry is evaluated on the server; displays never become authoritative quantities. */
(() => {
  'use strict';
  const form=document.getElementById('boq-geometry-form');
  if (!form) return;
  const records=JSON.parse(document.getElementById('boq-geometry-records').textContent);
  const register=document.getElementById('boq-geometry-select'), sections=document.getElementById('boq-geometry-sections');
  const results=document.getElementById('boq-geometry-results'), inherit=document.getElementById('boq-inherit-element');
  const field=name=>form.elements.namedItem(name), display=value=>value==null ? 'Incomplete' : Number(value).toFixed(2);
  const rawNumbers=new WeakMap();
  function raw(el) {const saved=rawNumbers.get(el);return saved && saved.display===el.value ? saved.raw : el.value;}
  function formatNumber(el) {const value=raw(el), shown=value==='' ? '' : Number(value).toFixed(2);el.value=shown;rawNumbers.set(el,{raw:value,display:shown});}
  form.addEventListener('focusout',event=>{if(event.target.type==='number') formatNumber(event.target);});
  function text(tag,value,parent) {const el=document.createElement(tag);el.textContent=value;parent.append(el);return el;}
  function addSection(saved={}) {
    const row=document.createElement('div');row.className='geometry-section';row.dataset.id=saved.id || Array.from(crypto.getRandomValues(new Uint8Array(16)),b=>b.toString(16).padStart(2,'0')).join('');
    text('p','Section '+row.dataset.id,row);
    const grid=document.createElement('div');grid.className='geometry-grid';row.append(grid);
    function input(name,label,options) {
      const wrap=text('label',label,grid), el=document.createElement(options ? 'select' : 'input');
      el.dataset.key=name;
      if (options) options.forEach(([value,name])=>el.add(new Option(name,value)));
      else if (name!=='classification' && name!=='target') {el.type='number';el.step='any';el.min='0';}
      el.value=saved[name] ?? (name==='count' ? '1' : options ? options[0][0] : '');wrap.append(el);if(el.type==='number') formatNumber(el);return el;
    }
    const operation=input('operation','Operation',[['add','Addition'],['modify','Modify inherited section'],['deduct','Deduction'],['overlap','Declared overlap']]);
    const target=input('target','Inherited section identifier');
    const shape=input('shape','Shape',[['rectangle','Rectangle'],['triangle','Right triangle'],['circle','Circle'],['line','Line']]);
    input('count','Count');input('length_mm','Length / Diameter (mm)');
    const width=input('width_mm','Width (mm)');input('height_mm','Height / Depth (mm)');
    input('height_reference','Use height reference',[['','Entered height / depth'],['floor_to_floor','Floor-to-floor'],['underside_slab','Underside of slab'],['underside_beam','Underside of beam'],['finished_ceiling','Finished ceiling']]);
    input('classification','Area classification');
    const update=()=>{target.parentElement.hidden=operation.value!=='modify';width.parentElement.hidden=['circle','line'].includes(shape.value);};
    operation.addEventListener('change',update);shape.addEventListener('change',update);update();
    const remove=text('button','Remove Section',row);remove.type='button';remove.className='underline mt-2';remove.addEventListener('click',()=>row.remove());
    sections.append(row);
  }
  function render(record) {
    results.replaceChildren();
    if (!record) return;
    text('p','Permanent structural ID: '+record.structural_id+' | Revision '+record.revision,results);
    [['linear','m'],['area','m²'],['volume','m³']].forEach(([metric,unit])=>text('p',unit+': Gross '+display(record.gross[metric])+' | Declared overlap '+display(record.overlap[metric])+' | Deductions '+display(record.deductions[metric])+' | Net '+display(record.net[metric]),results));
    text('p','FAR classified area: '+display(record.far_area)+' m². Exclusions: '+(record.far_exclusions.join(', ') || 'None')+'. Independent of construction quantities.',results);
    record.warnings.forEach(warning=>text('p',warning,results).className='text-amber-900');
    if (record.inherits_id) text('p','Inherited sections: '+record.sections.map(s=>s.id).join(', '),results);
  }
  function load(record) {
    form.reset();sections.replaceChildren();
    field('geometry_id').value=record?.id || '';field('revision').value=record?.revision || '';
    field('label').value=record?.label || '';field('node_id').value=record?.node_id || field('node_id').options[0]?.value || '';
    field('inherits_id').value=record?.inherits_id || '';field('node_id').disabled=Boolean(record);field('inherits_id').disabled=Boolean(record);
    const data=record?.data || {};
    form.querySelectorAll('[data-height]').forEach(el=>{rawNumbers.delete(el);el.value=data.heights?.[el.dataset.height] ?? '';formatNumber(el);});
    form.querySelector('[data-far-exclusions]').value=(data.far_exclusions || []).join(', ');
    form.querySelector('[data-overlap-reviewed]').checked=data.overlap_reviewed===true;
    (data.sections || []).forEach(addSection);if (!record) addSection();
    inherit.hidden=!record;render(record);
  }
  register.addEventListener('change',()=>load(records.find(r=>String(r.id)===register.value)));
  document.getElementById('boq-add-section').addEventListener('click',()=>addSection());
  inherit.addEventListener('click',()=>{const parent=records.find(r=>String(r.id)===register.value);load();sections.replaceChildren();field('inherits_id').value=String(parent.id);field('label').value=parent.label;register.value='';render(parent);});
  field('inherits_id').addEventListener('change',()=>render(records.find(r=>String(r.id)===field('inherits_id').value)));
  form.addEventListener('submit',()=>{
    const data={sections:[...sections.children].map(row=>{const section={id:row.dataset.id};row.querySelectorAll('[data-key]').forEach(el=>section[el.dataset.key]=el.type==='number' ? raw(el) : el.value);return section;}),heights:{},far_exclusions:form.querySelector('[data-far-exclusions]').value.split(',').map(x=>x.trim()).filter(Boolean),overlap_reviewed:form.querySelector('[data-overlap-reviewed]').checked};
    form.querySelectorAll('[data-height]').forEach(el=>data.heights[el.dataset.height]=raw(el));
    field('geometry_data').value=JSON.stringify(data);field('node_id').disabled=false;field('inherits_id').disabled=false;
  });
  load();
})();
