/* Unit-driven activity editor; saved calculations remain authoritative on the server. */
(() => {
  const form = document.getElementById('boq-add-item-form');
  if (!form) return;
  const measurements = JSON.parse(document.getElementById('boq-unit-measurements').textContent);
  const number = value => value === '' || value == null || value === 'None' ? null : Number(value);
  // Format presentation only: untouched saved values and derived products keep their full precision.
  const rawNumbers = new WeakMap();
  const precise = el => {
    const saved = rawNumbers.get(el);
    if (!saved || el.value !== saved.display) return el.value;
    return saved.raw;
  };
  const formatNumber = el => {
    const raw = precise(el), n = number(raw);
    const digits=el.name==='quantity'&&form.elements.unit.value==='m\u00b3'?3:2;
    const display = n === null || !Number.isFinite(n) ? '' : n.toLocaleString('en-US', {useGrouping:false,minimumFractionDigits:digits,maximumFractionDigits:digits});
    el.value = display;
    rawNumbers.set(el, {raw, display});
    el.dataset.boqRaw = raw; el.dataset.boqDisplay = display;
  };
  const setNumber = (el, raw) => {el.value = raw === 'None' ? '' : raw ?? ''; rawNumbers.delete(el); formatNumber(el);};
  const bindNumber = el => {
    el.step = 'any';
    formatNumber(el);
    el.addEventListener('input', () => {rawNumbers.delete(el); el.dataset.boqRaw = el.value; el.dataset.boqDisplay = el.value;});
    el.addEventListener('blur', () => formatNumber(el));
  };

  const prices = JSON.parse(document.getElementById('boq-price-descriptions').textContent);
  const specifications = JSON.parse(document.getElementById('boq-specifications').textContent);
  const context = JSON.parse(document.getElementById('boq-spec-context').textContent);
  const byName = new Intl.Collator(undefined,{sensitivity:'base'});
  // Sort option nodes only: IDs, current selections and saved unit values stay intact.
  document.querySelectorAll('#pboq-costing-form select[name$="_unit"],#boq-add-item-form select[name="unit"]').forEach(select => {
    const selected = select.value;
    [...select.options].filter(option=>option.value).sort((a,b)=>byName.compare(a.textContent,b.textContent)).forEach(option=>select.append(option));
    select.value = selected;
  });
  const capture = document.getElementById('boq-add-item-form');
  if (capture) {
    const priceSelect = capture.elements.price_list_source;
    const description = capture.elements.description;
    const itemCode = capture.elements.item_code;
    const unit = capture.elements.unit, qty = capture.elements.quantity, rate = capture.elements.rate;
    const dimensions = capture.querySelector('#boq-add-dimensions');
    const dimensionInputs = [...dimensions.querySelectorAll('input')];
    const items = JSON.parse(document.getElementById('boq-edit-items').textContent);
    const addAction = capture.action;
    const submit = capture.querySelector('[data-capture-submit]');
    const cancel = capture.querySelector('[data-cancel-edit]');
    const advanced = capture.querySelector('#boq-edit-calculations');
    const field = name => capture.elements[name];
    const value = name => number(precise(field(name)));
    let editing = null, saving = false, needsReload = false;
    const captureArea = document.getElementById('boq-blue-capture');
    const register = document.getElementById('boq-item-register');
    const addButton = document.getElementById('boq-add-item');
    const error = document.getElementById('boq-capture-error');
    const showCapture = () => {register.hidden=true;captureArea.hidden=false;cancel.hidden=false;error.hidden=true;description.focus();};
    const showRegister = () => {captureArea.hidden=true;register.hidden=false;error.hidden=true;document.dispatchEvent(new Event('boq-capture-clean'));addButton.focus();};
    capture.querySelectorAll('input[type=number]').forEach(bindNumber);
    const effectiveRate = p => p.rate_mode === 'split' ?
      (number(p.material_rate) === null && number(p.labour_rate) === null ? null : (number(p.material_rate) ?? 0) + (number(p.labour_rate) ?? 0)) : number(p.combined_rate);
    const money = n => n === null ? 'Unpriced' : n.toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});
    const normalise = value => value.trim().replace(/\s+/g,' ').toLowerCase();
    const choices = capture.querySelector('[role="listbox"]');
    const toggle = capture.querySelector('[data-description-toggle]');
    const picker = capture.querySelector('.boq-description-picker');
    const names = [...new Map(prices.map(p=>[normalise(p.description),p.description])).values()].sort(byName.compare);
    let active = -1;
    function closeChoices() {
      choices.hidden = true;active = -1;
      description.setAttribute('aria-expanded','false');toggle.setAttribute('aria-expanded','false');
      description.removeAttribute('aria-activedescendant');
    }
    function choose(name) {
      description.value = name;
      description.dispatchEvent(new Event('input',{bubbles:true}));
      description.focus();closeChoices();
    }
    function renderChoices(filtered) {
      const query = filtered ? normalise(description.value) : '';
      choices.replaceChildren();active = -1;description.removeAttribute('aria-activedescendant');
      names.filter(name=>normalise(name).includes(query)).forEach((name,i)=>{
        const option = document.createElement('li');
        option.id = `boq-description-option-${i}`;option.role = 'option';option.textContent = name;
        option.setAttribute('aria-selected','false');
        option.addEventListener('pointerdown',event=>event.preventDefault());
        option.addEventListener('click',()=>choose(name));choices.append(option);
      });
      if (!choices.children.length) {
        const empty = document.createElement('li');empty.textContent = 'No matching descriptions. Enter a new description to add it.';
        empty.setAttribute('role','presentation');choices.append(empty);
      }
      choices.hidden = false;
      description.setAttribute('aria-expanded','true');toggle.setAttribute('aria-expanded','true');
    }
    toggle.addEventListener('click',()=>{
      const wasOpen = !choices.hidden;
      description.focus();
      if (wasOpen) closeChoices();else renderChoices(false);
    });
    description.addEventListener('keydown',event=>{
      if (event.key === 'Escape') {event.preventDefault();closeChoices();return;}
      if (event.key === 'Tab') {closeChoices();return;}
      if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
        event.preventDefault();if (choices.hidden) renderChoices(false);
        const options = [...choices.querySelectorAll('[role="option"]')];
        if (!options.length) return;
        active = active < 0 ? (event.key === 'ArrowDown' ? 0 : options.length-1) : (active + (event.key === 'ArrowDown' ? 1 : -1) + options.length) % options.length;
        options.forEach((option,i)=>option.setAttribute('aria-selected',String(i===active)));
        description.setAttribute('aria-activedescendant',options[active].id);
        options[active].scrollIntoView({block:'nearest'});
      } else if (event.key === 'Enter' && !choices.hidden && active >= 0) {
        event.preventDefault();choose(choices.querySelectorAll('[role="option"]')[active].textContent);
      }
    });
    document.addEventListener('pointerdown',event=>{if (!picker.contains(event.target)) closeChoices();});
    picker.addEventListener('focusout',event=>{if (!picker.contains(event.relatedTarget)) closeChoices();});
    function lookupDescription() {
      const matches = prices.filter(p=>normalise(p.description)===normalise(description.value));
      const match = matches.find(p=>p.unit===unit.value);
      priceSelect.value = match?.source_key || '';
      itemCode.value = editing ? editing.item_code || '' : (match || matches[0])?.code || '';
      setNumber(rate,match ? (match.effective_rate ?? effectiveRate(match)) : '');
      return match || matches[0];
    }
    function quantity() {
      const mode = field('quantity_mode').value;
      if (!editing || mode === 'manual') return value('quantity');
      const rows = measurements.filter(m=>!field('measurement_id').value || String(m.id)===field('measurement_id').value);
      const l=value('extra_length_m'),w=value('extra_width_m'),h=value('extra_height_m');
      if (mode === 'activity_dimensions' && !rows.length) {
        const dims=[l,w,h].filter(v=>v!==null);
        return dims.length ? dims.reduce((a,b)=>a*b,1) : null;
      }
      const quantities=rows.map(m=>{
        const lin=number(m.linear),area=number(m.area),vol=number(m.volume);
        if (mode==='linear') return lin;
        if (mode==='area') return area;
        if (mode==='volume') return vol;
        if (mode==='volume_allowance') return vol===null || !(value('allowance_factor')>0) ? null : vol*value('allowance_factor');
        if (mode==='surface_sides') {
          const height=h ?? number(m.height),sides=value('sides_count');
          return lin===null || height===null || !(sides>0) ? null : lin*height*sides;
        }
        const linear=l===null ? lin : number(m.quantity)*l;
        return linear===null ? null : linear*(w ?? number(m.width) ?? 1)*(h ?? number(m.height) ?? 1);
      }).filter(v=>v!==null);
      return quantities.length ? quantities.reduce((a,b)=>a+b,0) : null;
    }
    const geometryOptions=JSON.parse(document.getElementById('boq-geometry-options')?.textContent || '[]');
    const metricForUnit=()=>({'m':'linear','m\u00b2':'area','m\u00b3':'volume'})[unit.value];
    let manualMeasurementChoice=false,autoMeasurement=false,measureSignature='',elementSource='';
    const quantitiesFor=g=>({...g?.foundation?.quantities,...Object.fromEntries(Object.entries(g?.segment_activities?.quantities || {}).filter(([,q])=>String(q.activity_id)===String(context.id)))});
    const compatible=(key,q)=>q.unit===unit.value || q.unit==='kg' && unit.value==='t';
    function suggestedQuantity(){
      if(/\b(hire|tlb|bobcat|plant rental)\b/.test(description.value.toLowerCase()))return '';
      if(/blinding/.test(description.value.toLowerCase()))return '';
      const captured='activity_'+context.id;
      if(geometryOptions.some(g=>quantitiesFor(g)[captured]))return captured;
      if(/blinding/.test(description.value.toLowerCase()))return ''; // Separate layer dimensions have not been captured.
      const purpose=name=>/column bases?/.test(name) ? 'base':/trench|strip foot/.test(name) ? 'trench':'';
      const scope=purpose(description.value.toLowerCase()) || purpose((context.name || '').toLowerCase());
      const rules=[['backfill',/backfill/],['formwork',/formwork|shutter/],['reinforcement',/reinforc|steel|rebar/],
        ['concrete',/concrete/],['excavation',/excavat/]];
      for(const name of [description.value,context.name]){
        const matches=rules.filter(([,pattern])=>pattern.test((name || '').toLowerCase()));
        if(matches.length>1)return '';
        if(matches.length===1)return (scope ? scope+'_':'')+matches[0][0];
      }
      if(scope==='base' && unit.value==='Each')return 'bases';
      return '';
    }
    function measurementControls(){
      const control=capture.querySelector('#boq-capture-measurements');if(!control)return;
      const source=field('geometry_id'),selector=field('geometry_quantity'),signature=description.value+'|'+unit.value;
      if(signature!==measureSignature){manualMeasurementChoice=false;measureSignature=signature;}
      const available=geometryOptions.filter(g=>metricForUnit() || Object.entries(quantitiesFor(g)).some(([key,q])=>compatible(key,q)));
      const previous=source.value;
      [...source.options].slice(1).forEach(o=>o.remove());
      available.forEach(g=>source.add(new Option(g.label,String(g.id))));
      if(previous && !available.some(g=>String(g.id)===previous) && editing?.geometry_id){const old=geometryOptions.find(g=>String(g.id)===previous);if(old)source.add(new Option(old.label,previous));}
      source.value=previous;
      const suggested=suggestedQuantity();
      if(!editing && !manualMeasurementChoice){
        const matches=available.filter(g=>quantitiesFor(g)[suggested] && compatible(suggested,quantitiesFor(g)[suggested]));
        if(matches.length===1){source.value=String(matches[0].id);selector.dataset.autoQuantity=suggested;autoMeasurement=true;}else if(autoMeasurement){source.value='';autoMeasurement=false;}
      }
      if(!editing && /\b(hire|tlb|bobcat)\b/.test(description.value.toLowerCase())){source.value='';autoMeasurement=false;}
      const g=geometryOptions.find(g=>String(g.id)===source.value),oldKey=selector.dataset.autoQuantity || selector.value;
      selector.replaceChildren();if(metricForUnit())selector.add(new Option('Measured geometry',''));
      Object.entries(quantitiesFor(g)).filter(([key,q])=>compatible(key,q)).forEach(([key,q])=>selector.add(new Option(q.label,key)));
      if([...selector.options].some(o=>o.value===oldKey))selector.value=oldKey;
      delete selector.dataset.autoQuantity;
      if(g?.capture_source)selector.value='';
      const elements=field('geometry_elements[]');
      if(elements){
        const identity=source.value+'|'+(editing?.id||'new');
        if(identity!==elementSource){const selected=new Set(editing?.geometry_elements||[]);elements.replaceChildren();for(const item of g?.elements||[]){const option=new Option(item.reference+(item.operation==='add'?'':' / '+item.operation),item.id);option.selected=selected.has(item.id);elements.add(option);}elementSource=identity;}
        if(selector.value)for(const option of elements.options)option.selected=false;
        elements.closest('label').hidden=Boolean(selector.value)||!g?.elements?.length;
      }
      selector.closest('label').hidden=!Object.keys(quantitiesFor(g)).length;
      control.hidden=!available.length || (!metricForUnit() && !suggested && !editing?.geometry_id) || /\b(hire|tlb|bobcat)\b/.test(description.value.toLowerCase());
      if(source.value)control.open=true;
      if(g?.capture_source)selector.value='';
    }
    function selectedMeasurement(){
      const g=geometryOptions.find(g=>String(g.id)===field('geometry_id')?.value);if(!g)return null;
      const key=field('geometry_quantity')?.value,q=key ? quantitiesFor(g)[key] : null;
      const identifiers=[...(field('geometry_elements[]')?.selectedOptions||[])].map(option=>option.value);
      if(g.capture_source&&!identifiers.length)return {quantity:null,overlap:null,warnings:['Select the measured elements for this Item.']};
      if(identifiers.length){
        const metric=metricForUnit(),chosen=g.elements.filter(item=>identifiers.includes(item.id));let gross=0,deductions=0,overlap=0;
        for(const item of chosen){const amount=item.quantities[metric];if(amount==null)return {quantity:null,overlap:null,warnings:[item.reference+': missing '+unit.value+' measurements.']};const number=Number(amount);if(item.operation==='deduct')deductions+=number;else if(item.operation==='overlap')overlap+=number;else gross+=number;}
        const net=field('geometry_basis').value==='net';
        if(net&&g.data.overlap_reviewed!==true)return {quantity:null,overlap:null,warnings:['Net quantity needs confirmed overlap measurements in Project Setup.']};
        const quantity=net?gross-deductions-overlap:gross;
        return {quantity:quantity>=0?quantity:null,overlap:g.data.overlap_reviewed===true?overlap:null,warnings:quantity<0?['Deductions exceed the selected gross quantity.']:g.capture_source?['Gross quantity; overlap relationships are not established.']:[]};
      }
      const metric=metricForUnit(),factor=q?.unit==='kg' && unit.value==='t' ? .001:1;
      const get=basis=>{const value=q ? (compatible(key,q) ? q[basis]:null):metric ? g[basis][metric]:null;return value==null ? null:Number(value)*factor;};
      return {quantity:get(field('geometry_basis').value),overlap:get('overlap'),warnings:q ? q.warnings:g.warnings};
    }
    function updateCapture() {
      measurementControls();
      const rateStatus=capture.querySelector('[data-rate-status]');if(rateStatus)rateStatus.textContent=priceSelect.value?'Unified Price List rate':'Provisional rate';
      const linked=Boolean(field('geometry_id')?.value);
      const manual=!linked && (!editing || field('quantity_mode').value==='manual');
      const sum=unit.value.toLowerCase()==='sum' && manual;
      qty.closest('label').hidden=sum;qty.required=manual && !sum;qty.readOnly=!manual;
      if (sum) setNumber(qty,'1');
      capture.querySelector('[data-add-rate]').firstChild.textContent=sum ? 'Lump sum amount' : 'Rate';
      const count=['m','m\u00b2','m\u00b3'].indexOf(unit.value)+1;
      dimensions.hidden=count===0 || linked;
      dimensionInputs.forEach((el,i)=>el.closest('label').hidden=i>=count);
      capture.elements.unit_id.value=unit.selectedOptions[0]?.dataset.unitId || '';
      advanced.hidden=!editing || linked || (manual && field('rate_mode').value!=='split' && count===0);
      field('measurement_id').closest('label').hidden=manual;
      capture.querySelectorAll('[data-parameter]').forEach(label=>{
        const name=label.dataset.parameter,mode=field('quantity_mode').value;
        label.hidden=name==='allowance_factor' ? mode!=='volume_allowance' : name==='sides_count' ? mode!=='surface_sides' : mode!=='activity_dimensions' && !(name==='extra_height_m' && mode==='surface_sides');
      });
      const split=editing && field('rate_mode').value==='split';
      capture.querySelectorAll('[data-split-rate]').forEach(label=>label.hidden=!split);
      if (split) setNumber(rate,value('material_rate')===null && value('labour_rate')===null ? '' : String((value('material_rate') ?? 0)+(value('labour_rate') ?? 0)));
      const q=linked ? selectedMeasurement()?.quantity ?? null : quantity();
      const geometryWarning=capture.querySelector('[data-geometry-warning]');
      if (geometryWarning) {
        const selected=selectedMeasurement();
        geometryWarning.textContent=selected ? 'Overlap: '+(selected.overlap==null ? 'incomplete':money(selected.overlap)+' '+unit.value)+'. '+selected.warnings.join(' ') : '';
      }
      if (!manual) setNumber(qty,q===null ? '' : String(q));
      const r=number(precise(rate));
      capture.querySelector('output').textContent=q===null || r===null ? '\u2014' : money(q*r);
      const shared=document.getElementById('boq-shared-measurements');
      if (shared) shared.hidden=!editing || linked || (count===0 && manual);
    }
    description.addEventListener('input', () => {
      lookupDescription();updateCapture();renderChoices(true);
    });
    unit.addEventListener('change', () => {lookupDescription();updateCapture();});
    capture.addEventListener('input',event=>{
      if(event.target===field('geometry_id') || event.target===field('geometry_quantity'))return;
      if (editing && event.target===rate) field('rate_mode').value='combined';
      updateCapture();
    });
    advanced.addEventListener('change',updateCapture);
    field('geometry_id')?.addEventListener('change',()=>{manualMeasurementChoice=true;autoMeasurement=false;field('geometry_quantity').dataset.autoQuantity=suggestedQuantity();updateCapture();});
    field('geometry_quantity')?.addEventListener('change',()=>{for(const option of field('geometry_elements[]')?.options||[])option.selected=false;manualMeasurementChoice=true;autoMeasurement=false;updateCapture();});
    field('geometry_basis')?.addEventListener('change',updateCapture);
    field('geometry_elements[]')?.addEventListener('change',()=>{if(field('geometry_quantity'))field('geometry_quantity').value='';manualMeasurementChoice=true;updateCapture();});
    capture.querySelector('[data-select-all-elements]')?.addEventListener('click',()=>{for(const option of field('geometry_elements[]').options)option.selected=true;field('geometry_quantity').value='';manualMeasurementChoice=true;updateCapture();});
    capture.querySelector('#boq-use-add-dimensions').addEventListener('click', () => {
      const count = ['m','m\u00b2','m\u00b3'].indexOf(unit.value)+1;
      const values = dimensionInputs.slice(0,count).map(el => number(precise(el)));
      if (!count || values.some(v => v === null || !Number.isFinite(v) || v < 0)) return;
      field('quantity_mode').value='manual';setNumber(qty,String(values.reduce((a,b) => a*b,1)));updateCapture();
    });
    function clearPayload() {capture.querySelectorAll('[data-edit-payload]').forEach(el=>el.remove());}
    function resetCapture() {
      editing=null;manualMeasurementChoice=false;autoMeasurement=false;measureSignature='';clearPayload();capture.reset();capture.action=addAction;
      capture.querySelectorAll('input[type=number]').forEach(el=>{rawNumbers.delete(el);formatNumber(el);});
      field('editing_item_id').value='';priceSelect.value='';submit.textContent='Save';cancel.hidden=false;advanced.open=false;
      closeChoices();updateCapture();
    }
    document.querySelectorAll('[data-edit-item]').forEach(button=>button.addEventListener('click',()=>{
      const item=items.find(item=>String(item.id)===button.dataset.editItem);
      if (!item) return;
      resetCapture();editing=item;elementSource='';capture.action=capture.dataset.saveUrl;
      if (field('geometry_id')) {field('geometry_id').value=item.geometry_id || '';field('geometry_basis').value=item.geometry_basis || 'gross';field('geometry_quantity').dataset.autoQuantity=item.geometry_quantity_key || '';}
      field('editing_item_id').value=String(item.id);itemCode.value=item.item_code || '';
      description.value=item.description || item.activity_name || '';priceSelect.value=item.price_list_source || '';
      if (![...unit.options].some(option=>option.value===item.unit)) unit.add(new Option(item.unit,item.unit));
      unit.value=item.unit;
      field('quantity_mode').value=item.quantity_mode || 'manual';field('rate_mode').value=item.rate_mode || 'combined';
      field('measurement_id').value=item.measurement_id || '';field('material_spec').value=item.material_spec || '';
      ['allowance_factor','sides_count','extra_length_m','extra_width_m','extra_height_m','material_rate','labour_rate'].forEach(name=>setNumber(field(name),item[name] ?? ''));
      setNumber(qty,item.manual_quantity ?? item.computed_qty ?? '');
      setNumber(rate,item.effective_rate ?? item.combined_rate ?? '');
      submit.textContent='Save Changes';cancel.hidden=false;advanced.open=field('quantity_mode').value!=='manual';
      updateCapture();showCapture();capture.scrollIntoView({block:'nearest'});
    }));
    addButton.addEventListener('click',()=>{resetCapture();showCapture();});
    cancel.addEventListener('click',()=>{if(saving)return;if(needsReload){document.dispatchEvent(new Event('boq-capture-clean'));window.location.reload();return;}resetCapture();showRegister();});
    capture.addEventListener('keydown',event=>{
      if(event.key==='Enter' && event.target.matches('input')) event.preventDefault();
    });
    capture.addEventListener('submit',async event=>{
      event.preventDefault();
      if(saving)return;
      clearPayload();
      if (editing) {
        const values={description:description.value,unit:unit.value,quantity_mode:field('quantity_mode').value,measurement_id:field('measurement_id').value,
          manual_quantity:field('quantity_mode').value==='manual' ? precise(qty) : editing.manual_quantity ?? '',
          rate_mode:field('rate_mode').value,combined_rate:field('rate_mode').value==='combined' ? precise(rate) : editing.combined_rate ?? '',
          price_list_source:priceSelect.value,material_spec:field('material_spec').value};
        ['allowance_factor','sides_count','extra_length_m','extra_width_m','extra_height_m','material_rate','labour_rate'].forEach(name=>values[name]=precise(field(name)));
        const addHidden=(name,value)=>{const el=document.createElement('input');el.type='hidden';el.name=name;el.value=value;el.dataset.editPayload='';capture.append(el);};
        addHidden('cost_item_id[]',String(editing.id));
        Object.entries(values).forEach(([name,value])=>addHidden(`item_${editing.id}_${name}`,value));
      }
      capture.querySelectorAll('input[type=number]').forEach(el=>{el.value=precise(el);});
      const payload = new FormData(capture);
      saving=true;submit.disabled=true;cancel.disabled=true;error.hidden=true;
      const processing=window.BOQProcessing?.begin('saving');
      let uncertain=false, confirmed=false;
      try {
        const response=await fetch(capture.action,{method:'POST',body:payload,credentials:'same-origin',headers:{'X-Boq-Capture':'1','Accept':'application/json'}});
        if(response.ok && !response.redirected && response.headers.get('content-type')?.includes('application/json')) {
          const result=await response.json();
          if(result.saved && result.redirect) {confirmed=true;document.dispatchEvent(new Event('boq-capture-clean'));window.location.assign(result.redirect);return;}
        }
        if(response.ok || response.redirected || response.status>=500) {
          uncertain=true;
          throw new Error('Save could not be confirmed. Reopen Item Costing to check the register before trying again.');
        }
        let detail='';
        if(response.headers.get('content-type')?.includes('application/json')) {
          const body=await response.json();
          detail=[body.description,body.message,body.error].find(value=>typeof value==='string') || '';
        } else {
          const body=new DOMParser().parseFromString(await response.text(),'text/html');
          detail=body.querySelector('p')?.textContent?.trim();
        }
        throw new Error(detail || 'Save failed. Review your entries and try again.');
      } catch(failure) {
        if(failure instanceof TypeError) uncertain=true;
        error.textContent=uncertain ? 'Save could not be confirmed. Reopen Item Costing to check the register before trying again.' : failure.message;
        error.hidden=false;error.tabIndex=-1;error.focus();
        document.dispatchEvent(new Event('boq-capture-dirty'));
        capture.querySelectorAll('input[type=number]').forEach(formatNumber);
      } finally {
        window.BOQProcessing?.end(processing);
        needsReload=uncertain;saving=confirmed;submit.disabled=uncertain || confirmed;cancel.disabled=confirmed;
      }
    });
    updateCapture();
  }
  function formatSharedMeasurements() {
    const shared = document.getElementById('boq-shared-measurements');
    if (!shared) return;
    const initialise = () => shared.querySelectorAll('input[type=number]').forEach(el => {
      if (rawNumbers.has(el)) return;
      el.step = 'any'; el.min = '0';
      formatNumber(el);
      el.addEventListener('input', () => {rawNumbers.delete(el); el.dataset.boqRaw = el.value; el.dataset.boqDisplay = el.value;});
      el.addEventListener('blur', () => formatNumber(el));
    });
    initialise();
    shared.querySelector('#pboq-add-meas-row')?.addEventListener('click', initialise);
    const sharedForm = shared.querySelector('#pboq-measurements-form');
    if (sharedForm) sharedForm.addEventListener('submit', () => {
      sharedForm.querySelectorAll('input[type=number]').forEach(el => {el.value = precise(el);});
    });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', formatSharedMeasurements, {once:true});
  else formatSharedMeasurements();
})();
