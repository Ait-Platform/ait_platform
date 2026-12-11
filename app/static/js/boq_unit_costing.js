/* Unit-driven activity editor; saved calculations remain authoritative on the server. */
(() => {
  const form = document.getElementById('pboq-costing-form');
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
    const display = n === null || !Number.isFinite(n) ? '' : n.toLocaleString('en-US', {useGrouping:false,minimumFractionDigits:2,maximumFractionDigits:2});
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
  form.querySelectorAll('input[type=number]').forEach(bindNumber);
  form.addEventListener('invalid', event => {const editor=event.target.closest('[data-item-editor]');if(editor) editor.open=true;},true);
  const prices = JSON.parse(document.getElementById('boq-price-descriptions').textContent);
  const specifications = JSON.parse(document.getElementById('boq-specifications').textContent);
  const context = JSON.parse(document.getElementById('boq-spec-context').textContent);
  const byName = new Intl.Collator(undefined,{sensitivity:'base'});
  // Sort option nodes only: IDs, current selections and saved unit values stay intact.
  document.querySelectorAll('#pboq-costing-form select[name$="_unit"],#boq-add-item-form select[name="unit"]').forEach(select => {
    const selected = select.value;
    [...select.options].sort((a,b)=>byName.compare(a.textContent,b.textContent)).forEach(option=>select.append(option));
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
      priceSelect.value = (match || matches[0])?.source_key || '';
      itemCode.value = (match || matches[0])?.code || '';
      setNumber(rate,match ? (match.effective_rate ?? effectiveRate(match)) : '');
      return match || matches[0];
    }
    function updateCapture() {
      const sum = unit.value.toLowerCase() === 'sum';
      qty.closest('label').hidden = sum; qty.required = !sum;
      if (sum) setNumber(qty,'1');
      capture.querySelector('[data-add-rate]').firstChild.textContent = sum ? 'Lump sum amount' : 'Rate';
      const count = ['m','m\u00b2','m\u00b3'].indexOf(unit.value)+1;
      dimensions.hidden = count === 0;
      dimensionInputs.forEach((el,i) => el.closest('label').hidden = i >= count);
      capture.elements.unit_id.value = unit.selectedOptions[0]?.dataset.unitId || '';
      const q = number(precise(qty)), r = number(precise(rate));
      capture.querySelector('output').textContent = q === null || r === null ? '\u2014' : money(q*r);
    }
    description.addEventListener('input', () => {
      lookupDescription();updateCapture();renderChoices(true);
    });
    unit.addEventListener('change', () => {lookupDescription();updateCapture();});
    capture.addEventListener('input',updateCapture);
    capture.querySelector('#boq-use-add-dimensions').addEventListener('click', () => {
      const count = ['m','m\u00b2','m\u00b3'].indexOf(unit.value)+1;
      const values = dimensionInputs.slice(0,count).map(el => number(precise(el)));
      if (!count || values.some(v => v === null || !Number.isFinite(v) || v < 0)) return;
      setNumber(qty,String(values.reduce((a,b) => a*b,1))); updateCapture();
    });
    capture.addEventListener('submit', () => capture.querySelectorAll('input[type=number]').forEach(el => {el.value=precise(el);}));
    updateCapture();
  }
  const amounts = new Map();
  document.querySelectorAll('[data-edit-item]').forEach(button => button.addEventListener('click', () => {
    const editor = form.querySelector(`[data-item-editor="${button.dataset.editItem}"]`);
    editor.open = !editor.open;
  }));
  form.addEventListener('submit', () => {
    form.querySelectorAll('input[type=number]').forEach(el => {el.value = precise(el);});
  });
  form.querySelectorAll('[data-cost-card]').forEach(card => {
    const prefix = card.dataset.prefix;
    const field = name => form.elements[prefix + name];
    const value = name => number(precise(field(name)));
    const mode = field('quantity_mode');
    const unit = field('unit');
    const cells = card.querySelectorAll('[data-cost-field]');
    const summary = document.createElement('div');
    summary.dataset.costSummary = '';
    const remove = cells[7].querySelector('button');
    summary.append(cells[6], cells[7], remove);
    card.append(summary);
    const advanced = document.createElement('details');
    advanced.innerHTML = '<summary>Calculation options</summary>';
    advanced.open = mode.value !== 'manual';
    cells[3].append(advanced);
    const advancedToggle = advanced;
    advanced.addEventListener('toggle', refresh);
    card.querySelectorAll('input[name],select[name]').forEach(el => {
      if (!el.hasAttribute('aria-label')) el.setAttribute('aria-label', el.name.slice(prefix.length).replaceAll('_', ' '));
    });
    const picker = card.querySelector('[data-spec-picker]');
    const search = card.querySelector('[data-spec-search]');
    const custom = card.querySelector('[data-custom-spec]');
    const customInput = card.querySelector('[data-custom-input]');
    function fillSpecifications() {
      const current = field('description').value;
      const matches = prices.filter(p => p.trade === context.category).map(p => p.description);
      matches.push(...specifications.filter(p => p.category === context.category && p.activity_code === context.code && p.unit === unit.value).map(p => p.description));
      const options = [...new Set(matches)];
      if (current && !options.includes(current)) options.unshift(current);
      picker.replaceChildren(new Option('Select description / specification', ''));
      options.sort(byName.compare).filter(text => text.toLowerCase().includes(search.value.toLowerCase())).forEach(text => picker.add(new Option(text, text)));
      picker.add(new Option('+ Custom', '__custom__'));
      picker.value = [...picker.options].some(opt => opt.value === current) ? current : '';
    }
    search.addEventListener('input', fillSpecifications);
    picker.addEventListener('change', () => {
      const isCustom = picker.value === '__custom__';
      custom.hidden = !isCustom;
      customInput.required = isCustom;
      if (isCustom) {customInput.value = ''; customInput.focus();}
      field('description').value = isCustom ? '' : picker.value;
      const selectedPrice = prices.find(p=>p.description===picker.value && p.unit===unit.value);
      if (selectedPrice) {
        field('price_list_source').value=selectedPrice.source_key;
        setNumber(field('combined_rate'),selectedPrice.effective_rate ?? selectedPrice.combined_rate);
        form.querySelectorAll(`input[name="${prefix}rate_mode"]`).forEach(r=>r.checked=r.value==='combined');
      }

    });
    customInput.addEventListener('input', () => {field('description').value = customInput.value;});
    unit.addEventListener('change', fillSpecifications);
    fillSpecifications();
    const pricePicker = card.querySelector('.pboq-pl-picker');
    if (pricePicker) pricePicker.addEventListener('change', () => {
      const opt = pricePicker.selectedOptions[0];
      if (!opt.value) return;
      field('price_list_source').value = opt.value;
      field('description').value = opt.dataset.description || field('description').value;
      if (unit.value !== opt.dataset.unit) mode.value = 'manual';
      if (![...unit.options].some(o => o.value === opt.dataset.unit)) unit.add(new Option(opt.dataset.unit,opt.dataset.unit));
      unit.value = opt.dataset.unit;
      fillSpecifications();
      form.querySelectorAll(`input[name="${prefix}rate_mode"]`).forEach(r => {r.checked = r.value === opt.dataset.rateMode;});
      setNumber(field('combined_rate'), opt.dataset.combined);
      setNumber(field('material_rate'), opt.dataset.mat);
      setNumber(field('labour_rate'), opt.dataset.lab);
      refresh();
    });
    const calculator = document.createElement('details');
    calculator.innerHTML = '<summary>Optional dimensional calculator</summary>' +
      ['Length', 'Width', 'Height / depth'].map((label, i) => `<label class="block">${label} (m)<input data-dimension="${i}" type="number" step="any" min="0" class="pboq-input w-full rounded p-2"></label>`).join('') +
      '<button type="button" class="rounded border p-2">Use calculated quantity</button>';
    cells[2].after(calculator);
    const dims = calculator.querySelectorAll('input');
    dims.forEach(el => {
      el.addEventListener('input', () => {rawNumbers.delete(el); el.dataset.boqRaw = el.value; el.dataset.boqDisplay = el.value;});
      el.addEventListener('blur', () => formatNumber(el));
    });
    calculator.querySelector('button').addEventListener('click', () => {
      const count = unit.value === 'm' ? 1 : unit.value === 'm²' ? 2 : 3;
      const values = [...dims].slice(0, count).map(el => number(precise(el)));
      if (values.some(v => v === null || !Number.isFinite(v) || v < 0)) return;
      setNumber(field('manual_quantity'), String(values.reduce((a,b) => a*b, 1)));
      mode.value = 'manual';
      refresh();
    });
    function quantity() {
      if (mode.value === 'manual') return value('manual_quantity');
      const rows = measurements.filter(m => !field('measurement_id').value || String(m.id) === field('measurement_id').value);
      const l = value('extra_length_m'), w = value('extra_width_m'), h = value('extra_height_m');
      if (mode.value === 'activity_dimensions' && !rows.length) {
        const ds = [l,w,h].filter(v => v !== null);
        return ds.length ? ds.reduce((a,b) => a*b,1) : null;
      }
      const qs = rows.map(m => {
        const lin = number(m.linear), area = number(m.area), vol = number(m.volume);
        if (mode.value === 'linear') return lin;
        if (mode.value === 'area') return area;
        if (mode.value === 'volume') return vol;
        if (mode.value === 'volume_allowance') return vol === null || !(value('allowance_factor') > 0) ? null : vol * value('allowance_factor');
        if (mode.value === 'surface_sides') {
          const height = h ?? number(m.height), sides = value('sides_count');
          return lin === null || height === null || !(sides > 0) ? null : lin * height * sides;
        }
        const linear = l === null ? lin : number(m.quantity) * l;
        return linear === null ? null : linear * (w ?? number(m.width) ?? 1) * (h ?? number(m.height) ?? 1);
      }).filter(v => v !== null);
      return qs.length ? qs.reduce((a,b) => a+b,0) : null;
    }
    function refresh() {
      const spatial = ['m','m²','m³'].includes(unit.value), sum = unit.value.toLowerCase() === 'sum';
      const manual = mode.value === 'manual';
      calculator.hidden = !spatial;
      dims.forEach((el,i) => el.parentElement.hidden = i >= (unit.value === 'm' ? 1 : unit.value === 'm²' ? 2 : 3));
      // Existing non-manual records retain their source until the user chooses direct entry.
      cells[1].hidden = manual && !advancedToggle.open;
      cells[4].hidden = manual;
      const materialRelevant = ['m','m\u00b2','m\u00b3','kg','t','Bags','Litres'].includes(unit.value) || mode.value === 'volume_allowance' ||
        (form.querySelector(`input[name="${prefix}rate_mode"]:checked`)?.value === 'split' && value('material_rate') > 0);
      cells[0].querySelector('[data-material-group]').hidden = !materialRelevant;
      advanced.hidden = false;
      cells[5].querySelector('.boq-field-label').textContent = sum ? 'Lump sum amount' : 'Rate';
      field('measurement_id').hidden = manual;
      ['allowance_factor','sides_count','extra_length_m','extra_width_m','extra_height_m','manual_quantity'].forEach(name => {
        let show = name === 'manual_quantity' ? manual && !sum :
          name === 'allowance_factor' ? mode.value === 'volume_allowance' :
          name === 'sides_count' ? mode.value === 'surface_sides' :
          mode.value === 'activity_dimensions' || (name === 'extra_height_m' && mode.value === 'surface_sides');
        field(name).closest('label').hidden = !show;
      });
      cells[2].hidden = sum && manual || ![...cells[2].querySelectorAll('label')].some(el => !el.hidden);
      const split = form.querySelector(`input[name="${prefix}rate_mode"]:checked`)?.value === 'split';
      field('combined_rate').hidden = split;
      field('combined_rate').placeholder = sum ? 'Lump sum amount' : 'Rate';
      field('material_rate').parentElement.hidden = !split;
      let qty = quantity();
      if (sum && manual) qty = 1;
      const rate = split ? (value('material_rate') === null && value('labour_rate') === null ? null : (value('material_rate') ?? 0) + (value('labour_rate') ?? 0)) : value('combined_rate');
      const status = cells[7].querySelector('span');
      if (status) status.textContent = qty === null ? 'Quantity required' : rate === null ? 'Unpriced' : 'Priced';
      const shared = document.getElementById('boq-shared-measurements');
      if (shared) shared.hidden = ![...form.querySelectorAll('[data-cost-card]')].some(row => {
        const p = row.dataset.prefix;
        return ['m','m\u00b2','m\u00b3'].includes(form.elements[p+'unit'].value) || form.elements[p+'quantity_mode'].value !== 'manual';
      });
      card.querySelector('[data-quantity-output]').textContent = qty === null ? '—' : qty.toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});
      card.querySelector('[data-amount-output]').textContent = qty === null || rate === null ? '\u2014' : (qty*rate).toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});
      const itemId = card.querySelector('[name="cost_item_id[]"]').value;
      const row = document.querySelector(`[data-captured-id="${itemId}"]`);
      if (row) {
        row.querySelector('[data-edit-item]').textContent = field('description').value || context.name || context.code;
        row.querySelector('[data-item-unit]').textContent = unit.value;
        row.querySelector('[data-item-qty]').textContent = card.querySelector('[data-quantity-output]').textContent;
        row.querySelector('[data-item-rate]').textContent = rate === null ? '\u2014' : rate.toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});
        row.querySelector('[data-item-total]').textContent = card.querySelector('[data-amount-output]').textContent;
      }
      amounts.set(itemId,qty === null || rate === null ? 0 : qty*rate);
      const activityTotal = document.getElementById('boq-captured-total');
      if (activityTotal) activityTotal.textContent = [...amounts.values()].reduce((a,b)=>a+b,0).toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});

    }
    unit.addEventListener('change', () => {mode.value = 'manual'; if (unit.value.toLowerCase() === 'sum') setNumber(field('manual_quantity'), '1'); refresh();});
    form.addEventListener('input', refresh);
    form.addEventListener('change', refresh);
    form.addEventListener('submit', () => {if (unit.value.toLowerCase() === 'sum' && mode.value === 'manual') field('manual_quantity').value = '1';});
    refresh();
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', refresh, {once:true});
  });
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
