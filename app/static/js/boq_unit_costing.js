/* Unit-driven activity editor; saved calculations remain authoritative on the server. */
(() => {
  const form = document.getElementById('pboq-costing-form');
  if (!form) return;
  const measurements = JSON.parse(document.getElementById('boq-unit-measurements').textContent);
  const number = value => value === '' || value == null || value === 'None' ? null : Number(value);
  form.querySelectorAll('[data-cost-card]').forEach(card => {
    const prefix = card.dataset.prefix;
    const field = name => form.elements[prefix + name];
    const value = name => number(field(name).value);
    const mode = field('quantity_mode');
    const unit = field('unit');
    const cells = card.querySelectorAll('td');
    const advanced = document.createElement('label');
    advanced.className = 'block text-sm';
    advanced.innerHTML = '<input type="checkbox"> Advanced linked calculation';
    const advancedToggle = advanced.querySelector('input');
    advancedToggle.checked = mode.value !== 'manual';
    cells[3].append(advanced);
    advancedToggle.addEventListener('change', refresh);
    card.querySelectorAll('input[name],select[name]').forEach(el => {
      if (!el.hasAttribute('aria-label')) el.setAttribute('aria-label', el.name.slice(prefix.length).replaceAll('_', ' '));
    });
    const calculator = document.createElement('details');
    calculator.innerHTML = '<summary>Optional dimensional calculator</summary>' +
      ['Length', 'Width', 'Height / depth'].map((label, i) => `<label class="block">${label} (m)<input data-dimension="${i}" type="number" step="any" min="0" class="pboq-input w-full rounded p-2"></label>`).join('') +
      '<button type="button" class="rounded border p-2">Use calculated quantity</button>';
    cells[2].after(calculator);
    const dims = calculator.querySelectorAll('input');
    calculator.querySelector('button').addEventListener('click', () => {
      const count = unit.value === 'm' ? 1 : unit.value === 'm²' ? 2 : 3;
      const values = [...dims].slice(0, count).map(el => number(el.value));
      if (values.some(v => v === null || !Number.isFinite(v) || v < 0)) return;
      field('manual_quantity').value = String(values.reduce((a,b) => a*b, 1));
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
      cells[1].hidden = !spatial && manual && !advancedToggle.checked;
      advanced.hidden = spatial;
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
      card.querySelector('[data-quantity-output]').textContent = qty === null ? '—' : qty.toLocaleString(undefined,{maximumFractionDigits:6});
      card.querySelector('[data-amount-output]').textContent = qty === null || rate === null ? 'Unpriced' : (qty*rate).toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});
    }
    unit.addEventListener('change', () => {mode.value = 'manual'; if (unit.value.toLowerCase() === 'sum') field('manual_quantity').value = '1'; refresh();});
    form.addEventListener('input', refresh);
    form.addEventListener('change', refresh);
    form.addEventListener('submit', () => {if (unit.value.toLowerCase() === 'sum' && mode.value === 'manual') field('manual_quantity').value = '1';});
    refresh();
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', refresh, {once:true});
  });
})();
