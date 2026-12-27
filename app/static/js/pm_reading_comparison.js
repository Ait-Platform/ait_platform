/* Live Meter Readings comparison row; presentation only, existing endpoints validate and save. */
(() => {
  const row = document.getElementById('reading-comparison-row');
  const dataEl = document.getElementById('reading-history-data');
  const meterSelect = document.getElementById('meter_id');
  const dateInput = document.getElementById('reading_date');
  const valueInput = document.getElementById('reading_value');
  const prevDateEl = document.getElementById('reading-prev-date');
  const prevValueEl = document.getElementById('reading-prev-value');
  const currValueEl = document.getElementById('reading-curr-value');
  const consumptionEl = document.getElementById('reading-consumption-value');
  const warningEl = document.getElementById('reading-comparison-warning');
  if (!row || !dataEl || !meterSelect || !dateInput || !valueInput) return;

  let historyByMeter = {};
  try {
    historyByMeter = JSON.parse(dataEl.textContent || '{}') || {};
  } catch (_) {
    historyByMeter = {};
  }

  const recordIdInput = document.querySelector('#utilities-capture input[name="record_id"]');
  const DASH = '\u2014';

  function formatScaled(digits, scale) {
    const neg = digits < 0n;
    const abs = neg ? -digits : digits;
    let str = abs.toString();
    if (scale > 0) {
      str = str.padStart(scale + 1, '0');
      const intPart = str.slice(0, -scale);
      const fracPart = str.slice(-scale).replace(/0+$/, '');
      str = fracPart ? `${intPart}.${fracPart}` : intPart;
    }
    return (neg && str !== '0' ? '-' : '') + str;
  }

  function parseDecimal(raw) {
    const s = String(raw ?? '').trim();
    if (!s || s === '.' || !/^(?:\d+(?:\.\d*)?|\.\d+)$/.test(s)) return null;
    const parts = s.split('.');
    const intPart = parts[0] || '0';
    const fracPart = parts[1] || '';
    const scale = fracPart.length;
    const digits = BigInt((intPart + fracPart).replace(/^0+(?=\d)/, '') || '0');
    const factor=10n**BigInt(scale),rounded=(digits+factor/2n)/factor;
    return { digits, scale, formatted: formatScaled(digits, scale),display:rounded.toString() };
  }

  function subtractDecimal(a, b) {
    const scale = Math.max(a.scale, b.scale);
    const aScaled = a.digits * (10n ** BigInt(scale - a.scale));
    const bScaled = b.digits * (10n ** BigInt(scale - b.scale));
    const diff = aScaled - bScaled;
    return { diff, formatted: formatScaled(diff, scale) };
  }

  function findPrevious(meterId, selectedDate, excludeId) {
    const entries = historyByMeter[String(meterId)] || [];
    let best = null;
    for (const entry of entries) {
      if (excludeId !== null && Number(entry.id) === excludeId) continue;
      if (selectedDate && entry.date > selectedDate) continue;
      if (!best || entry.date > best.date || (entry.date === best.date && Number(entry.id) > Number(best.id))) {
        best = entry;
      }
    }
    return best;
  }

  function update() {
    const meterId = meterSelect.value || '';
    const option = meterSelect.selectedOptions[0];
    const unit = meterId ? (option?.dataset.unit || 'kWh') : '';
    const selectedDate = /^\d{4}-\d{2}-\d{2}$/.test(dateInput.value || '') ? dateInput.value : '';
    const excludeRaw = recordIdInput?.value || '';
    const excludeId = /^\d+$/.test(excludeRaw) ? Number(excludeRaw) : null;

    const prev = meterId ? findPrevious(meterId, selectedDate, excludeId) : null;
    const prevDec = prev ? parseDecimal(prev.value) : null;
    const currDec = parseDecimal(valueInput.value);

    prevDateEl.textContent = prev ? prev.date : DASH;
    prevValueEl.textContent = prevDec ? `${prevDec.display} ${unit}` : DASH;
    currValueEl.textContent = currDec ? (unit ? `${currDec.display} ${unit}` : currDec.display) : DASH;

    let warning = '';
    if (prevDec && currDec) {
      const { diff, formatted } = subtractDecimal(currDec, prevDec);
      consumptionEl.textContent = `${formatted} ${unit}`;
      if (diff < 0n) {
        warning = `Warning: Current reading (${currDec.display} ${unit}) is lower than the previous reading (${prevDec.display} ${unit}). Please verify before saving.`;
      } else if (diff === 0n) {
        warning = `Warning: Current reading (${currDec.display} ${unit}) is equal to the previous reading (${prevDec.display} ${unit}). Please verify before saving.`;
      }
    } else {
      consumptionEl.textContent = DASH;
    }

    consumptionEl.classList.toggle('text-amber-900', Boolean(warning));
    consumptionEl.classList.toggle('text-slate-900', !warning);
    warningEl.textContent = warning;
    warningEl.hidden = !warning;
  }

  meterSelect.addEventListener('change', update);
  dateInput.addEventListener('input', update);
  dateInput.addEventListener('change', update);
  valueInput.addEventListener('input', update);
  valueInput.addEventListener('change', update);
  update();
})();
