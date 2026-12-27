/* Display-only exact-cent preview. Persist only on deliberate form submission. */
(() => {
  const form=document.querySelector('[data-arrangement-terms]');if(!form)return;
  const field=name=>form.elements.namedItem(name),error=form.querySelector('[data-arrangement-calculation-error]');
  const cents=raw=>{const value=String(raw||'').trim();if(!/^\d+(?:\.\d{1,2})?$/.test(value))return null;const [whole,part='']=value.split('.');return BigInt(whole)*100n+BigInt(part.padEnd(2,'0'));};
  const rand=value=>'R '+(value/100n).toLocaleString('en-ZA')+'.'+(value%100n).toString().padStart(2,'0');
  function categories(){
    for(const select of form.querySelectorAll('[data-arrangement-category]')){
      const label=form.querySelector('[data-category-description="'+select.name+'"]'),input=field(select.name+'_other');
      const other=select.value==='Other';label.hidden=!other;input.disabled=!other;input.required=other;
    }
  }
  function update(){
    categories();
    const principal=cents(field('original_amount').value),monthly=cents(field('instalment_amount').value),down=cents(field('down_payment_amount').value||'0');
    const rawCount=field('instalments').value,count=/^[1-9]\d*$/.test(rawCount)?BigInt(rawCount):0n;
    const valid=principal!==null&&monthly!==null&&principal>0n&&monthly>0n&&count>0n&&count<=600n;
    const final=valid?principal-monthly*(count-1n):null;
    form.querySelector('[data-final-instalment]').textContent=final!==null&&final>0n?rand(final):'—';
    form.querySelector('[data-total-payable]').textContent=principal!==null&&principal>0n&&down!==null?rand(principal+down):'—';
    error.textContent=valid&&final<=0n?'Confirm the stated instalment count and monthly amount: the final instalment must be positive.':'';
    field('down_payment_amount').required=field('mandatory_down_payment').value==='yes';
    field('down_payment_due_date').required=down!==null&&down>0n;
  }
  form.addEventListener('input',update);form.addEventListener('change',update);update();
})();
