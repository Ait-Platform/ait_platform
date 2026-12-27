/* Exact-cent editing previews only. Retrieve unchanged; persist only on Save. */
(() => {
  const form=document.querySelector('[data-arrangement-terms]');if(!form)return;
  const field=name=>form.elements.namedItem(name),error=form.querySelector('[data-arrangement-calculation-error]');
  const moneyNames=['original_amount','down_payment_amount','conditional_writeoff_amount','original_debt','instalment_amount'];
  const cents=raw=>{const value=String(raw??'').trim();if(!/^\d+(?:\.\d{1,2})?$/.test(value))return null;const [whole,part='']=value.split('.');return BigInt(whole)*100n+BigInt(part.padEnd(2,'0'));};
  const fixed=value=>(value/100n).toString()+'.'+(value%100n).toString().padStart(2,'0');
  const rand=value=>'R '+(value/100n).toLocaleString('en-ZA')+'.'+(value%100n).toString().padStart(2,'0');
  function categories(){
    for(const select of form.querySelectorAll('[data-arrangement-category]')){
      const label=form.querySelector('[data-category-description="'+select.name+'"]'),input=field(select.name+'_other');
      const other=select.value==='Other';label.hidden=!other;input.disabled=!other;input.required=other;
    }
  }
  function updateDebt(){
    const principal=cents(field('original_amount').value),writeoff=cents(field('conditional_writeoff_amount').value),down=cents(field('down_payment_amount').value||'0');
    if(principal!==null&&principal>0n&&writeoff!==null&&down!==null)field('original_debt').value=fixed(principal+writeoff+down);
  }
  function calculate(source){
    const principal=cents(field('original_amount').value),percent=field('writeoff_percentage').validity.badInput?null:cents(field('writeoff_percentage').value||'0');
    if(percent===null||percent>=10000n)return;
    if(source==='original_amount'||source==='writeoff_percentage'){
      if(principal===null||principal<=0n)return;
      const denominator=10000n-percent;
      const writeoff=(principal*percent+denominator/2n)/denominator;
      field('conditional_writeoff_amount').value=fixed(writeoff);updateDebt();
    }else if(source==='down_payment_amount'||source==='conditional_writeoff_amount')updateDebt();
  }
  function parseDay(raw){
    if(!/^\d{4}-\d{2}-\d{2}$/.test(raw||''))return null;
    const [year,month,day]=raw.split('-').map(Number),date=new Date(0);date.setUTCFullYear(year,month-1,day);date.setUTCHours(0,0,0,0);
    return date.getUTCFullYear()===year&&date.getUTCMonth()===month-1&&date.getUTCDate()===day?date:null;
  }
  function endDate(count){
    const first=parseDay(field('first_payment_date').value);if(!first||count<1n||count>600n)return '—';
    const frequency=field('frequency').value,index=Number(count-1n),end=new Date(first);
    if(frequency==='weekly'||frequency==='fortnightly')end.setUTCDate(end.getUTCDate()+index*(frequency==='weekly'?7:14));
    else{
      const offset=first.getUTCFullYear()*12+first.getUTCMonth()+index*(frequency==='quarterly'?3:1),year=Math.floor(offset/12),month=offset%12;
      const last=new Date(0);last.setUTCFullYear(year,month+1,0);
      end.setUTCFullYear(year,month,Math.min(first.getUTCDate(),last.getUTCDate()));
    }
    if(end.getUTCFullYear()>9999)return '—';
    return String(end.getUTCDate()).padStart(2,'0')+'/'+String(end.getUTCMonth()+1).padStart(2,'0')+'/'+String(end.getUTCFullYear()).padStart(4,'0');
  }
  function update(){
    categories();const messages=[];
    const principal=cents(field('original_amount').value),monthly=cents(field('instalment_amount').value),down=cents(field('down_payment_amount').value||'0');
    const percent=field('writeoff_percentage').validity.badInput?null:cents(field('writeoff_percentage').value||'0'),invalidPercent=percent===null||percent>=10000n;
    field('writeoff_percentage').setCustomValidity(invalidPercent?'Enter a percentage from 0 to 99.99.':'');
    if(invalidPercent)messages.push('Write-off Percentage must be from 0 to 99.99; calculated fields have not been overwritten.');
    const rawCount=field('instalments').value,count=/^[1-9]\d*$/.test(rawCount)?BigInt(rawCount):0n;
    const valid=principal!==null&&monthly!==null&&principal>0n&&monthly>0n&&count>0n&&count<=600n;
    const final=valid?principal-monthly*(count-1n):null;
    form.querySelector('[data-final-instalment]').textContent=final!==null&&final>0n?rand(final):'—';
    form.querySelector('[data-total-payable]').textContent=principal!==null&&principal>0n&&down!==null?rand(principal+down):'—';
    const end=form.querySelector('[data-arrangement-end]');if(end)end.textContent=endDate(count);
    if(valid&&final<=0n)messages.push('Confirm the stated instalment count and monthly amount: the final instalment must be positive.');
    error.textContent=messages.join(' ');
    field('down_payment_amount').required=field('mandatory_down_payment').value==='yes';
    field('down_payment_due_date').required=down!==null&&down>0n;
  }
  form.addEventListener('input',event=>{calculate(event.target.name);update();});
  form.addEventListener('change',event=>{calculate(event.target.name);update();});
  form.addEventListener('focusout',event=>{if(moneyNames.includes(event.target.name)){const value=cents(event.target.value);if(value!==null)event.target.value=fixed(value);}});
  // Formatting is numerical equivalence only; no automatic financial calculation on retrieval.
  for(const name of moneyNames){const value=cents(field(name).value);if(value!==null)field(name).value=fixed(value);}
  update();
})();
