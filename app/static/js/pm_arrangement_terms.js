/* Nine-field capture. Defaults are previews, never payment evidence or automatic saves. */
(() => {
  const form=document.querySelector('[data-arrangement-terms]');if(!form)return;
  const field=name=>form.elements.namedItem(name),error=form.querySelector('[data-arrangement-calculation-error]');
  const moneyNames=['original_amount','down_payment_amount','conditional_writeoff_amount','original_debt','instalment_amount'];
  let agreementAuto=form.dataset.agreementAuto==='1',actualAuto=form.dataset.actualAuto==='1',editing=field('summary_editing').value==='1';
  const cents=raw=>{const text=String(raw??'').trim();if(!/^\d+(?:\.\d{1,2})?$/.test(text))return null;const [whole,part='']=text.split('.');return BigInt(whole)*100n+BigInt(part.padEnd(2,'0'));};
  const read=(name,blankZero=false)=>field(name).validity.badInput?null:cents(field(name).value||(blankZero?'0':''));
  const fixed=value=>(value/100n).toString()+'.'+(value%100n).toString().padStart(2,'0');
  const rand=value=>'R '+(value/100n).toLocaleString('en-ZA')+'.'+(value%100n).toString().padStart(2,'0');
  const percentageDefault=()=>({'Standard Payment Arrangement':0n,'50% Debt Write-off':5000n}[field('arrangement_type').value]??null);
  const percentage=()=>field('writeoff_percentage').validity.badInput?null:(field('writeoff_percentage').value===''?percentageDefault():cents(field('writeoff_percentage').value));
  function parseDay(raw){
    if(!/^\d{4}-\d{2}-\d{2}$/.test(raw||''))return null;
    const [year,month,day]=raw.split('-').map(Number),date=new Date(0);date.setUTCFullYear(year,month-1,day);date.setUTCHours(0,0,0,0);
    return year>=1&&year<=9999&&date.getUTCFullYear()===year&&date.getUTCMonth()===month-1&&date.getUTCDate()===day?date:null;
  }
  const iso=date=>String(date.getUTCFullYear()).padStart(4,'0')+'-'+String(date.getUTCMonth()+1).padStart(2,'0')+'-'+String(date.getUTCDate()).padStart(2,'0');
  const display=date=>String(date.getUTCDate()).padStart(2,'0')+'/'+String(date.getUTCMonth()+1).padStart(2,'0')+'/'+String(date.getUTCFullYear()).padStart(4,'0');
  function fromReference(){const match=field('reference').value.trim().match(/^CA(\d{2})(\d{2})(\d{4})/i);return match?parseDay(match[3]+'-'+match[1]+'-'+match[2]):null;}
  function anniversary(anchor,months){
    const offset=anchor.getUTCFullYear()*12+anchor.getUTCMonth()+months,year=Math.floor(offset/12),month=offset%12;if(year>9999)return null;
    const last=new Date(0);last.setUTCFullYear(year,month+1,0);last.setUTCHours(0,0,0,0);
    const date=new Date(anchor);date.setUTCFullYear(year,month,Math.min(anchor.getUTCDate(),last.getUTCDate()));return date;
  }
  function officialDeadline(first,index){
    if(!first)return null;
    const frequency=field('frequency').value;
    if(frequency==='weekly'||frequency==='fortnightly'){const date=new Date(first);date.setUTCDate(date.getUTCDate()+index*(frequency==='weekly'?7:14));return date.getUTCFullYear()<=9999?date:null;}
    return anniversary(first,index*(frequency==='quarterly'?3:1));
  }
  function syncDates(source){
    if(source==='reference'&&agreementAuto){const date=fromReference();field('agreement_date').value=date?iso(date):'';field('agreement_date_source').value=date?'reference':'manual';}
    if(source==='agreement_date'){agreementAuto=false;field('agreement_date_source').value='manual';}
    if((source==='reference'||source==='agreement_date')&&actualAuto){field('down_payment_date').value=field('agreement_date').value;field('down_payment_date_source').value='agreement_default';}
    if(source==='down_payment_date'){actualAuto=false;field('down_payment_date_source').value='manual';}
  }
  function calculate(source,missingOnly=false){
    if(source==='arrangement_type'&&percentageDefault()!==null)field('writeoff_percentage').value=fixed(percentageDefault());
    const principal=read('original_amount'),percent=percentage(),down=read('down_payment_amount',true);
    if(principal===null||principal<=0n||percent===null||percent>=10000n)return;
    const writeoffChanged=['original_amount','writeoff_percentage','arrangement_type'].includes(source);
    if(writeoffChanged||(missingOnly&&field('conditional_writeoff_amount').value==='')){
      const denominator=10000n-percent;field('conditional_writeoff_amount').value=fixed((principal*percent+denominator/2n)/denominator);
    }
    const writeoff=read('conditional_writeoff_amount');
    if(down!==null&&writeoff!==null&&(writeoffChanged||['down_payment_amount','conditional_writeoff_amount'].includes(source)||(missingOnly&&field('original_debt').value==='')))field('original_debt').value=fixed(principal+writeoff+down);
  }
  function controls(){
    for(const select of form.querySelectorAll('[data-arrangement-category]')){
      const label=form.querySelector('[data-category-description="'+select.name+'"]'),input=field(select.name+'_other'),other=select.value==='Other';label.hidden=!other;input.disabled=!other;input.required=other;
    }
    field('summary_editing').value=editing?'1':'0';
    for(const input of form.querySelectorAll('[data-summary-editable]')){input.readOnly=!editing;input.tabIndex=editing?0:-1;}
    const button=form.querySelector('[data-summary-edit]');button.textContent=editing?'Done':'Edit';button.setAttribute('aria-pressed',String(editing));
    for(const item of form.querySelectorAll('[data-summary-extra]'))item.hidden=!editing;
    const kind=field('arrangement_type').value,custom=!!kind&&percentageDefault()===null,pct=percentage();
    const visible=editing||custom||(percentageDefault()!==null&&pct!==percentageDefault());
    form.querySelector('[data-percentage-area]').hidden=!visible;field('writeoff_percentage').readOnly=!editing&&!custom;field('writeoff_percentage').required=visible;field('writeoff_percentage').tabIndex=field('writeoff_percentage').readOnly?-1:0;
    field('down_payment_date').max=field('down_payment_date_source').value==='agreement_default'?'':form.dataset.today;
    field('first_payment_date').min=field('agreement_date').value;field('arrangement_end_date').min=field('agreement_date').value;
  }
  function renderSchedule(principal,monthly,count,final){
    const body=form.querySelector('[data-safety-schedule]'),note=form.querySelector('[data-schedule-note]'),anchor=parseDay(field('down_payment_date').value),first=parseDay(field('first_payment_date').value||form.dataset.savedOfficialFirst);
    const rows=document.createDocumentFragment();let valid=anchor&&principal!==null&&monthly!==null&&count>=1n&&count<=600n&&final!==null&&final>0n;
    if(valid)for(let i=0;i<Number(count);i++){
      const nominal=anniversary(anchor,i+1),official=officialDeadline(first,i);if(!nominal||(first&&!official)){valid=false;break;}
      const safety=new Date(nominal);safety.setUTCDate(safety.getUTCDate()-5);const effective=official&&official<safety?official:safety;
      const row=document.createElement('tr');row.className='border-t';
      for(const text of [String(i+1),rand(i===Number(count)-1?final:monthly),display(effective)]){const cell=document.createElement('td');cell.className='p-2';cell.textContent=text;row.appendChild(cell);}
      row.lastElementChild.title='Precautionary '+display(safety)+(official?'; saved official deadline '+display(official):'');rows.appendChild(row);
    }
    body.replaceChildren(...(valid?[rows]:[]));note.textContent=valid?'Dates are provisional until Save; they do not record a payment.':'Enter valid dates, instalment count and amounts to display the schedule.';
  }
  function update(){
    controls();const messages=[],principal=read('original_amount'),monthly=read('instalment_amount'),down=read('down_payment_amount',true),pct=percentage(),invalidPct=pct===null||pct>=10000n;
    field('writeoff_percentage').setCustomValidity(invalidPct?'Enter a percentage from 0 to 99.99.':'');
    if(invalidPct&&field('arrangement_type').value)messages.push('Enter a write-off percentage from 0 to 99.99.');
    const count=/^[1-9]\d*$/.test(field('instalments').value)?BigInt(field('instalments').value):0n,valid=principal!==null&&monthly!==null&&principal>0n&&monthly>0n&&count>=1n&&count<=600n,final=valid?principal-monthly*(count-1n):null;
    form.querySelector('[data-final-instalment]').textContent=final!==null&&final>0n?rand(final):'—';form.querySelector('[data-total-payable]').textContent=principal!==null&&principal>0n&&down!==null?rand(principal+down):'—';
    if(valid&&final<=0n)messages.push('The stated regular instalments leave no positive final instalment. Confirm the amounts/count.');
    const agreement=parseDay(field('agreement_date').value),parsed=fromReference();
    form.querySelector('[data-date-guidance]').textContent=!agreement?'No valid agreement date is available. Use Edit to enter the dates manually. Default dates are not proof of payment.':!parsed?'Saved/manual dates are retained. Use Edit for exceptions. Dates are not proof of payment.':'Reference date '+display(parsed)+'. Saved/manual dates are retained; default dates are not proof of payment.';
    renderSchedule(principal,monthly,count,final);error.textContent=messages.join(' ');
  }
  function changed(event){
    const name=event.target.name;syncDates(name);
    if(event.type==='change'&&name==='writeoff_percentage'&&field(name).value===''&&percentageDefault()!==null)field(name).value=fixed(percentageDefault());
    calculate(name);update();
  }
  form.addEventListener('input',changed);form.addEventListener('change',changed);
  form.querySelector('[data-summary-edit]').addEventListener('click',()=>{editing=!editing;update();});
  form.addEventListener('focusout',event=>{if(moneyNames.includes(event.target.name)){const value=cents(event.target.value);if(value!==null)event.target.value=fixed(value);}});
  form.addEventListener('submit',event=>{
    if(field('writeoff_percentage').value===''&&percentageDefault()!==null)field('writeoff_percentage').value=fixed(percentageDefault());
    update();const invalid=['agreement_date','down_payment_date','original_debt','conditional_writeoff_amount','writeoff_percentage','first_payment_date'].find(name=>{
      if(name==='first_payment_date'&&!field(name).value&&!field(name).validity.badInput)return false;
      const input=field(name);input.readOnly=false;const ok=input.checkValidity();input.readOnly=!editing&&(name!=='writeoff_percentage'||percentageDefault()!==null);return !ok;
    });
    if(invalid){event.preventDefault();editing=true;update();field(invalid).focus();field(invalid).reportValidity();}
  });
  for(const name of moneyNames){const value=cents(field(name).value);if(value!==null)field(name).value=fixed(value);}
  // Only fill missing summary amounts; never replace a retrieved municipal exception.
  calculate('',true);update();
})();
