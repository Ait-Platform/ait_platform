/* Local table capture only. One explicit Save All, one durable server receipt. */
(() => {
  'use strict';
  const form=document.getElementById('resident-quick');
  if(!form)return;
  const body=document.getElementById('quick-rows'),template=document.getElementById('quick-row-template');
  const message=document.getElementById('quick-message'),limit=Number(form.dataset.maxRows);
  const ready=form.dataset.ready==='true';
  const save=document.querySelector('[form="resident-quick"][type="submit"]');
  function appendRow(focus){
    const index=body.rows.length;
    if(index>=limit){message.textContent='Save up to '+limit+' rows at a time. Nothing has been saved yet.';return false;}
    const fragment=template.content.cloneNode(true);
    fragment.querySelectorAll('input').forEach(input=>{
      const field=input.dataset.column==='0'?'first_names':'monthly_contribution';
      input.name='rows-'+index+'-'+field;input.id=input.name;
    });
    body.appendChild(fragment);
    if(focus)body.rows[index].querySelector('input').focus();
    return true;
  }
  document.getElementById('quick-add-row').addEventListener('click',()=>appendRow(true));
  body.addEventListener('paste',event=>{
    const input=event.target.closest('input[data-column]');
    if(!input||!event.clipboardData)return;
    const text=event.clipboardData.getData('text/plain');
    if(!/[\t\r\n]/.test(text))return;
    event.preventDefault();
    const lines=text.replace(/\r\n?/g,'\n').split('\n');
    if(lines[lines.length-1]==='')lines.pop();
    const values=lines.map(line=>line.split('\t')),column=Number(input.dataset.column);
    const first=Array.from(body.rows).indexOf(input.closest('tr'));
    if(values.some(row=>row.length>2-column)){
      message.textContent='Paste only First Names and Monthly Contribution, starting in First Names. No pasted values were applied.';return;
    }
    if(first+values.length>limit){message.textContent='This paste exceeds '+limit+' rows. No pasted values were applied.';return;}
    while(body.rows.length<first+values.length)appendRow(false);
    values.forEach((row,index)=>row.forEach((value,offset)=>{
      body.rows[first+index].querySelector('[data-column="'+(column+offset)+'"]').value=value;
    }));
    message.textContent='Paste ready. Review the rows, then click Save All.';
  });
  body.addEventListener('keydown',event=>{
    if(event.key==='Enter'){
      event.preventDefault();
      const row=event.target.closest('tr');
      if(!row)return;
      if(!row.nextElementSibling&&!appendRow(false))return;
      row.nextElementSibling.querySelector('input').focus();
    }
  });
  body.addEventListener('focusout',event=>{
    const input=event.target;
    if(input.dataset.column==='1'&&/^\d{1,12}(?:[.,]\d{1,2})?$/.test(input.value.trim())){
      input.value=Number(input.value.trim().replace(',','.')).toFixed(2);
    }
  });
  let saving=false,operation;
  form.addEventListener('submit',event=>{
    if(!ready){event.preventDefault();return;}
    if(saving){event.preventDefault();return;}
    saving=true;if(save)save.disabled=true;
    operation=window.AITProcessing?window.AITProcessing.begin('saving'):null;
  });
  window.addEventListener('pageshow',()=>{
    saving=false;if(save)save.disabled=!ready;
    if(operation&&window.AITProcessing)window.AITProcessing.end(operation);
  });
})();
