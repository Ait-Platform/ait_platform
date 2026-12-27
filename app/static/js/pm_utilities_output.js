(() => {
  const form=document.getElementById('output-filters');if(!form || form.dataset.outputInitialized)return;
  form.dataset.outputInitialized='true';
  const source=document.getElementById('output-source'),report=document.getElementById('output-report'),item=document.getElementById('output-item');
  const print=document.getElementById('output-print'),email=document.getElementById('output-email'),emailForm=document.getElementById('output-email-form');
  const choices=JSON.parse(document.getElementById('output-choices').textContent),catalog=JSON.parse(document.getElementById('output-catalog').textContent);
  const month=document.getElementById('output-month'),recipient=document.getElementById('output-recipient'),first=document.getElementById('output-from'),last=document.getElementById('output-to');
  function dirty(){const save=document.getElementById('output-save');if(save)save.disabled=true;print.disabled=true;email.disabled=true;emailForm.hidden=true;email.setAttribute('aria-expanded','false');const download=document.getElementById('output-download');if(download){download.hidden=true;download.removeAttribute('href');download.setAttribute('aria-disabled','true');download.tabIndex=-1;}const area=document.getElementById('output-preview');if(area)area.hidden=true;document.getElementById('output-preview-help').hidden=false;}
  function context(){
    const period=['metsoa_statement','utilities_reconciliation'].includes(report.value),arrangement=report.value==='arrangement_register';
    const noDates=['account_register','linked_meters','property_portfolio'].includes(report.value);
    document.getElementById('output-period-controls').hidden=!period;month.required=period||arrangement;recipient.required=period;
    first.readOnly=last.readOnly=period;first.disabled=last.disabled=noDates||arrangement;month.disabled=noDates;
    first.closest('label').hidden=last.closest('label').hidden=arrangement;
    item.disabled=source.value==='portfolio';
    if(noDates||arrangement){first.value='';last.value='';}
    if(arrangement&&!month.value)month.value=document.getElementById('output-billing-month').value||form.dataset.currentMonth;
    if(period && !month.value)month.value=document.getElementById('output-billing-month').value;
    if((period||arrangement) && month.value)applyMonth();
  }
  function applyMonth(){
    if(!month.value)return;
    if(report.value==='arrangement_register'){first.value=last.value='';document.getElementById('output-billing-month').value=month.value;return;}
    const [y,m]=month.value.split('-').map(Number);first.value=month.value+'-01';last.value=new Date(Date.UTC(y,m,0)).toISOString().slice(0,10);
    document.getElementById('output-billing-month').value=month.value;
  }
  [first,last].forEach(input=>input.addEventListener('change',()=>{if(!first.readOnly)month.value='';}));
  source.addEventListener('change',()=>{
    if(source.value==='full_lease'){const url=new URL(location.href);url.searchParams.set('source','full_lease');url.searchParams.set('report','full_lease');for(const key of ['item_id','by_month','date_from','date_to','recipient_id','draft_id','preview','preview_token','format'])url.searchParams.delete(key);location.assign(url);return;}
    report.replaceChildren(...(catalog[source.value] || []).map(([key,label])=>new Option(label,key)));
    const allLabel=source.value==='portfolio'?'All Managed Properties':(['readings','linked_meters'].includes(source.value)?'All Meters':'All Accounts');
    item.replaceChildren(new Option(allLabel,''));
    (choices[source.value] || []).forEach(row=>item.add(new Option(['readings','linked_meters'].includes(source.value)?row.meter_number:row.account_number,String(row.id))));
    context();dirty();
  });
  report.addEventListener('change',()=>{context();dirty();});month.addEventListener('change',()=>{applyMonth();context();});
  form.querySelectorAll('input,select').forEach(control=>control.addEventListener('change',dirty));
  print.addEventListener('click',()=>{if(!print.disabled)window.print();});
  email.addEventListener('click',()=>{if(email.disabled)return;emailForm.hidden=!emailForm.hidden;email.setAttribute('aria-expanded',String(!emailForm.hidden));if(!emailForm.hidden)document.getElementById('email-to').focus();});
  emailForm.addEventListener('submit',event=>{
    if(emailForm.dataset.sending==='true'){event.preventDefault();return;}
    emailForm.dataset.sending='true';emailForm.setAttribute('aria-busy','true');
    // Preserve the submit action when disabling the named submit button.
    const action=document.createElement('input');action.type='hidden';action.name='action';action.value='email';emailForm.appendChild(action);
    email.disabled=true;
    emailForm.querySelectorAll('button[type="submit"],button:not([type])').forEach(button=>{button.disabled=true;button.textContent='Sending?';});
  });
  window.addEventListener('pageshow',event=>{if(event.persisted && emailForm.dataset.sending==='true')window.location.reload();});
  context();
})();
