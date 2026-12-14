/* Keep working capture errors inside the selected workspace. */
(()=>{
 const forms=[...document.querySelectorAll('#boq-node-form,#boq-activity-modal form,form[data-working-remove]')];
 for(const form of forms){let busy=false;const message=document.createElement('p');message.setAttribute('role','alert');form.append(message);
 form.addEventListener('submit',async event=>{event.preventDefault();if(busy)return;busy=true;message.textContent='';const buttons=[...form.querySelectorAll('button')];buttons.forEach(button=>button.disabled=true);
 try{const response=await fetch(form.action,{method:'POST',body:new FormData(form),credentials:'same-origin'});if(response.ok&&response.redirected){document.dispatchEvent(new Event('boq-capture-clean'));window.location.assign(response.url);return;}
 const html=await response.text(),doc=new DOMParser().parseFromString(html,'text/html');throw Error(response.status<500?(doc.querySelector('p')?.textContent||'Unable to save. Check the entered values.'):'Save could not be confirmed. Reopen this workspace before retrying.');
 }catch(failure){message.textContent=failure.message;}finally{busy=false;buttons.forEach(button=>button.disabled=false);}
 });}
})();
