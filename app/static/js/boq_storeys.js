/* Explicit block setup; no measurements or levels are changed on page load. */
(()=>{
  document.querySelectorAll('.boq-storeys-form').forEach(form=>{
    const versions=JSON.parse(document.getElementById('boq-storeys-'+form.dataset.scope).textContent),message=form.querySelector('[role=alert]');
    let busy=false,uncertain=false;
    form.addEventListener('reset',event=>{if(busy){event.preventDefault();return;}if(uncertain){event.preventDefault();window.location.reload();}});
    form.addEventListener('submit',async event=>{
      event.preventDefault();if(busy||uncertain)return;
      const count=Number(form.elements.number_of_storeys.value),previous=form.dataset.previous;
      const changed=previous!==''&&Number(previous)!==count;
      if(changed&&!window.confirm('Change '+form.elements.number_of_storeys.parentElement.textContent.trim()+' from '+previous+' to '+count+'?'))return;
      const payload=new FormData();payload.set('csrf_token',form.elements.csrf_token.value);payload.set('capture_data',JSON.stringify({...versions,number_of_storeys:count,confirmed:changed}));
      busy=true;form.querySelectorAll('button').forEach(button=>button.disabled=true);message.hidden=true;
      try{
        const response=await fetch(form.action,{method:'POST',credentials:'same-origin',body:payload,headers:{Accept:'application/json'}});
        if(response.ok&&!response.redirected&&response.headers.get('content-type')?.includes('application/json')){const result=await response.json();if(result.saved){window.location.reload();return;}}
        if(response.redirected||response.ok||response.status>=500){uncertain=true;throw new Error('Save could not be confirmed. Reload Project Setup before trying again.');}
        const result=await response.json();throw new Error(result.error||'Unable to save Number of Storeys.');
      }catch(failure){uncertain=uncertain||failure instanceof TypeError;message.textContent=uncertain?'Save could not be confirmed. Reload Project Setup before trying again.':failure.message;message.hidden=false;}
      finally{busy=false;form.querySelector('button[type=reset]').disabled=false;form.querySelector('button:not([type=reset])').disabled=uncertain;}
    });
  });
})();
