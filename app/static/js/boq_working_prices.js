/* Reuse the owned Unified Price List without leaving the current BOQ workspace. */
(()=>{
  document.querySelectorAll('.boq-price-editor').forEach(form=>{
    if(form.dataset.bound)return;form.dataset.bound='1';
    const fields=form.elements,error=form.querySelector('[data-price-error]');let busy=false;
    const groups=JSON.parse(document.getElementById('boq-price-groups')?.textContent||'[]');
    const source=fields.namedItem('source_key'),category=fields.namedItem('category'),description=fields.namedItem('description');
    const material=fields.namedItem('material_rate'),labour=fields.namedItem('labour_rate'),unit=fields.namedItem('unit');
    const output=form.querySelector('[data-total-rate]');let combined=null,customDialog=null,placeholder=null;
    function total(){if(output)output.textContent=material.value===''&&labour.value===''&&combined!=null?combined:(Number(material.value||0)+Number(labour.value||0)).toFixed(2);}
    function restore(){if(customDialog&&placeholder){placeholder.replaceWith(form);customDialog.close();customDialog.remove();customDialog=placeholder=null;}}
    function selectItem(){
      const item=groups.find(group=>group.category===category.value)?.items.find(item=>item.source_key===source.value),custom=source.value==='__custom__';
      description.value=item?.name||'';description.required=custom;
      const nameBox=form.querySelector('[data-custom-name]');if(nameBox)nameBox.hidden=!custom;
      unit.value=item?.unit||'Each';material.value=item?.material_rate??'';labour.value=item?.labour_rate??'';combined=item?.combined_rate??null;error.textContent='';total();
      if(custom&&!customDialog){placeholder=document.createElement('div');form.before(placeholder);customDialog=document.createElement('dialog');customDialog.className='rounded-xl border p-5 w-[94%] max-w-lg';document.body.append(customDialog);customDialog.append(form);const cancel=document.createElement('button');cancel.type='button';cancel.textContent='Cancel';cancel.dataset.customCancel='1';cancel.addEventListener('click',()=>{restore();cancel.remove();source.value='';selectItem();});form.append(cancel);customDialog.addEventListener('cancel',event=>{event.preventDefault();cancel.click();});customDialog.showModal();description.focus();}
    }
    function choices(){source.replaceChildren(new Option('Select Item',''));for(const item of groups.find(group=>group.category===category.value)?.items||[])source.add(new Option(item.code+' / '+item.name,item.source_key));source.add(new Option('+ Custom','__custom__'));selectItem();}
    if(source){category.addEventListener('change',choices);source.addEventListener('change',selectItem);choices();document.querySelectorAll('[data-edit-price]').forEach(button=>button.addEventListener('click',()=>{category.value=button.dataset.category;choices();source.value=button.dataset.editPrice;selectItem();form.scrollIntoView({block:'center'});}));}
    material.addEventListener('input',total);labour.addEventListener('input',total);total();
    form.addEventListener('submit',async event=>{
      event.preventDefault();if(busy)return;error.textContent='';
      if(source&&!source.value){error.textContent='Select an Item.';return;}
      const data=new FormData(form);if(source?.value==='__custom__')data.set('source_key','');
      busy=true;const buttons=[...form.querySelectorAll('button')];buttons.forEach(button=>button.disabled=true);
      try{
        const response=await fetch(form.dataset.priceUrl,{method:'POST',body:data,credentials:'same-origin',headers:{Accept:'application/json'}});
        if(!response.headers.get('content-type')?.includes('application/json'))throw Error('Save could not be confirmed. Reopen this workspace before retrying.');
        const result=await response.json();if(!response.ok||!result.saved)throw Error(result.error||'Unable to save this Item.');
        const target=document.getElementById(form.dataset.priceTarget);
        if(form.dataset.priceEvent){form.closest('dialog').close();document.dispatchEvent(new CustomEvent(form.dataset.priceEvent,{detail:result.item}));}
        else if(target){let option=[...target.options].find(option=>option.value===result.item.source_key);if(!option){option=new Option(result.item.code+' / '+result.item.name,result.item.source_key);target.add(option);}target.value=result.item.source_key;form.closest('dialog').close();target.focus();document.dispatchEvent(new Event('boq-capture-dirty'));}
        else{document.dispatchEvent(new Event('boq-capture-clean'));window.location.reload();}
      }catch(failure){error.textContent=failure.message;}
      finally{busy=false;buttons.forEach(button=>button.disabled=false);}
    });
  });
})();
