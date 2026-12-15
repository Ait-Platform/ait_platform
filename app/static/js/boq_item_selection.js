/* Replace the dependent Item choices in place; never submit stale Component scope. */
(()=>{
 const modal=document.getElementById('boq-activity-modal');if(!modal)return;
 const form=modal.querySelector('form'),component=document.getElementById('boq-item-component'),item=document.getElementById('boq-item-choice');
 const components=JSON.parse(document.getElementById('boq-item-components').textContent),catalogue=JSON.parse(document.getElementById('boq-item-catalogue').textContent);
 let current=components.find(entry=>String(entry.id)===component.value);
 component.addEventListener('change',()=>{
  current=components.find(entry=>String(entry.id)===component.value);if(!current)return;
  form.action=current.action;form.elements.activity_id.value='';form.elements.price_category.value=current.category;
  document.getElementById('boq-activity-modal-title').textContent=current.name+' Item';
  item.replaceChildren(new Option('Select Item',''));
  const seen=new Set();for(const choice of [...(catalogue.find(group=>group.category===current.category)?.items||[])].sort((a,b)=>a.name.localeCompare(b.name))){if(seen.has(choice.source_key))continue;seen.add(choice.source_key);item.add(new Option(choice.code+' / '+choice.name,choice.source_key));}
  item.value='';form.querySelector('[data-item-cancel]').href=current.register;
  const removal=modal.querySelector('[data-working-remove]');if(removal)removal.hidden=true;
  const custom=document.querySelector('#boq-custom-price form');if(custom){custom.reset();custom.elements.category.value=current.category;custom.querySelector('[data-price-error]').textContent='';}
  for(const error of form.querySelectorAll('[role=alert]'))error.textContent='';
  document.dispatchEvent(new Event('boq-capture-clean'));item.focus();
 });
 modal.addEventListener('cancel',event=>{event.preventDefault();location.assign(current.register);});modal.showModal();
})();
