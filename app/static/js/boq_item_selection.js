/* One Item selector, scoped to the building structure and complete catalogue. */
(()=>{
 const modal=document.getElementById('boq-activity-modal');if(!modal)return;
 const read=id=>JSON.parse(document.getElementById(id).textContent),tree=read('boq-item-tree'),components=read('boq-item-components'),catalogue=read('boq-item-catalogue'),defaults=read('boq-item-defaults');
 const form=modal.querySelector('form'),block=document.getElementById('boq-item-block'),level=document.getElementById('boq-item-level'),component=document.getElementById('boq-item-component'),item=document.getElementById('boq-item-choice');
 const key='boq-item-scope:'+form.action;let previous={};try{previous=JSON.parse(sessionStorage.getItem(key)||'{}');}catch(_){}
 const initial={...previous};for(const name of ['block','level','component'])if(defaults[name]!=null)initial[name]=String(defaults[name]);
 function choices(select,rows,label,value){select.replaceChildren(new Option('Select '+label,''));for(const row of rows)select.add(new Option(row.name,String(row.id)));if(value!=null)select.value=String(value);}
 function items(value){const option=component.selectedOptions[0],category=option?.dataset.category||'';form.elements.price_category.value=category;choices(item,[], 'Item');for(const entry of catalogue.find(g=>g.category===category)?.items||[])item.add(new Option(entry.code+' / '+entry.name,entry.source_key));if(value)item.value=value;
 document.getElementById('boq-activity-modal-title').textContent=category?option.textContent+' Item':'Add Item';const custom=document.querySelector('#boq-custom-price form');if(custom){custom.reset();custom.elements.category.value=category;custom.querySelector('[data-price-error]').textContent='';}}
 function componentsFor(value){const ids=tree.find(b=>String(b.id)===block.value)?.levels.find(l=>String(l.id)===level.value)?.components||[],existing=components.filter(c=>ids.includes(c.id));choices(component,existing,'Component',value);for(const option of component.options){const match=existing.find(c=>String(c.id)===option.value);if(match)option.dataset.category=match.category;}
 if(level.value)for(const group of catalogue){if(existing.some(c=>c.category===group.category))continue;const option=new Option(group.label,'category:'+group.category);option.dataset.category=group.category;component.add(option);}if(value)component.value=String(value);items();}
 function levels(value){choices(level,tree.find(b=>String(b.id)===block.value)?.levels||[],'Level',value);componentsFor();}
 choices(block,tree,'Block',initial.block);levels(initial.level);componentsFor(initial.component);items(initial.item);
 block.addEventListener('change',()=>levels());level.addEventListener('change',()=>componentsFor());component.addEventListener('change',()=>items());
 form.addEventListener('submit',()=>{try{sessionStorage.setItem(key,JSON.stringify({block:block.value,level:level.value,component:component.value,item:item.value}));}catch(_){}},true);
 document.getElementById('boq-add-register-item')?.addEventListener('click',()=>{modal.showModal();block.focus();});if(defaults.open)modal.showModal();
})();
