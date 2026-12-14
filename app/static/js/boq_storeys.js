/* Project Setup owns block/level definitions. Page navigation never writes data. */
(()=>{
  const host=document.getElementById('boq-building');if(!host)return;
  const blocks=JSON.parse(document.getElementById('boq-building-data').textContent),register=document.getElementById('boq-building-register'),editor=document.getElementById('boq-building-editor'),information=document.getElementById('boq-project-information'),open=document.getElementById('boq-building-open');
  const setupClose=document.querySelector('#workspace-project-setup>div a');
  let busy=false,uncertain=false;
  function showRegister(){if(busy)return;if(uncertain){window.location.reload();return;}editor.hidden=true;register.hidden=false;open.hidden=true;if(information)information.hidden=false;if(setupClose)setupClose.hidden=false;document.dispatchEvent(new Event('boq-capture-clean'));window.AITBOQWorkspaceHeader?.set('Project Setup');}
  function convention(n,b){const names={1:'Ground Floor',2:'First Floor',3:'Second Floor',4:'Third Floor',5:'Fourth Floor',6:'Fifth Floor',7:'Sixth Floor',8:'Seventh Floor',9:'Eighth Floor',10:'Ninth Floor'};return n===0?{kind:'foundation',index:0,name:'Foundation & Plinth'}:n<=b?{kind:'basement',index:b-n+1,name:'Basement '+(b-n+1)}:{kind:'storey',index:n-b,name:names[n-b]||'Floor '+(n-b-1)};}
  function edit(block){
    register.hidden=true;open.hidden=true;editor.hidden=false;editor.replaceChildren();if(information)information.hidden=true;if(setupClose)setupClose.hidden=true;
    window.AITBOQWorkspaceHeader?.set(block?'Edit Block':'Add Block',showRegister);
    const title=document.createElement('h3');title.textContent=block?'Edit Block':'Add Block';title.className='font-bold';editor.append(title);
    const form=document.createElement('form'),grid=document.createElement('div');form.className='space-y-4';grid.className='building-fields';form.append(grid);editor.append(form);
    function field(label,value,type='text'){const wrap=document.createElement('label'),input=document.createElement(type==='textarea'?'textarea':'input');wrap.textContent=label;if(type!=='textarea')input.type=type;input.value=value??'';wrap.append(input);grid.append(wrap);return input;}
    const used=new Set(blocks.map(item=>item.name.toLowerCase()));let next=1;while(used.has('block '+next))next++;
    const name=field('Block',block?.name||'Block '+next);name.required=true;name.maxLength=160;
    const description=field('Description',block?.description||'','textarea');
    const count=field('Storeys',block?.number_of_storeys??Math.max(1,...(block?.rows||[]).map(row=>row.level_number)),'number');count.min='1';count.max='199';count.step='1';count.required=true;
    const basements=field('Basements',block?.number_of_basements??0,'number');basements.min='0';basements.max=count.value;basements.step='1';basements.required=true;
    const levels=document.createElement('div');levels.className='building-fields';form.append(levels);const draftNames={};
    const originals=[...(block?.rows||[]),...(block?.retained_levels||[])];
    function renderLevels(){
      levels.querySelectorAll('input').forEach(input=>draftNames[input.dataset.role]=input.value);levels.replaceChildren();
      const n=Number(count.value),b=Number(basements.value);basements.max=count.value;if(!Number.isInteger(n)||!Number.isInteger(b)||n<1||n>199||b<0||b>n)return;
      for(let number=0;number<=n;number++){
        const item=convention(number,b),role=item.kind+':'+item.index,old=originals.find(row=>row.level_kind===item.kind&&(item.kind==='foundation'||(item.kind==='basement'?row.basement_index:row.storey_index)===item.index));
        const wrap=document.createElement('label'),input=document.createElement('input');wrap.textContent='Level '+number+' / Name';input.type='text';input.required=true;input.maxLength=160;input.dataset.role=role;input.dataset.nodeId=old?.node_id||'';input.dataset.level=String(number);input.value=draftNames[role]??old?.level_name??item.name;wrap.append(input);levels.append(wrap);
      }
    }
    count.addEventListener('input',renderLevels);basements.addEventListener('input',renderLevels);renderLevels();
    const status=document.createElement('p');status.setAttribute('role','alert');form.append(status);
    const save=document.createElement('button');save.textContent='Save';save.className='rounded bg-slate-800 text-white px-4 py-2';const cancel=document.createElement('button');cancel.type='button';cancel.textContent='Cancel';cancel.className='rounded border px-4 py-2';cancel.addEventListener('click',showRegister);form.append(save,cancel);
    form.addEventListener('input',()=>document.dispatchEvent(new Event('boq-capture-dirty')));
    form.addEventListener('submit',async event=>{
      event.preventDefault();if(busy||uncertain)return;
      const n=Number(count.value),b=Number(basements.value);if(b>n){status.textContent='Basements cannot exceed total Storeys.';return;}
      const names={},changes=[];levels.querySelectorAll('input').forEach(input=>{names[input.dataset.nodeId||'level:'+input.dataset.level]=input.value.trim();const old=originals.find(row=>String(row.node_id)===input.dataset.nodeId);if(old&&old.level_name!==input.value.trim())changes.push(old.level_name+' to '+input.value.trim());});
      if(block){for(const [label,before,after] of [['Block',block.name,name.value.trim()],['Description',block.description,description.value],['Storeys',block.number_of_storeys,n],['Basements',block.number_of_basements,b]])if(before!=null&&String(before)!==String(after))changes.push(label+': '+before+' to '+after);}
      if(changes.length&&!window.confirm('Change existing building structure?\n\n'+changes.join('\n')))return;
      const payload=new FormData();payload.set('csrf_token',document.getElementById('boq-building-csrf').value);payload.set('block_id',String(block?.id||''));payload.set('capture_data',JSON.stringify({name:name.value.trim(),description:description.value,number_of_storeys:n,number_of_basements:b,level_names:names,versions:block?.versions||[],node_signature:block?.node_signature||[],confirmed:Boolean(changes.length)}));
      busy=true;save.disabled=true;cancel.disabled=true;status.textContent='';
      try{
        const response=await fetch(host.dataset.saveUrl,{method:'POST',credentials:'same-origin',body:payload,headers:{Accept:'application/json'}});
        if(response.ok&&!response.redirected&&response.headers.get('content-type')?.includes('application/json')){const result=await response.json();if(result.saved){document.dispatchEvent(new Event('boq-capture-clean'));const url=new URL(window.location.href);url.searchParams.delete('edit_block');url.searchParams.delete('edit_level');window.location.replace(url.href);return;}}
        if(response.redirected||response.ok||response.status>=500){uncertain=true;throw new Error('Save could not be confirmed. Reload Project Setup before trying again.');}
        const result=await response.json();throw new Error(result.error||'Unable to save Block.');
      }catch(failure){uncertain=uncertain||failure instanceof TypeError;status.textContent=uncertain?'Save could not be confirmed. Reload Project Setup before trying again.':failure.message;}
      finally{busy=false;save.disabled=uncertain;cancel.disabled=false;}
    });
    const selectedLevel=new URL(window.location.href).searchParams.get('edit_level'),selectedInput=[...levels.querySelectorAll('input')].find(input=>input.dataset.nodeId===selectedLevel);(selectedInput||name).focus();if(selectedInput)selectedInput.scrollIntoView({block:'center'});
  }
  document.querySelectorAll('[data-building-edit]').forEach(button=>button.addEventListener('click',()=>edit(blocks.find(block=>String(block.id)===button.dataset.buildingEdit))));
  document.getElementById('boq-building-add').addEventListener('click',()=>edit(null));open.addEventListener('click',showRegister);
  document.getElementById('boq-building-close').addEventListener('click',()=>{register.hidden=true;open.hidden=false;});
  const selected=new URL(window.location.href).searchParams.get('edit_block');if(selected){const block=blocks.find(block=>String(block.id)===selected);if(block)edit(block);}
})();
