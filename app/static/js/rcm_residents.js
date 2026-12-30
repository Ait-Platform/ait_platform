/* Resident calculations stay local. Only explicit Save submits the form. */
(() => {
  'use strict';
  const form=document.getElementById('resident-capture');
  if(!form)return;
  const kind=form.elements.identity_kind,identity=form.elements.identity_number;
  const born=form.elements.date_of_birth,age=form.elements.age,sex=form.elements.sex;
  const confirmed=form.elements.dob_confirmed,message=document.getElementById('resident-id-message');
  const confirmation=document.getElementById('resident-dob-confirmation');
  const today=new Date(form.dataset.today+'T00:00:00Z');
  function dateValue(value){
    if(!/^\d{4}-\d{2}-\d{2}$/.test(value))return null;
    const [y,m,d]=value.split('-').map(Number),date=new Date(Date.UTC(y,m-1,d));
    return date.getUTCFullYear()===y&&date.getUTCMonth()===m-1&&date.getUTCDate()===d?date:null;
  }
  function years(date){return today.getUTCFullYear()-date.getUTCFullYear()-((today.getUTCMonth()<date.getUTCMonth()||(today.getUTCMonth()===date.getUTCMonth()&&today.getUTCDate()<date.getUTCDate()))?1:0);}
  function updateAge(){
    const date=dateValue(born.value);age.readOnly=Boolean(date);
    if(date)age.value=date<=today&&years(date)<=150?String(years(date)):'';
  }
  function updateIdentity(){
    confirmation.hidden=kind.value!=='sa_id';message.textContent='';
    if(kind.value!=='sa_id')return;
    const raw=identity.value.replace(/[\s-]+/g,'');
    if(!raw)return;
    if(!/^[0-9]{13}$/.test(raw)){message.textContent='Enter all 13 ID digits.';return;}
    let sum=0;
    [...raw].reverse().forEach((c,index)=>{let n=Number(c);if(index%2)n=n>=5?n*2-9:n*2;sum+=n;});
    if(sum%10||!['0','1'].includes(raw[10])){message.textContent='Check the ID number; its format or checksum is invalid.';return;}
    const candidates=[];
    for(let y=today.getUTCFullYear()-150;y<=today.getUTCFullYear();y++){
      if(y%100!==Number(raw.slice(0,2)))continue;
      const value=String(y).padStart(4,'0')+'-'+raw.slice(2,4)+'-'+raw.slice(4,6),date=dateValue(value);
      if(date&&date<=today&&years(date)>=0&&years(date)<=150)candidates.push(value);
    }
    if(!candidates.length){message.textContent='The ID date of birth is invalid.';return;}
    if(!candidates.includes(born.value))born.value=candidates[candidates.length-1];
    sex.value=Number(raw.slice(6,10))>=5000?'Male':'Female';
    message.textContent='Confirm the full birth year. The ID does not encode its century.';
    updateAge();
  }
  identity.addEventListener('input',()=>{confirmed.checked=false;updateIdentity();});
  kind.addEventListener('change',()=>{confirmed.checked=false;updateIdentity();});
  born.addEventListener('input',()=>{confirmed.checked=false;updateAge();});
  let saving=false,operation;
  const save=document.querySelector('[form="resident-capture"][type="submit"]');
  form.addEventListener('submit',event=>{
    if(saving){event.preventDefault();return;}
    saving=true;if(save)save.disabled=true;
    operation=window.AITProcessing?window.AITProcessing.begin('saving'):null;
  });
  window.addEventListener('pageshow',()=>{saving=false;if(save)save.disabled=false;if(operation&&window.AITProcessing)window.AITProcessing.end(operation);});
  updateAge();updateIdentity();
})();
