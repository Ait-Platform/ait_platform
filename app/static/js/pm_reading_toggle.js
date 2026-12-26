(() => {
  const rows=Array.from(document.querySelectorAll('[data-reading-row]'));
  const button=document.getElementById('reading-toggle');
  const filter=document.getElementById('reading-meter-filter');
  const month=document.getElementById('reading-month-filter');
  const empty=document.getElementById('reading-filter-empty');
  let expanded=false;
  function render(){
    const selected=filter?.value || '';
    const periodFilter=document.getElementById('reading-period-filter');if(periodFilter)periodFilter.value=selected;
    const savedFilter=document.getElementById('capture-view-item');if(savedFilter)savedFilter.value=selected;
    const selectedMonth=month?.value||'';
    const savedMonth=document.getElementById('capture-reading-month');if(savedMonth)savedMonth.value=selectedMonth;
    document.querySelectorAll('[data-reading-completeness]').forEach(item=>{item.hidden=!!selectedMonth&&item.dataset.month!==selectedMonth;});
    const matching=rows.filter(row=>(!selected||row.dataset.meterId===selected)&&(!selectedMonth||row.dataset.month===selectedMonth));
    rows.forEach(row=>{row.hidden=true;});
    matching.forEach((row,index)=>{row.hidden=!expanded && index>=5;});
    if(empty)empty.hidden=matching.length!==0;
    if(button){
      button.hidden=matching.length<=5;
      button.textContent=(expanded?'Show Less':'Show More')+' ('+(expanded?matching.length:Math.min(5,matching.length))+' of '+matching.length+')';
      button.setAttribute('aria-expanded',String(expanded));
      button.classList.toggle('bg-blue-100',!expanded);button.classList.toggle('bg-purple-100',expanded);
    }
  }
  button?.addEventListener('click',()=>{expanded=!expanded;render();});
  function changed(){
    expanded=false;render();const url=new URL(location.href);
    url.searchParams.set('reading_month',month?.value||'');url.searchParams.set('view_item',filter?.value||'');
    history.replaceState(null,'',url);
  }
  filter?.addEventListener('change',changed);
  month?.addEventListener('change',changed);
  render();
})();
