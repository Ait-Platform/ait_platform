(() => {
  const filter=document.getElementById('statement-account-filter');if(!filter)return;
  const month=document.getElementById('statement-month-filter');
  const rows=Array.from(document.querySelectorAll('[data-statement-row]'));
  function render(){
    const selected=filter.value;
    rows.forEach(row=>{row.hidden=(!!selected && row.dataset.accountId!==selected)||(!!(month&&month.value) && row.dataset.month!==month.value);});
    const empty=document.getElementById('statement-filter-empty');if(empty)empty.hidden=rows.some(row=>!row.hidden);
    document.getElementById('capture-view-item').value=selected;
    document.querySelectorAll('[data-statement-month]').forEach(input=>{input.value=(month&&month.value)||'';});
    const output=document.getElementById('statement-output'),target=new URL(output.dataset.outputBase,document.baseURI);
    target.searchParams.set('item_id',selected);target.searchParams.set('by_month',(month&&month.value)||'');output.href=target.href;
    const current=new URL(window.location.href);current.searchParams.set('view_item',selected);current.searchParams.set('statement_month',(month&&month.value)||'');window.history.replaceState(null,'',current.href);
  }
  filter.addEventListener('change',render);if(month)month.addEventListener('change',render);render();
})();
