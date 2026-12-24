/* Structured SC content: text leaves are editable; images and table topology stay intact. */
(function () {
  'use strict';
  const node = (tag,text) => { const el=document.createElement(tag);if(text!==undefined)el.textContent=text;return el; };
  function picture(block) {
    if (!['image/png','image/jpeg'].includes(block.mime) || !/^[A-Za-z0-9+/=\r\n]+$/.test(block.data || '')) throw new Error('Invalid SC image');
    const img=node('img');img.src='data:'+block.mime+';base64,'+block.data;img.alt=block.alt_text || '';img.style.cssText='max-width:100%;height:auto;display:block';return img;
  }
  function plain(blocks) {
    return blocks.filter(b=>b.kind!=='image' || b.alt_text).map(b=>b.kind==='image'?b.alt_text:b.kind==='paragraph'?b.text:b.rows.map(row=>row.map(cell=>typeof cell==='string'?cell:plain(cell.blocks)).join('\t')).join('\n')).join('\n');
  }
  function draw(container,blocks,editable=false,onchange=()=>{},patches=[],path=[]) {
    blocks.forEach((block,index)=>{
      const here=[...path,index];
      if(block.kind==='paragraph') {
        if(editable) {
          const input=node('textarea');input.value=block.text;input.rows=Math.max(2,Math.min(12,block.text.split('\n').length+1));input.className='border border-slate-300 rounded p-2 w-full';input.setAttribute('aria-label','Clause text');
          input.addEventListener('input',()=>{block.text=input.value;const key=JSON.stringify([...here,'text']);const old=patches.find(p=>JSON.stringify(p.path)===key);if(old)old.text=input.value;else patches.push({path:[...here,'text'],text:input.value});onchange();});container.append(input);
        } else {const p=node('p',block.text);p.style.whiteSpace='pre-wrap';container.append(p);}
      } else if(block.kind==='image')container.append(picture(block));
      else if(block.kind==='table') {
        if(block.source_image && (!editable || block.text_editable===false) && !block.source_modified) {
          container.append(picture(block.source_image));
          if(editable && block.text_editable===false)container.append(node('p','Merged PDF table preserved as supplied. Revise its source document to change this table.'));
          return;
        }
        const table=node('table');table.className='capture-selector';const body=node('tbody');table.append(body);
        block.rows.forEach((row,ri)=>{const tr=node('tr');row.forEach((cell,ci)=>{
          const td=node('td');tr.append(td);
          if(typeof cell==='string') {
            if(editable) {const input=node('textarea');input.value=cell;input.className='border border-slate-300 p-2 w-full';input.addEventListener('input',()=>{row[ci]=input.value;const path=[...here,'rows',ri,ci];const old=patches.find(p=>JSON.stringify(p.path)===JSON.stringify(path));if(old)old.text=input.value;else patches.push({path,text:input.value});block.source_modified=true;onchange();});td.append(input);}else td.textContent=cell;
          } else {td.colSpan=cell.colspan||1;td.rowSpan=cell.rowspan||1;draw(td,cell.blocks,editable,()=>{block.source_modified=true;onchange();},patches,[...here,'rows',ri,ci,'blocks']);}
        });body.append(tr);});container.append(table);
      }
    });
    return patches;
  }
  function title(clause,index) {
    const number=String(clause.number ?? 'SC-'+String(index).padStart(2,'0')),heading=String(clause.heading || '');
    if(!number)return heading;
    const prefix=heading.trimStart().slice(0,number.length);const boundary=heading.trimStart().slice(number.length,number.length+1);
    return prefix.toLowerCase()===number.toLowerCase() && (!boundary || /[\s.:;\-\u2013\u2014]/.test(boundary)) ? heading : number+(heading?' \u2014 ':'')+heading;
  }
  window.PMSCRich={draw,plain,title};
})();
