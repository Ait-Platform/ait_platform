/* Stage 1 only: deterministic component layout. No assembly, upload or email. */
'use strict';
const MM=72/25.4, WIDTH=595.28;
const text=value=>value==null?'':String(value);
const para=(value,extra={})=>({text:text(value),margin:[0,0,0,5],preserveLeadingSpaces:true,...extra});
const heading=(value,size=12)=>para(value,{bold:true,fontSize:size,headlineLevel:1,margin:[0,12,0,6]});
function representative(person){
  const rows=[];
  for(const [key,label] of [['name','Representative'],['identity_number','Representative ID'],['capacity','Recorded capacity'],['phone','Representative phone'],['email','Representative email']])if(person?.[key])rows.push(para(label+': '+person[key],{margin:[0,key==='name'?3:0,0,0]}));
  return rows;
}
const certificateLayout={hLineWidth:()=>0.6,vLineWidth:()=>0,hLineColor:()=>'#e0e8ee',paddingLeft:()=>3,paddingRight:()=>3,paddingTop:()=>1.5,paddingBottom:()=>1.5};
function certificateTable(rows,widths=['31%','69%']){return {table:{widths,body:rows},layout:certificateLayout,fontSize:9,margin:[0,0,0,4]};}
function partyBlocks(groups){
  const nodes=[];
  for(const group of groups||[]){
    if(!(group.parties?.length||group.group_representative))continue;
    nodes.push({...heading(group.title,9),color:'#203748'});
    if(group.parties?.length)nodes.push(certificateTable(group.parties.map(p=>[
      {text:group.label,fillColor:'#e8eff3'},
      {stack:[para([p.name,p.identity_number].filter(Boolean).join(' | '),{margin:0}),...(p.representatives||[]).flatMap(representative)],bold:true}
    ])));
    if(group.group_representative)nodes.push({table:{widths:['*'],body:[[{stack:[para('Recorded representative for Lessor(s)',{bold:true}),...representative(group.group_representative)]}]]},layout:{hLineWidth:()=>0.75,vLineWidth:()=>0.75,hLineColor:()=>'#e0e8ee',vLineColor:()=>'#e0e8ee'},margin:[0,3,0,3],fontSize:8});
  }
  return nodes;
}
function certificate(data){
  const nodes=[para('LEASE CERTIFICATE',{alignment:'center',fontSize:15,bold:true,margin:[0,4,0,3]}),para('Schedule of lease particulars',{alignment:'center',fontSize:8,margin:[0,0,0,3]})];
  for(const section of data.sections||[]){
    if(!section.rows?.length)continue;
    nodes.push({...heading(section.title,10),color:'#203748'});
    nodes.push(certificateTable(section.rows.map(row=>[
      {text:text(row.label),fillColor:'#e8eff3'},
      {text:(row.parts||[]).map(part=>text(Object.prototype.hasOwnProperty.call(part,'token')?part.value:part.text)).join(''),bold:true,fontSize:row.label==='Lease reference'?7.5:9}
    ])));
    nodes.push(...partyBlocks(section.party_blocks));
  }
  if(data.signing_rows?.length){
    nodes.push({...heading('Signing Particulars',10),color:'#203748'});
    nodes.push({table:{headerRows:1,widths:['40%','30%','30%'],body:[['Contracting party','Place of signing','Date of signing'].map(value=>({text:value,bold:true,fillColor:'#e8eff3'})),...data.signing_rows.map(row=>[row.role+': '+(row.name||row.identity_number||''),row.place||'—',row.date||'—'])]},layout:certificateLayout,fontSize:9});
  }
  return nodes;
}
function cover(data){
  const nodes=[para('AGREEMENT OF LEASE',{fontSize:17,bold:true,margin:[0,200,0,12]})];
  if(data.debtor_code)nodes.push(para('Debtor Code: '+data.debtor_code));
  if(data.premises_name)nodes.push(para(data.premises_name,{bold:true}));
  if(data.premises_address)nodes.push(para(data.premises_address));
  for(const group of data.party_blocks||[]){
    if(!group.parties?.length)continue;
    nodes.push(heading(group.title));
    for(const party of group.parties)nodes.push(para(party.name+(party.identity_number?' | '+party.identity_number:'')));
  }
  return [{stack:nodes,alignment:'center'}];
}
function signatures(data){
  const nodes=[heading('SIGNATURES',17)];
  if(data.debtor_code)nodes.push(para('Debtor Code: '+data.debtor_code));
  for(const party of data.signature_rows||[]){
    const group=[para(party.statement,{bold:true}),heading(party.heading)];
    for(const signer of party.signers||[]){
      if(party.role==='Lessee'&&signer.name&&signer.name!==signer.printed_name)group.push(para('For and on behalf of: '+signer.name));
      if(signer.additional_particulars)group.push(para('Signing particulars: '+signer.additional_particulars));
      group.push(para((party.role==='Lessor'?'Authorised Representative':'Name')+': '+(signer.printed_name||'________________________________')));
      if(party.role==='Lessor'||signer.capacity)group.push(para('Capacity: '+(signer.capacity||'________________________________')));
      group.push(para('Signature: ____________________________________________',{margin:[0,15,0,5]}));
    }
    group.push({table:{widths:['50%','50%'],body:[1,2].map(n=>['Witness '+n+' - Name: ________________________','Signature: ____________________________'])},layout:{hLineWidth:()=>0,vLineWidth:()=>0,paddingTop:()=>9,paddingBottom:()=>9,paddingLeft:()=>0,paddingRight:()=>6},fontSize:11});
    nodes.push({stack:group,margin:[0,8,0,12]});
    nodes.push({canvas:[{type:'line',x1:0,y1:0,x2:WIDTH-34*MM,y2:0,lineWidth:0.75,lineColor:'#bbbbbb'}],margin:[0,0,0,10]});
  }
  return nodes;
}
function image(block){
  if(!['image/png','image/jpeg'].includes(block.mime)||!/^([A-Za-z0-9+/=\r\n]+)$/.test(block.data||''))throw new Error('Unsupported saved SC image.');
  return {image:'data:'+block.mime+';base64,'+block.data.replace(/[\r\n]/g,''),fit:[WIDTH-34*MM,240*MM],margin:[0,4,0,4]};
}
function table(block){
  if(block.source_image&&!block.source_modified)return image(block.source_image);
  const grid=[];
  (block.rows||[]).forEach((row,r)=>{
    grid[r]??=[];let c=0;
    for(const cell of row){
      while(grid[r][c]!==undefined)c++;
      const object=cell&&typeof cell==='object',cols=object?Number(cell.colspan||1):1,rows=object?Number(cell.rowspan||1):1;
      if(!Number.isInteger(cols)||cols<1||cols>100||!Number.isInteger(rows)||rows<1||rows>500)throw new Error('Unsupported saved SC table span.');
      grid[r][c]={stack:object?blocks(cell.blocks):[para(cell,{margin:0})],colSpan:cols,rowSpan:rows,bold:r===0};
      for(let y=r;y<r+rows;y++){grid[y]??=[];for(let x=c;x<c+cols;x++)if(y!==r||x!==c)grid[y][x]={};}
      c+=cols;
    }
  });
  if(!grid.length)throw new Error('Empty saved SC table.');
  const columns=Math.max(...grid.map(row=>row.length));
  for(const row of grid)for(let c=0;c<columns;c++)row[c]??={text:''};
  return {table:{headerRows:1,widths:Array(columns).fill('*'),body:grid},layout:{hLineWidth:()=>0.75,vLineWidth:()=>0.75,hLineColor:()=>'#888888',vLineColor:()=>'#888888',paddingLeft:()=>5.25,paddingRight:()=>5.25,paddingTop:()=>3.75,paddingBottom:()=>3.75},margin:[0,6,0,6]};
}
function blocks(values){
  return (values||[]).map(block=>{
    if(block.kind==='paragraph')return para(block.text,{bold:!!block.heading});
    if(block.kind==='image')return image(block);
    if(block.kind==='table')return table(block);
    throw new Error('Unsupported saved SC element. No partial PDF was generated.');
  });
}
function conditions(data){
  if(data.omitted)return [heading('SPECIAL CONDITIONS',17),para('None.')];
  const nodes=[];if(data.title)nodes.push(heading(data.title,17));
  for(const clause of data.clauses||[]){
    if(clause.display_heading)nodes.push(heading(clause.display_heading));
    nodes.push(...(clause.blocks?blocks(clause.blocks):[para(clause.text)]));
  }
  return nodes;
}
async function fonts(base){
  const names={normal:'Regular',bold:'Bold',italics:'Italic',bolditalics:'BoldItalic'};const map={};
  for(const [style,suffix] of Object.entries(names)){
    const name='LiberationSans-'+suffix+'.ttf';const response=await fetch(base+name,{credentials:'same-origin'});
    if(!response.ok)throw new Error('The approved document font could not be loaded.');
    const bytes=new Uint8Array(await response.arrayBuffer());let binary='';
    for(let i=0;i<bytes.length;i+=32768)binary+=String.fromCharCode(...bytes.subarray(i,i+32768));
    pdfMake.vfs[name]=btoa(binary);map[style]=name;
  }
  pdfMake.fonts={LeaseSans:map};
}
self.onunhandledrejection=event=>{event.preventDefault();self.postMessage({error:'The local PDF layout could not be completed. No partial document was retained.'});};
self.onmessage=async event=>{
  try{
    const recipe=event.data;
    if(!['cover','certificate','special_conditions','signature'].includes(recipe.component))throw new Error('Component generation is unavailable.');
    const base=new URL(recipe.vendor_url,self.location.origin);
    if(base.origin!==self.location.origin)throw new Error('Invalid library origin.');
    importScripts(new URL('pdfmake-0.2.20.min.js',base).href);pdfMake.vfs={};await fonts(base.href);
    const key=recipe.component,content=({cover,certificate,special_conditions:conditions,signature:signatures})[key](recipe.data);
    const doc={pageSize:'A4',pageMargins:key==='certificate'?[14*MM,12*MM,14*MM,16*MM]:[17*MM,16*MM,17*MM,16*MM],
      defaultStyle:{font:'LeaseSans',fontSize:key==='certificate'?10:11,lineHeight:key==='certificate'?1.2:1.4},
      info:{title:'AIT Lease — '+recipe.label,creator:'AIT browser component generation',subject:'Individual component — Stage 1 review'},content,
      pageBreakBefore:(node,following,next,previous)=>node.headlineLevel===1&&following.length===0&&previous.length>0};
    if(key==='cover')doc.footer=(page,count)=>page===count?{text:'Powered by AIT Standard Lease',alignment:'right',margin:[17*MM,0,17*MM,0],fontSize:9}:null;
    if(key==='certificate'){
      if(recipe.data.review_draft!==false)doc.header={text:'DRAFT — FOR REVIEW ONLY — NOT FOR SIGNATURE OR ISSUANCE',alignment:'center',fontSize:7,margin:[14*MM,6,14*MM,0]};
      doc.footer={text:'Powered by AIT | PROPERTY MANAGEMENT',alignment:'right',fontSize:8,margin:[14*MM,4,14*MM,0]};
    }
    const buffer=await new Promise((resolve,reject)=>{try{pdfMake.createPdf(doc).getBuffer(resolve);}catch(error){reject(error);}});
    const bytes=new Uint8Array(buffer);self.postMessage({bytes:bytes.buffer},[bytes.buffer]);
  }catch(error){self.postMessage({error:error.message||'The component could not be generated.'});}
};
