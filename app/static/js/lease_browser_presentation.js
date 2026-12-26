/* v3 footer proofs: fixed template margins; verify each imported PDF once, never via display animation. */
import {cached,retain,checksum,cacheKey} from './lease_browser_pdf_cache.js?v=stage2-20261225';
const POLICY='pdf-lib-1.17.1-a4-pagination-v3';
const A4=[595.28,841.89], BASELINES=[24,30,36,18], SCALE=2;
const overlap=(a,b)=>a.x<b.x+b.width&&a.x+a.width>b.x&&a.y<b.y+b.height&&a.y+a.height>b.y;
const inside=(x,y,box)=>x>=box.x&&x<=box.x+box.width&&y>=box.y&&y<=box.y+box.height;
function textBox(item,styles,viewport,library){
  const t=library.Util.transform(viewport.transform,item.transform),height=Math.hypot(t[2],t[3]);
  const originalScale=Math.hypot(item.transform[0],item.transform[1]);
  if(!height||!originalScale)return null;
  const angle=Math.atan2(t[1],t[0]);
  const width=item.width*Math.hypot(t[0],t[1])/originalScale,style=styles[item.fontName]||{};
  const ascent=typeof style.ascent==='number'?style.ascent:0.9,descent=typeof style.descent==='number'?style.descent:-0.25;
  const direction=[Math.cos(angle),Math.sin(angle)],up=[t[2]/height,t[3]/height],points=[];
  for(const along of [0,width])for(const vertical of [descent*height,ascent*height])points.push([t[4]+direction[0]*along+up[0]*vertical,t[5]+direction[1]*along+up[1]*vertical]);
  const x=Math.min(...points.map(point=>point[0])),y=Math.min(...points.map(point=>point[1]));
  return {x,y,width:Math.max(...points.map(point=>point[0]))-x,height:Math.max(...points.map(point=>point[1]))-y,baseline:t[5],str:item.str,horizontal:Math.abs(angle)<0.02};
}
async function corePagination(page,viewport,library,index,count,wait){
  const text=await wait(page.getTextContent(),'Reading the original Core footer'),items=text.items.filter(item=>typeof item.str==='string'&&item.str.trim()).map(item=>textBox(item,text.styles,viewport,library)).filter(Boolean);
  const footer=items.filter(item=>item.horizontal&&item.y>viewport.height-60&&item.y+item.height<viewport.height-2).sort((a,b)=>a.baseline-b.baseline||a.x-b.x),lines=[];
  for(const item of footer){
    let line=lines.find(line=>Math.abs(line.baseline-item.baseline)<1.5&&item.x-(line.x+line.width)<18&&item.x>=line.x-1);
    if(!line){line={...item,items:[]};lines.push(line);}else{const right=Math.max(line.x+line.width,item.x+item.width),bottom=Math.max(line.y+line.height,item.y+item.height);line.y=Math.min(line.y,item.y);line.width=right-line.x;line.height=bottom-line.y;}
    line.items.push(item);
  }
  const masks=[];
  for(const line of lines){
    const value=line.items.map(item=>item.str).join(' ').replace(/\s+/g,' ').trim();
    const match=/^(?:Final\s+review\s*\|\s*)?Page\s+(\d+)(?:\s*(?:of|\/)\s*(\d+))?$/i.exec(value);
    if(!match||Number(match[1])!==index||(match[2]&&Number(match[2])!==count))continue;
    const box={x:line.x-1.25,y:line.y-1.25,width:line.width+2.5,height:line.height+2.5};
    if(box.x<0||box.y<0||box.x+box.width>viewport.width||box.y+box.height>viewport.height)throw new Error('A Core footer cannot be safely isolated.');
    if(items.some(item=>!line.items.includes(item)&&overlap(box,item)))throw new Error('Core pagination overlaps other wording. No legal content was covered.');
    masks.push(box);
  }
  if(masks.length>1)throw new Error('Core footer pagination is ambiguous. The original PDF is unchanged.');
  return masks;
}
function bounded(signal,promise,label,ms=15000,onTimeout=()=>{}){
  return new Promise((resolve,reject)=>{
    let settled=false;
    const finish=(callback,value)=>{if(settled)return;settled=true;clearTimeout(timer);signal.removeEventListener('abort',cancel);callback(value);};
    const cancel=()=>{try{onTimeout();}catch(_){}finish(reject,signal.reason||new Error(label+' was cancelled. Retry preparation.'));};
    const timer=setTimeout(()=>{try{onTimeout();}catch(_){}finish(reject,new Error(label+' did not finish. The PDF is unchanged; retry preparation.'));},ms);
    signal.addEventListener('abort',cancel,{once:true});
    if(signal.aborted){cancel();return;}
    Promise.resolve(promise).then(value=>finish(resolve,value),error=>finish(reject,error));
  });
}
async function footerStrip(page,viewport,signal){
  const region={x:0,y:viewport.height-62,width:viewport.width,height:62};
  const canvas=document.createElement('canvas');canvas.width=Math.ceil(region.width*SCALE);canvas.height=Math.ceil(region.height*SCALE);
  const context=canvas.getContext('2d',{willReadFrequently:true});
  // Print intent uses Promise scheduling, not requestAnimationFrame in a hidden Output tab.
  const render=page.render({canvasContext:context,viewport:page.getViewport({scale:SCALE}),intent:'print',transform:[1,0,0,1,0,-region.y*SCALE],background:'rgb(255,255,255)'});
  try{await bounded(signal,render.promise,'Verifying the imported PDF footer',15000,()=>render.cancel());return {image:context.getImageData(0,0,canvas.width,canvas.height),region};}
  finally{render.cancel();canvas.width=canvas.height=0;}
}
function clear(probe,region,allowed=[],borderOnly=false){
  const {image}=probe;
  const left=Math.max(0,Math.floor((region.x-probe.region.x)*SCALE)),top=Math.max(0,Math.floor((region.y-probe.region.y)*SCALE));
  const right=Math.min(image.width,Math.ceil((region.x+region.width-probe.region.x)*SCALE)),bottom=Math.min(image.height,Math.ceil((region.y+region.height-probe.region.y)*SCALE));
  for(let y=top;y<bottom;y++)for(let x=left;x<right;x++){
    const px=probe.region.x+(x+0.5)/SCALE,py=probe.region.y+(y+0.5)/SCALE;
    if(allowed.some(box=>inside(px,py,box)))continue;
    if(borderOnly&&x>left+1&&y>top+1&&x<right-2&&y<bottom-2)continue;
    const offset=(y*image.width+x)*4;
    if(Math.min(image.data[offset],image.data[offset+1],image.data[offset+2])<245)return false;
  }
  return true;
}
export async function analyzePresentation(parts,config,{signal,progress}){
  const deadline=Date.now()+60000;
  let library=null,visited=0;const all=[];
  for(const part of parts){
    if(signal.aborted)throw signal.reason||new Error('PDF preparation cancelled.');
    if(part.footerMode==='template'){
      // Verified Stage 1 adapters reserve 16 mm below body content; branding is right-aligned.
      // All generated components share a clear central counter area at these fixed positions.
      part.footerProof={policy:POLICY,kind:'stage1-template',available:BASELINES};
      progress('Using the verified '+part.label+' footer position…',45+Math.min(20,visited));continue;
    }
    const proofKey=cacheKey(part.scope,'footer-'+part.component,POLICY+':'+part.sha256);
    let prior=null;
    try{prior=await bounded(signal,cached(proofKey),'Reading retained footer positions',5000);}catch(error){if(signal.aborted)throw error;}
    if(prior?.blob){
      try{
        const bytes=await prior.blob.arrayBuffer();
        if(bytes.byteLength<1024*1024&&await checksum(bytes)===prior.sha256){
          const proof=JSON.parse(new TextDecoder().decode(bytes));
          if(proof.policy===POLICY&&proof.source===part.sha256&&Array.isArray(proof.pages)&&proof.pages.length&&proof.pages.every(page=>Array.isArray(page.available)&&page.available.length&&Array.isArray(page.transform)&&page.transform.length===6&&Array.isArray(page.masks))){
            part.presentation=proof.pages;all.push(...proof.pages);progress('Reusing the verified '+part.label+' footer positions…',45+Math.min(20,visited));continue;
          }
        }
      }catch(_){} // Invalid derived proof is reverified; source PDFs and history are untouched.
    }
    if(!library){library=await bounded(signal,import(config.runtime),'Loading footer verification');library.GlobalWorkerOptions.workerSrc=config.worker;}
    const task=library.getDocument({data:new Uint8Array(part.bytes.slice(0)),isEvalSupported:false,cMapUrl:config.assets+'cmaps/',cMapPacked:true,standardFontDataUrl:config.assets+'standard_fonts/',wasmUrl:config.assets+'wasm/'});
    const destroy=()=>{task.destroy().catch(()=>{});};
    const wait=(promise,label)=>bounded(signal,promise,label,Math.max(1,Math.min(15000,deadline-Date.now())),destroy);
    try{
      const pdf=await wait(task.promise,'Loading '+part.label);part.presentation=[];
      for(let number=1;number<=pdf.numPages;number++){
        if(signal.aborted)throw signal.reason||new Error('PDF preparation cancelled.');
        if(Date.now()>deadline)throw new Error('Imported PDF footer verification did not finish. Retry preparation; existing PDFs are unchanged.');
        progress('Verifying '+part.label+' footer '+number+' of '+pdf.numPages+'…',45+Math.min(24,visited));
        const page=await wait(pdf.getPage(number),'Loading '+part.label+' page '+number),viewport=page.getViewport({scale:1});
        const sorted=[viewport.width,viewport.height].sort((a,b)=>a-b);
        if(Math.abs(sorted[0]-A4[0])>1||Math.abs(sorted[1]-A4[1])>1)throw new Error(part.label+' contains a non-A4 page. No content was resized or cropped.');
        const masks=part.component==='core'?await corePagination(page,viewport,library,number,pdf.numPages,wait):[];
        if(part.component==='core'&&masks.length!==1)throw new Error('The original Core counter on page '+number+' could not be isolated safely. Its source and legal content are unchanged.');
        const probe=await footerStrip(page,viewport,signal);
        for(const box of masks)if(!clear(probe,box,[],true))throw new Error('The Core footer intersects other graphics. Its content was preserved for review.');
        const available=BASELINES.filter(baseline=>clear(probe,{x:viewport.width/2-50,y:viewport.height-baseline-10,width:100,height:14},masks));
        if(!available.length)throw new Error(part.label+' has no verified clear A4 footer position. Its content was not covered.');
        const entry={width:viewport.width,height:viewport.height,transform:Array.from(viewport.transform),masks,available};
        part.presentation.push(entry);all.push(entry);visited++;page.cleanup();
      }
      const bytes=new TextEncoder().encode(JSON.stringify({policy:POLICY,source:part.sha256,pages:part.presentation}));
      const entry={key:proofKey,blob:new Blob([bytes],{type:'application/json'}),sha256:await checksum(bytes),created:Date.now()};
      try{await bounded(signal,retain(entry),'Retaining verified footer positions',5000);}catch(error){if(signal.aborted)throw error;}
    }finally{await Promise.race([task.destroy().catch(()=>{}),new Promise(resolve=>setTimeout(resolve,1000))]);}
  }
  const baseline=BASELINES.find(value=>all.every(page=>page.available.includes(value)));
  if(baseline===undefined)throw new Error('No common verified A4 footer position is available. No legal content was obscured.');
  return {baseline};
}
