/* v4 footer proofs: fixed template margins; verify each imported PDF once, never via display animation. */
import {cached,retain,checksum,cacheKey} from './lease_browser_pdf_cache.js?v=stage2-20261225';
const POLICY='pdf-lib-1.17.1-a4-pagination-v4';
const A4=[595.28,841.89], BASELINES=[24,30,36,18], SCALE=2;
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
function clear(probe,region){
  const {image}=probe;
  const left=Math.max(0,Math.floor((region.x-probe.region.x)*SCALE)),top=Math.max(0,Math.floor((region.y-probe.region.y)*SCALE));
  const right=Math.min(image.width,Math.ceil((region.x+region.width-probe.region.x)*SCALE)),bottom=Math.min(image.height,Math.ceil((region.y+region.height-probe.region.y)*SCALE));
  for(let y=top;y<bottom;y++)for(let x=left;x<right;x++){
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
          if(proof.policy===POLICY&&proof.source===part.sha256&&Array.isArray(proof.pages)&&proof.pages.length&&proof.pages.every(page=>Array.isArray(page.available)&&page.available.length&&Array.isArray(page.transform)&&page.transform.length===6&&Array.isArray(page.masks)&&page.masks.length===0)){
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
        const masks=[]; // Admin supplies the corrected Core; no text detection or source suppression.
        const probe=await footerStrip(page,viewport,signal);
        const available=BASELINES.filter(baseline=>clear(probe,{x:viewport.width/2-50,y:viewport.height-baseline-10,width:100,height:14}));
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
