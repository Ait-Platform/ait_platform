/* Stage 2 only: copy existing pages, append a separate footer band, never rasterise. */
'use strict';
const ORDER=['cover','certificate','core','special_conditions','signature'];
function visibleBox(page){
  const media=page.getMediaBox(),crop=page.getCropBox();
  const x=Math.max(media.x,crop.x),y=Math.max(media.y,crop.y);
  const right=Math.min(media.x+media.width,crop.x+crop.width),top=Math.min(media.y+media.height,crop.y+crop.height);
  if(![x,y,right,top].every(Number.isFinite)||right<=x||top<=y)throw new Error('A source PDF has unsupported page bounds. No content was cropped.');
  return {x,y,width:right-x,height:top-y,media};
}
function numberPage(page,font,index,total){
  const {PDFName,PDFNumber,degrees,rgb}=PDFLib;
  const original=visibleBox(page),rotation=((page.getRotation().angle%360)+360)%360;
  if(![0,90,180,270].includes(rotation))throw new Error('A source page has an unsupported rotation.');
  const unit=page.node.lookupMaybe(PDFName.of('UserUnit'),PDFNumber)?.asNumber()??1;
  if(!Number.isFinite(unit)||unit<=0)throw new Error('A source page has unsupported units.');
  const band=28/unit,baseline=9/unit,size=8/unit;
  const crop={x:original.x,y:original.y,width:original.width,height:original.height};let footer;
  if(rotation===0){crop.y-=band;crop.height+=band;footer={x:crop.x,y:crop.y,width:crop.width,height:band};}
  if(rotation===90){crop.width+=band;footer={x:original.x+original.width,y:crop.y,width:band,height:crop.height};}
  if(rotation===180){crop.height+=band;footer={x:crop.x,y:original.y+original.height,width:crop.width,height:band};}
  if(rotation===270){crop.x-=band;crop.width+=band;footer={x:crop.x,y:crop.y,width:band,height:crop.height};}
  const media=original.media,x=Math.min(media.x,crop.x),y=Math.min(media.y,crop.y);
  page.setMediaBox(x,y,Math.max(media.x+media.width,crop.x+crop.width)-x,Math.max(media.y+media.height,crop.y+crop.height)-y);
  page.setCropBox(crop.x,crop.y,crop.width,crop.height);
  // The band lies outside the original visible page. No original text/graphics are masked.
  page.drawRectangle({...footer,color:rgb(1,1,1),borderWidth:0});
  const label='Page '+index+' of '+total,width=font.widthOfTextAtSize(label,size);let px,py;
  if(width+12/unit>(rotation===0||rotation===180?original.width:original.height))throw new Error('A source page is too narrow for unobscured numbering.');
  if(rotation===0){px=original.x+(original.width-width)/2;py=original.y-band+baseline;}
  if(rotation===90){px=original.x+original.width+band-baseline;py=original.y+(original.height-width)/2;}
  if(rotation===180){px=original.x+(original.width+width)/2;py=original.y+original.height+band-baseline;}
  if(rotation===270){px=original.x-band+baseline;py=original.y+(original.height+width)/2;}
  page.drawText(label,{x:px,y:py,size,font,rotate:degrees(rotation),color:rgb(0.2,0.2,0.2)});
}
self.onunhandledrejection=event=>{event.preventDefault();self.postMessage({error:'Browser assembly could not be completed. Existing PDFs are unchanged.'});};
self.onmessage=async event=>{
  try{
    const {parts,libraryUrl}=event.data,library=new URL(libraryUrl,self.location.origin);
    if(library.origin!==self.location.origin)throw new Error('Invalid PDF library origin.');
    importScripts(library.href);
    if(!Array.isArray(parts)||JSON.stringify(parts.map(part=>part.component))!==JSON.stringify(ORDER))throw new Error('The full lease requires all five components in the approved order.');
    const {PDFDocument,StandardFonts,PDFName,PDFDict}=PDFLib;
    const output=await PDFDocument.create({updateMetadata:false}),sections=[];let expected=0;
    for(const part of parts){
      self.postMessage({progress:'Adding '+part.label+'…'});
      let source=await PDFDocument.load(part.bytes,{updateMetadata:false});
      const count=source.getPageCount();if(!count||expected+count>1000)throw new Error('The source PDF page count is unsupported. No partial lease was produced.');
      const form=source.catalog.lookupMaybe(PDFName.of('AcroForm'),PDFDict);
      if(form&&source.getForm().getFields().length)throw new Error(part.label+' contains interactive or signed PDF fields. Its original remains unchanged; review is required before assembly.');
      if(source.catalog.has(PDFName.of('Perms')))throw new Error(part.label+' has protected signing metadata. Its original remains unchanged.');
      const start=output.getPageCount()+1,pages=await output.copyPages(source,source.getPageIndices());
      for(const page of pages)output.addPage(page);
      expected+=count;sections.push({component:part.component,start,end:output.getPageCount(),sha256:part.sha256});
      source=null;part.bytes=null;await new Promise(resolve=>setTimeout(resolve,0));
    }
    if(output.getPageCount()!==expected)throw new Error('The complete page sequence could not be verified.');
    self.postMessage({progress:'Applying continuous page numbering…'});
    const font=await output.embedFont(StandardFonts.Helvetica);
    output.getPages().forEach((page,index)=>numberPage(page,font,index+1,expected));
    output.setTitle('Full Lease Agreement');output.setCreator('AIT browser lease assembly');
    output.setCreationDate(new Date(0));output.setModificationDate(new Date(0));
    const bytes=await output.save({useObjectStreams:true,addDefaultPage:false});
    const checked=await PDFDocument.load(bytes,{updateMetadata:false});
    if(checked.getPageCount()!==expected)throw new Error('The saved lease page count could not be verified.');
    self.postMessage({bytes:bytes.buffer,pages:expected,sections},[bytes.buffer]);
  }catch(error){self.postMessage({error:error.message||'The Full Lease could not be assembled.'});}
};
