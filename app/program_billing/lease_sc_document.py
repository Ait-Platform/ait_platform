"""Bounded Word/PDF -> editable SC blocks. No database or source-document writes."""
import base64,json,re
from copy import deepcopy
from io import BytesIO
from zipfile import ZipFile
from lxml import etree as ET

W='http://schemas.openxmlformats.org/wordprocessingml/2006/main'
R='http://schemas.openxmlformats.org/officeDocument/2006/relationships'
A='http://schemas.openxmlformats.org/drawingml/2006/main'
MAX_BLOCKS=6000


def image(data):
    from PIL import Image,UnidentifiedImageError
    try:picture_source=Image.open(BytesIO(data))
    except (UnidentifiedImageError,OSError):raise ValueError('An embedded image format is unsupported or damaged; replacement stopped without omitting it.') from None
    with picture_source as picture:
        if picture.width*picture.height>20000000 or getattr(picture,'n_frames',1)!=1:raise ValueError('Use static source images below 20 million pixels.')
        picture.load();kind=picture.format
        if kind not in ('PNG','JPEG'):
            output=BytesIO();picture.convert('RGBA').save(output,format='PNG');data=output.getvalue();kind='PNG'
        return dict(kind='image',mime='image/png' if kind=='PNG' else 'image/jpeg',data=base64.b64encode(data).decode('ascii'),width=picture.width,height=picture.height)


def _number(value,kind):
    if not 0<=value<=100000:raise ValueError('Automatic list numbering is outside the supported range.')
    if kind in ('decimal','decimalZero'):return str(value).zfill(2 if kind=='decimalZero' else 1)
    if kind in ('lowerLetter','upperLetter'):
        result=''
        while value: value,remainder=divmod(value-1,26);result=chr(97+remainder)+result
        return result.upper() if kind=='upperLetter' else result
    if kind in ('lowerRoman','upperRoman'):
        result=''
        for n,label in ((1000,'M'),(900,'CM'),(500,'D'),(400,'CD'),(100,'C'),(90,'XC'),(50,'L'),(40,'XL'),(10,'X'),(9,'IX'),(5,'V'),(4,'IV'),(1,'I')):
            while value>=n:result+=label;value-=n
        return result.lower() if kind=='lowerRoman' else result
    if kind=='bullet':return ''
    raise ValueError('Unsupported automatic numbering format: '+kind)



def page_number(value):
    return bool(re.fullmatch(r'\s*(?:(?:page|p\.?|bladsy)\s*)?(?:\d+|[ivxlcdm]+)(?:\s*(?:of|/|van)\s*(?:\d+|[ivxlcdm]+))?\s*',value,re.I))


def substantive_margin(value):
    """Do not silently drop obligations, signatures or financial terms in a margin."""
    compact=' '.join(value.split())
    if len(compact)<140 and re.match(r'^(?:(?:special|supplementary) conditions|(?:agreement of |residential |commercial )?lease(?: agreement)?)\b',compact,re.I) and not re.search(r'\b(?:shall|must|payable|signed|signature|account)\b|\bR\s*\d',compact,re.I):return False
    return bool(re.search(r'\b(?:shall|must|agree[sd]?|undertakes?|liable|liability|payable|subject to|deposit|account|signed|signature|witness|indemnity|termination|consent|guarantee|surety)\b|\bR\s*\d+[,.]\d+',value,re.I))

def word_blocks(payload,warnings=None):
    import posixpath
    warnings=warnings if warnings is not None else []
    parser=ET.XMLParser(resolve_entities=False,load_dtd=False,no_network=True)
    q=lambda name:'{'+W+'}'+name
    with ZipFile(BytesIO(payload)) as archive:
        read=lambda name:ET.fromstring(archive.read(name),parser=parser)
        root=read('word/document.xml')
        # OOXML Choice and Fallback represent one object, never two graphics.
        mc='{http://schemas.openxmlformats.org/markup-compatibility/2006}'
        supported={W,R,A,'http://schemas.openxmlformats.org/drawingml/2006/picture',
            'http://schemas.openxmlformats.org/drawingml/2006/wordprocessingDrawing',
            'http://schemas.microsoft.com/office/word/2010/wordprocessingShape',
            'http://schemas.microsoft.com/office/word/2010/wordprocessingGroup'}
        for alternate in list(root.iter(mc+'AlternateContent')):
            chosen=next((node for node in alternate if node.tag==mc+'Choice' and
                all(node.nsmap.get(prefix) in supported for prefix in node.get('Requires','').split())),None)
            if chosen is None:chosen=alternate.find(mc+'Fallback')
            if chosen is None:raise ValueError('A Word graphic has no supported alternative; no content was omitted.')
            parent=alternate.getparent();position=parent.index(alternate)
            for node in list(chosen):parent.insert(position,node);position+=1
            parent.remove(alternate)
        styles={};definitions={};instances={};counters={}
        if root.find('.//'+q('hyperlink')) is not None:warnings.append('Word hyperlink wording is preserved; link destinations are not retained in editable conditions. Review any substantive linked references.')
        if any(root.find('.//'+q(tag)) is not None for tag in ('del','ins','moveFrom','moveTo')):raise ValueError('Resolve tracked changes before SC import.')
        margin_before=[];margin_after=[];seen_margin_images=set()
        for name in archive.namelist():
            if re.fullmatch(r'word/(header|footer)\d+\.xml',name):
                margin=read(name);wording=' '.join(node.text or '' for node in margin.iter(q('t')))
                if substantive_margin(wording):raise ValueError('Potential substantive wording in '+name.rsplit('/',1)[-1]+': '+wording[:160]+'. Replacement stopped to avoid losing it.')
                # Routine running text/page fields are ignored. Preserve embedded margin graphics once.
                relname='word/_rels/'+name.rsplit('/',1)[-1]+'.rels'
                refs={node.get('Id'):node for node in read(relname)} if relname in archive.namelist() else {}
                for blip in margin.iter('{'+A+'}blip'):
                    ref=refs.get(blip.get('{'+R+'}embed'))
                    if ref is None or ref.get('TargetMode')=='External':raise ValueError('A header/footer graphic is unavailable; replacement stopped to avoid image loss.')
                    target=posixpath.normpath(posixpath.join('word',ref.get('Target','')))
                    if not target.startswith('word/media/'):raise ValueError('Unsupported header/footer image relationship.')
                    data=archive.read(target)
                    if data not in seen_margin_images:
                        seen_margin_images.add(data);(margin_before if '/header' in name else margin_after).append(image(data))
            if re.search(r'word/(footnotes|endnotes|comments)\.xml$',name) and (any(node.text for node in read(name).iter(q('t'))) or read(name).find('.//{'+A+'}blip') is not None):raise ValueError('Potential substantive notes/comments in '+name.rsplit('/',1)[-1]+'. These elements are not yet supported; replacement stopped without discarding them.')
        if 'word/styles.xml' in archive.namelist():styles={node.get(q('styleId')):node for node in read('word/styles.xml').findall(q('style'))}
        if 'word/numbering.xml' in archive.namelist():
            numbering=read('word/numbering.xml')
            definitions={node.get(q('abstractNumId')):{int(level.get(q('ilvl'))):level for level in node.findall(q('lvl'))} for node in numbering.findall(q('abstractNum'))}
            for node in numbering.findall(q('num')):
                abstract=node.find(q('abstractNumId'));instances[node.get(q('numId'))]=(abstract.get(q('val')) if abstract is not None else None,{int(level.get(q('ilvl'))):level for level in node.findall(q('lvlOverride'))})
        relations={}
        if 'word/_rels/document.xml.rels' in archive.namelist():relations={node.get('Id'):node for node in read('word/_rels/document.xml.rels')}
        def properties(p):
            result={};seen=set();style=p.find('./'+q('pPr')+'/'+q('pStyle'));sid=style.get(q('val')) if style is not None else None
            chain=[]
            while sid in styles and sid not in seen:
                seen.add(sid);node=styles[sid];chain.insert(0,node.find(q('pPr')));base=node.find(q('basedOn'));sid=base.get(q('val')) if base is not None else None
            chain.append(p.find(q('pPr')))
            numbering={}
            for props in chain:
                if props is not None:
                    for child in props:
                        if child.tag==q('numPr'):
                            for member in child:numbering[member.tag]=deepcopy(member)
                        else:result[ET.QName(child).localname]=child
            if numbering:
                result['numPr']=ET.Element(q('numPr'))
                result['numPr'].extend(numbering.values())
            return result,style.get(q('val'),'') if style is not None else ''
        def paragraph(p):
            props,sid=properties(p);prefix='';ilvl=None
            num=props.get('numPr')
            if num is not None:
                identifier=num.find(q('numId'));level=num.find(q('ilvl'));nid=identifier.get(q('val')) if identifier is not None else None;ilvl=int(level.get(q('val'),'0')) if level is not None else 0
                if not 0<=ilvl<=8:raise ValueError('Unsupported automatic list nesting.')
                if nid is None:raise ValueError('Automatic numbering source is missing.')
                if nid and nid!='0':
                    if nid not in instances:raise ValueError('Automatic numbering source is missing.')
                    abstract,overrides=instances[nid];levels=definitions.get(abstract,{})
                    override=overrides.get(ilvl);spec=override.find(q('lvl')) if override is not None else None
                    if spec is None:spec=levels.get(ilvl)
                    if spec is None:raise ValueError('Automatic numbering level is missing.')
                    counter=counters.setdefault(nid,{})
                    if ilvl not in counter:
                        start=override.find(q('startOverride')) if override is not None else None
                        if start is None:start=spec.find(q('start'))
                        counter[ilvl]=int(start.get(q('val'),'1')) if start is not None else 1
                    else:counter[ilvl]+=1
                    for child in list(counter):
                        if child>ilvl:
                            restart=levels.get(child,spec).find(q('lvlRestart'))
                            trigger=int(restart.get(q('val'))) if restart is not None else child
                            if trigger and ilvl<trigger:del counter[child]
                    mask=spec.find(q('lvlText'));fmt=spec.find(q('numFmt'));kind=fmt.get(q('val'),'decimal') if fmt is not None else 'decimal'
                    prefix=mask.get(q('val'),'') if mask is not None else ''
                    for n in range(9):
                        prior=levels.get(n,spec);f=prior.find(q('numFmt'));start=prior.find(q('start'));v=counter.get(n,int(start.get(q('val'),'1')) if start is not None else 1)
                        legal=spec.find(q('isLgl'))
                        prefix=prefix.replace('%'+str(n+1),_number(v,'decimal' if legal is not None else f.get(q('val'),'decimal') if f is not None else kind))
                    if not prefix:raise ValueError('Automatic numbering label could not be preserved.')
            fields=[node.text or '' for node in p.iter(q('instrText'))]+[node.get(q('instr'),'') for node in p.iter(q('fldSimple'))]
            visible=''.join(node.text or '' for node in p.iter(q('t')))
            if fields and re.match(r'\s*(?:PAGE|NUMPAGES|SECTIONPAGES)\b',' '.join(fields),re.I) and (not visible.strip() or page_number(visible)):return []
            if fields and not visible.strip() and p.find('.//{'+A+'}blip') is None and p.find('.//{urn:schemas-microsoft-com:vml}imagedata') is None:raise ValueError('A Word field has no saved visible result. Replacement stopped to avoid losing substantive content.')
            if p.find('.//{http://schemas.openxmlformats.org/drawingml/2006/chart}chart') is not None or p.find('.//{http://schemas.openxmlformats.org/drawingml/2006/diagram}relIds') is not None:raise ValueError('Embedded Word charts/SmartArt are unsupported; replacement stopped to avoid losing graphics or labels.')
            if p.find('.//'+q('txbxContent')) is not None and 'Review the reading order of Word text boxes in the preview.' not in warnings:warnings.append('Review the reading order of Word text boxes in the preview.')
            suffix=spec.find(q('suff')) if prefix else None
            separator=' ' if suffix is not None and suffix.get(q('val'))=='space' else '' if suffix is not None and suffix.get(q('val'))=='nothing' else '\t'
            result=[];parts=[prefix+separator if prefix else ''];outline=props.get('outlineLvl');heading=bool(re.match(r'heading[1-9]$',sid,re.I) or outline is not None);heading_level=int(outline.get(q('val'),'0'))+1 if outline is not None else int(sid[-1]) if re.match(r'heading[1-9]$',sid,re.I) else None
            def flush():
                if parts:result.append(dict(kind='paragraph',text=''.join(parts),heading=heading,heading_level=heading_level,numbering_level=ilvl,literal=True));parts.clear()
            if p.find('.//'+q('ruby')) is not None:raise ValueError('Word phonetic/ruby annotations are unsupported; replacement stopped to avoid changing wording.')
            for graphic in p.findall('.//{'+A+'}graphicData'):
                if not any(graphic.find('.//'+tag) is not None for tag in ('{'+A+'}blip',q('txbxContent'))):raise ValueError('An embedded Word graphic has no extractable image or text; replacement stopped to avoid content loss.')
            for node in p.iter():
                if node.tag==q('t'):parts.append(node.text or '')
                elif node.tag==q('tab'):parts.append('\t')
                elif node.tag==q('noBreakHyphen'):parts.append('\u2011')
                elif node.tag==q('softHyphen'):parts.append('\u00ad')
                elif node.tag==q('sym'):raise ValueError('A font-specific Word symbol cannot be mapped reliably; replacement stopped to avoid changing wording.')
                elif node.tag in (q('br'),q('cr')):parts.append('\n')
                elif node.tag in ('{'+A+'}blip','{urn:schemas-microsoft-com:vml}imagedata'):
                    flush();rel=relations.get(node.get('{'+R+'}embed') or node.get('{'+R+'}id'))
                    if rel is None or rel.get('TargetMode')=='External':raise ValueError('An external or missing image cannot be imported.')
                    target=posixpath.normpath(posixpath.join('word',rel.get('Target','')))
                    if not target.startswith('word/media/'):raise ValueError('Unsupported embedded image path.')
                    result.append(image(archive.read(target)))
                elif node.tag==q('object'):raise ValueError('Embedded OLE objects are unsupported; replacement stopped to avoid substantive content loss.')
                elif node.tag==q('pict') and node.find('.//{urn:schemas-microsoft-com:vml}imagedata') is None and node.find('.//'+q('txbxContent')) is None:raise ValueError('This legacy Word drawing has no extractable text or image; replacement stopped to avoid content loss.')
            flush();return result
        def walk(parent,depth=0):
            if depth>6:raise ValueError('Nested document tables exceed the supported depth.')
            result=[]
            for node in parent:
                if node.tag==q('p'):result.extend(paragraph(node))
                elif node.tag==q('tbl'):
                    rows=[];anchors={}
                    for tr in node.findall(q('tr')):
                        cells=[];column=0
                        gap=tr.find('./'+q('trPr')+'/'+q('gridBefore'))
                        if gap is not None:
                            column=int(gap.get(q('val'),'0'))
                            if not 0<=column<=100:raise ValueError('Unsupported table gap width.')
                            if column:cells.append(dict(blocks=[],colspan=column,rowspan=1))
                        for cell in tr.findall(q('tc')):
                            span=cell.find('./'+q('tcPr')+'/'+q('gridSpan'));merge=cell.find('./'+q('tcPr')+'/'+q('vMerge'));width=int(span.get(q('val'),'1')) if span is not None else 1
                            if not 1<=width<=100:raise ValueError('Unsupported table cell span.')
                            blocks=walk(cell,depth+1)
                            horizontal=cell.find('./'+q('tcPr')+'/'+q('hMerge'))
                            if horizontal is not None and horizontal.get(q('val'),'continue')=='continue':
                                if not cells or not cells[-1].get('horizontal_merge') or merge is not None:raise ValueError('Ambiguous combined table merges are unsupported; replacement stopped without dropping cell wording.')
                                cells[-1]['colspan']+=width;cells[-1]['blocks'].extend(blocks);column+=width;continue
                            if merge is not None and merge.get(q('val'),'continue')=='continue':
                                anchor=anchors.get(column)
                                if anchor is None or anchor['colspan']!=width or any(anchors.get(n) is not anchor for n in range(column,column+width)) or any(block.get('text','').strip() or block['kind']!='paragraph' for block in blocks):raise ValueError('Merged table continuation requires source review; no cell text was dropped.')
                                anchor['rowspan']+=1
                            else:
                                entry=dict(blocks=blocks,colspan=width,rowspan=1);cells.append(entry)
                                if horizontal is not None:entry['horizontal_merge']=True
                                for n in range(column,column+width):
                                    if merge is not None:anchors[n]=entry
                                    else:anchors.pop(n,None)
                            column+=width
                        gap=tr.find('./'+q('trPr')+'/'+q('gridAfter'))
                        if gap is not None:
                            trailing=int(gap.get(q('val'),'0'))
                            if not 0<=trailing<=100:raise ValueError('Unsupported table gap width.')
                            if trailing:cells.append(dict(blocks=[],colspan=trailing,rowspan=1))
                        rows.append(cells)
                    result.append(dict(kind='table',rows=rows))
                elif node.tag in (q('sdt'),q('sdtContent'),q('customXml')):result.extend(walk(node,depth+1))
                elif node.tag not in tuple(q(tag) for tag in ('sectPr','tcPr','sdtPr','sdtEndPr','bookmarkStart','bookmarkEnd','proofErr','permStart','permEnd')):raise ValueError('Unsupported Word element: '+ET.QName(node).localname+'. Replacement stopped without dropping its content.')
            return result
        body=root.find(q('body'))
        if body is None:raise ValueError('The Word document body is missing.')
        return margin_before+walk(body)+margin_after



def pdf_blocks(payload,warnings=None):
    import fitz
    from collections import Counter
    result=[];warnings=warnings if warnings is not None else []
    with fitz.open(stream=payload,filetype='pdf') as document:
        if document.needs_pass or not 1<=len(document)<=150:raise ValueError('Use an unencrypted PDF of 1 to 150 pages.')
        if document.embfile_count():raise ValueError('Embedded PDF attachments are unsupported and may contain substantive content; replacement stopped.')
        margin_counts=Counter()
        def key(value):return re.sub(r'\d+','#',' '.join(value.casefold().split()))
        for page in document:
            candidates=set()
            for block in page.get_text('dict',flags=fitz.TEXTFLAGS_DICT & ~fitz.TEXT_PRESERVE_IMAGES)['blocks']:
                for line in block.get('lines',[]):
                    rect=fitz.Rect(line['bbox']);value=''.join(span['text'] for span in line['spans'])
                    if rect.y1<page.rect.height*.10 or rect.y0>page.rect.height*.90:candidates.add(key(value))
            margin_counts.update(candidates)
        searchable=False
        for page_index,page in enumerate(document):
            if any(annotation.type[0]!=1 for annotation in page.annots() or []):raise ValueError('PDF annotations contain potential substantive content that cannot be imported safely; replacement stopped.')
            if list(page.widgets() or []):raise ValueError('PDF form fields are unsupported and may contain substantive values; replacement stopped.')
            if page.get_links():warnings.append('PDF page '+str(page_index+1)+' contains links: their visible wording is preserved, but link destinations are not retained in editable conditions.')
            raw=page.get_text('dict',sort=True)['blocks'];pictures=[block for block in raw if block['type']==1]
            lines=[]
            for block in raw:
                if block['type']!=0:continue
                for line in block['lines']:
                    rect=fitz.Rect(line['bbox']);value=''.join(span['text'] for span in line['spans'])
                    margin=rect.y1<page.rect.height*.10 or rect.y0>page.rect.height*.90
                    repeated=margin_counts[key(value)]>=max(2,(len(document)+1)//2)
                    if margin and (page_number(value) or repeated):
                        if not page_number(value) and substantive_margin(value):raise ValueError('Potential substantive running text on PDF page '+str(page_index+1)+': '+value[:160]+'. Replacement stopped rather than omitting it.')
                        continue
                    lines.append((rect,value,line))
            if any(value.strip() for _,value,_ in lines):searchable=True
            elif pictures:warnings.append('PDF page '+str(page_index+1)+' contains image content without searchable body text; its images are preserved but their wording is not editable text.')
            tables=page.find_tables().tables;events=[]
            for table in tables:
                values=table.extract();rows=[]
                for ri,values_row in enumerate(values):
                    cells=[]
                    for ci,value in enumerate(values_row):
                        blocks=[dict(kind='paragraph',text=value or '',literal=True)];rect=table.rows[ri].cells[ci]
                        if rect:
                            for picture in pictures:
                                if fitz.Rect(rect).contains(fitz.Rect(picture['bbox'])):blocks.append(image(picture['image']))
                        cells.append(dict(blocks=blocks,colspan=1,rowspan=1))
                    rows.append(cells)
                crop=image(page.get_pixmap(matrix=fitz.Matrix(1.5,1.5),clip=fitz.Rect(table.bbox)).tobytes('png'))
                events.append((table.bbox[1],table.bbox[0],dict(kind='table',rows=rows,source_image=crop,text_editable=all(cell is not None for row in table.rows for cell in row.cells))))
            if any(not event[2].get('text_editable',True) for event in events):warnings.append('Merged PDF table on page '+str(page_index+1)+' is preserved as supplied; cell text editing for that table is unsupported.')
            # Preserve vector graphics with their enclosed labels as immutable source-image regions.
            regions=[]
            for drawing in page.get_drawings():
                rect=fitz.Rect(drawing['rect'])
                if rect.width<=5 or rect.height<=5 or any(fitz.Rect(table.bbox).contains(rect) for table in tables):continue
                if rect.get_area()>page.rect.get_area()*.85 and drawing.get('fill') is None:continue  # ordinary page frame
                merged=True
                while merged:
                    merged=False
                    for old in list(regions):
                        if old.intersects(rect):rect=rect|old;regions.remove(old);merged=True
                regions.append(rect)
            expanded=[]
            for rect in regions:
                rect=fitz.Rect(rect.x0-2,rect.y0-2,rect.x1+2,rect.y1+2)&page.rect
                changed=True;rounds=0
                while changed:
                    previous=tuple(rect);rounds+=1
                    for box,_,_ in lines:
                        if rect.intersects(box):rect=rect|box
                    for picture in pictures:
                        box=fitz.Rect(picture['bbox'])
                        if rect.intersects(box):rect=rect|box
                    for table in tables:
                        box=fitz.Rect(table.bbox)
                        if rect.intersects(box):rect=rect|box
                    for old in list(expanded):
                        if rect.intersects(old):rect=rect|old;expanded.remove(old)
                    changed=tuple(rect)!=previous
                    if rounds>100:raise ValueError('Overlapping PDF graphics cannot be isolated reliably; replacement stopped to avoid content loss.')
                expanded.append(rect&page.rect)
            regions=expanded
            if regions:warnings.append('Vector artwork on PDF page '+str(page_index+1)+' is preserved as source images; review fine detail and any enclosed wording, which is not separately editable.')
            events=[event for event in events if not any(rect.intersects(fitz.Rect(table.bbox)) for rect in regions for table in tables if event[0]==table.bbox[1] and event[1]==table.bbox[0])]
            for rect in regions:
                block=image(page.get_pixmap(matrix=fitz.Matrix(1.5,1.5),clip=rect).tobytes('png'))
                block['alt_text']='\n'.join(value for box,value,_ in lines if rect.contains(box))
                events.append((rect.y0,rect.x0,block))
            protected=[fitz.Rect(table.bbox) for table in tables]+regions
            for block in raw:
                if block['type']==1:
                    box=fitz.Rect(block['bbox'])
                    if not any(rect.intersects(box) for rect in protected):events.append((box.y0,box.x0,image(block['image'])))
            for rect,value,line in lines:
                if any(box.contains(rect.tl) for box in protected):continue
                spans=[span for span in line['spans'] if span['text'].strip()]
                bold=bool(spans) and all(span['flags']&16 for span in spans)
                events.append((rect.y0,rect.x0,dict(kind='paragraph',text=value,heading=bold,numbering_level=None,literal=True)))
            # Multiple text columns can have an ambiguous automatic reading order: flag this for preview.
            if any(box.width<page.rect.width*.4 and box.x0>page.rect.width*.5 for box,_,_ in lines):
                warning='PDF page '+str(page_index+1)+' may contain columns; review reading order in the preview.'
                if warning not in warnings:warnings.append(warning)
            result.extend(event[2] for event in sorted(events,key=lambda event:(event[0],event[1])))
        if not searchable:raise ValueError('This PDF has no searchable body text. Scanned-only PDF import is unsupported; no OCR wording or conditions were generated.')
    return result


def clauses_from(blocks):
    """Group source content without requiring, inventing or renumbering SC headings."""
    from .lease_sc_blocks import plain_text
    if len(blocks)>MAX_BLOCKS:raise ValueError('The document exceeds the supported content-block limit.')
    clauses=[];active=None;document_title='';title_blocks=[]
    wrapper=re.compile(r'^\s*(?:SPECIAL|SUPPLEMENTARY)\s+CONDITIONS(?:\s+REGISTER)?\s*$',re.I)
    reference=re.compile(r'^\s*((?:SC[ -]*\d+)|(?:\d+[.)]?))(?=\s|[.:\-\u2013\u2014]|$)',re.I)
    def finish():
        if active is None:return
        active['text']=plain_text(active['blocks'])
        if '\x00' in active['heading']+active['text']:raise ValueError('The source contains unsupported null characters; no replacement was saved.')
        if active['heading'].strip() or active['text'].strip() or any(block['kind']!='paragraph' for block in active['blocks']):clauses.append(active)
    for original in blocks:
        block=deepcopy(original);value=block.get('text','')
        # Keep the first source title in position; retain later running-title copies as metadata.
        title=block['kind']=='paragraph' and bool(wrapper.fullmatch(value))
        if title:
            title_blocks.append(block)
            if document_title:continue
            document_title=value
        match=reference.match(value) if block['kind']=='paragraph' else None
        heading=block['kind']=='paragraph' and bool(value.strip()) and (title or block.get('heading') or bool(re.match(r'^\s*SC[ -]*\d+\b(?!\.\d)',value,re.I)))
        top=bool(match) and not re.match(r'^\s*\d+\.\d',value) and block.get('numbering_level') in (None,0)
        # Collapse only an exact repeated short heading label, never a duplicated obligation.
        label=len(value.split())<=32 and not re.search(r'[.!?;]\s*$|\b(?:shall|must|undertakes?|agrees?|liable|payable)\b',value,re.I)
        if label and block['kind']=='paragraph' and active is not None and active['heading'].strip() and all(item['kind']=='paragraph' and not item.get('text','').strip() for item in active['blocks']) and value.strip()==active['heading'].strip():
            active.setdefault('source_heading_blocks',[]).append(block);continue
        if heading or top:
            finish()
            active=dict(number='',reference=match[1] if match else '',heading_type='Custom',heading=value if heading else '',blocks=[],imported=True,source_layout=True)
            if heading:active['source_heading_blocks']=[block]
            else:active['blocks'].append(block)
        else:
            if active is None:active=dict(number='',reference='',heading_type='Custom',heading='',blocks=[],imported=True,source_layout=True)
            active['blocks'].append(block)
    finish()
    if not clauses:raise ValueError('No substantive document content was found; existing Special Conditions remain unchanged.')
    if document_title:
        clauses[0]['document_title']=document_title;clauses[0]['source_title_blocks']=title_blocks
    if len(json.dumps(clauses,ensure_ascii=False).encode())>16*1024*1024:raise ValueError('The extracted content exceeds 16 MB; the existing SC remains unchanged.')
    return clauses
