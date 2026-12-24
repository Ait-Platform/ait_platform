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
    from PIL import Image
    with Image.open(BytesIO(data)) as picture:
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


def word_blocks(payload):
    import posixpath
    parser=ET.XMLParser(resolve_entities=False,load_dtd=False,no_network=True)
    q=lambda name:'{'+W+'}'+name
    with ZipFile(BytesIO(payload)) as archive:
        read=lambda name:ET.fromstring(archive.read(name),parser=parser)
        root=read('word/document.xml');styles={};definitions={};instances={};counters={}
        if root.find('.//'+q('del')) is not None or root.find('.//'+q('ins')) is not None:raise ValueError('Resolve tracked changes before SC import.')
        for name in archive.namelist():
            if re.fullmatch(r'word/(header|footer)\d+\.xml',name) and (any(node.text for node in read(name).iter(q('t'))) or read(name).find('.//{'+A+'}blip') is not None):raise ValueError('Move header/footer wording into the document body before importing; none was omitted.')
            if re.search(r'word/(footnotes|endnotes|comments)\.xml$',name) and (any(node.text for node in read(name).iter(q('t'))) or read(name).find('.//{'+A+'}blip') is not None):raise ValueError('Resolve annotations/notes into the reviewed wording before importing.')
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
                    if any(level.find(q('lvlRestart')) is not None for level in levels.values()):raise ValueError('Custom numbering restarts need reviewed explicit clause numbers before import.')
                    counter=counters.setdefault(nid,{})
                    if ilvl not in counter:
                        start=override.find(q('startOverride')) if override is not None else None
                        if start is None:start=spec.find(q('start'))
                        counter[ilvl]=int(start.get(q('val'),'1')) if start is not None else 1
                    else:counter[ilvl]+=1
                    for child in list(counter):
                        if child>ilvl:del counter[child]
                    mask=spec.find(q('lvlText'));fmt=spec.find(q('numFmt'));kind=fmt.get(q('val'),'decimal') if fmt is not None else 'decimal'
                    prefix=mask.get(q('val'),'') if mask is not None else ''
                    for n in range(9):
                        prior=levels.get(n,spec);f=prior.find(q('numFmt'));start=prior.find(q('start'));v=counter.get(n,int(start.get(q('val'),'1')) if start is not None else 1)
                        prefix=prefix.replace('%'+str(n+1),_number(v,f.get(q('val'),'decimal') if f is not None else kind))
                    if not prefix:raise ValueError('Automatic numbering label could not be preserved.')
            if p.find('.//'+q('fldChar')) is not None or p.find('.//'+q('fldSimple')) is not None:raise ValueError('Convert dynamic Word fields to reviewed plain text before importing.')
            if p.find('.//'+q('txbxContent')) is not None or p.find('.//{http://schemas.openxmlformats.org/drawingml/2006/chart}chart') is not None:raise ValueError('Convert text boxes/charts to reviewed ordinary text or embedded images before import.')
            result=[];parts=[prefix+' ' if prefix else ''];outline=props.get('outlineLvl');heading=bool(re.match(r'heading[1-9]$',sid,re.I) or outline is not None);heading_level=int(outline.get(q('val'),'0'))+1 if outline is not None else int(sid[-1]) if re.match(r'heading[1-9]$',sid,re.I) else None
            def flush():
                if parts:result.append(dict(kind='paragraph',text=''.join(parts),heading=heading,heading_level=heading_level,numbering_level=ilvl,literal=True));parts.clear()
            for node in p.iter():
                if node.tag==q('t'):parts.append(node.text or '')
                elif node.tag==q('tab'):parts.append('\t')
                elif node.tag in (q('br'),q('cr')):parts.append('\n')
                elif node.tag=='{'+A+'}blip':
                    flush();rel=relations.get(node.get('{'+R+'}embed'))
                    if rel is None or rel.get('TargetMode')=='External':raise ValueError('An external or missing image cannot be imported.')
                    target=posixpath.normpath(posixpath.join('word',rel.get('Target','')))
                    if not target.startswith('word/media/'):raise ValueError('Unsupported embedded image path.')
                    result.append(image(archive.read(target)))
                elif node.tag in (q('pict'),q('object')):raise ValueError('Convert legacy drawing/OLE objects to ordinary embedded images before importing.')
            flush();return result
        def walk(parent,depth=0):
            if depth>6:raise ValueError('Nested document tables exceed the supported depth.')
            result=[]
            for node in parent:
                if node.tag==q('p'):result.extend(paragraph(node))
                elif node.tag==q('tbl'):
                    if any(node.find('.//'+q(tag)) is not None for tag in ('gridBefore','gridAfter','hMerge')):raise ValueError('Convert legacy/gapped table merges to ordinary Word merged cells before import.')
                    rows=[];anchors={}
                    for tr in node.findall(q('tr')):
                        cells=[];column=0
                        for cell in tr.findall(q('tc')):
                            span=cell.find('./'+q('tcPr')+'/'+q('gridSpan'));merge=cell.find('./'+q('tcPr')+'/'+q('vMerge'));width=int(span.get(q('val'),'1')) if span is not None else 1
                            if not 1<=width<=100:raise ValueError('Unsupported table cell span.')
                            blocks=walk(cell,depth+1)
                            if merge is not None and merge.get(q('val'),'continue')=='continue':
                                anchor=anchors.get(column)
                                if anchor is None or anchor['colspan']!=width or any(anchors.get(n) is not anchor for n in range(column,column+width)) or any(block.get('text','').strip() or block['kind']!='paragraph' for block in blocks):raise ValueError('Merged table continuation requires source review; no cell text was dropped.')
                                anchor['rowspan']+=1
                            else:
                                entry=dict(blocks=blocks,colspan=width,rowspan=1);cells.append(entry)
                                for n in range(column,column+width):
                                    if merge is not None:anchors[n]=entry
                                    else:anchors.pop(n,None)
                            column+=width
                        rows.append(cells)
                    result.append(dict(kind='table',rows=rows))
                elif node.tag in (q('sdt'),q('sdtContent'),q('customXml')):result.extend(walk(node,depth+1))
                elif node.tag not in (q('sectPr'),q('tcPr')):raise ValueError('Unsupported Word body content; no saved SC was changed.')
            return result
        body=root.find(q('body'))
        if body is None:raise ValueError('The Word document body is missing.')
        return walk(body)


def pdf_blocks(payload):
    import fitz
    result=[]
    with fitz.open(stream=payload,filetype='pdf') as document:
        if document.needs_pass or not 1<=len(document)<=150:raise ValueError('Use an unencrypted PDF of 1 to 150 pages.')
        if document.embfile_count():raise ValueError('Embedded PDF attachments require source review.')
        for page in document:
            if any(annotation.type[0]!=1 for annotation in page.annots() or []):raise ValueError('Resolve PDF annotations before importing the final wording.')
            raw=page.get_text('dict',sort=True)['blocks'];pictures=[block for block in raw if block['type']==1]
            tables=page.find_tables().tables;events=[]
            for drawing in page.get_drawings():
                rect=fitz.Rect(drawing['rect'])
                if rect.width>5 and rect.height>5 and not any(fitz.Rect(table.bbox).contains(rect) for table in tables):raise ValueError('PDF vector drawings outside tables need a reviewed Word source or embedded-image PDF; no graphics were discarded.')
            for table in tables:
                values=table.extract();rows=[]
                for ri,values_row in enumerate(values):
                    cells=[]
                    for ci,text in enumerate(values_row):
                        blocks=[dict(kind='paragraph',text=text or '',literal=True)];rect=table.rows[ri].cells[ci]
                        if rect:
                            for picture in pictures:
                                if fitz.Rect(rect).contains(fitz.Rect(picture['bbox'])):blocks.append(image(picture['image']))
                        cells.append(dict(blocks=blocks,colspan=1,rowspan=1))
                    rows.append(cells)
                crop=image(page.get_pixmap(matrix=fitz.Matrix(1.5,1.5),clip=fitz.Rect(table.bbox)).tobytes('png'))
                events.append((table.bbox[1],table.bbox[0],dict(kind='table',rows=rows,source_image=crop,text_editable=all(cell is not None for row in table.rows for cell in row.cells))))
            for block in raw:
                if block['type']==1:
                    if not any(fitz.Rect(table.bbox).intersects(fitz.Rect(block['bbox'])) for table in tables):events.append((block['bbox'][1],block['bbox'][0],image(block['image'])))
                elif block['type']==0:
                    for line in block['lines']:
                        if any(fitz.Rect(table.bbox).contains(fitz.Rect(line['bbox']).tl) for table in tables):continue
                        text=''.join(span['text'] for span in line['spans']);bold=all(span['flags']&16 for span in line['spans'] if span['text'].strip())
                        events.append((line['bbox'][1],line['bbox'][0],dict(kind='paragraph',text=text,heading=bool(bold),numbering_level=None,literal=True)))
            result.extend(event[2] for event in sorted(events,key=lambda event:(event[0],event[1])))
    if not any(block.get('text','').strip() for block in result):raise ValueError('Image-only/scanned PDFs need a reviewed searchable PDF or Word source. OCR wording is not guessed.')
    return result


def clauses_from(blocks):
    from .lease_sc_blocks import plain_text
    if len(blocks)>MAX_BLOCKS:raise ValueError('The document has too many content blocks.')
    clauses=[];active=None;waiting=False
    explicit=any(re.match(r'^\s*SC[ -]*\d+',block.get('text',''),re.I) for block in blocks)
    wrapper=re.compile(r'^\s*(?:SPECIAL|SUPPLEMENTARY)\s+CONDITIONS(?:\s+REGISTER)?\s*$',re.I)
    def finish():
        if active is not None:
            if len(active['heading'])>200:raise ValueError('SC headings must fit the existing 200-character clause heading field. Review long headings before importing.')
            if not active['heading'].strip() or not any(block.get('text','').strip() or block['kind'] in ('image','table') for block in active['blocks']):raise ValueError('Each imported SC needs a heading and clause content. Review the detected headings.')
            active['text']=plain_text(active['blocks'])
            if '\x00' in active['heading']+active['text']:raise ValueError('The source contains unsupported null characters; review it before import.')
            clauses.append(active)
    for block in blocks:
        text=block.get('text','');match=re.match(r'^\s*(SC[ -]*(\d+))\b(?!(?:\.\d|\s*\([a-z0-9]+\)))(?:\s*[.:\-\u2013\u2014]\s*|\s+)?(.*)$',text,re.I) if block['kind']=='paragraph' else None
        numeric=re.match(r'^\s*(\d+[.)]?)\s+(.+)$',text) if not explicit and block['kind']=='paragraph' and (block.get('heading') or block.get('numbering_level')==0) else None
        if block['kind']=='paragraph' and wrapper.fullmatch(text):continue
        if match or numeric:
            finish();number=match[1] if match else numeric[1];heading=match[3] if match else numeric[2]
            active=dict(number=number,heading_type='Custom',heading=heading,blocks=[],imported=True);waiting=not heading.strip()
        elif block['kind']=='paragraph' and block.get('heading') and not explicit and (active is None or block.get('heading_level')==1) and text.strip():
            finish();active=dict(number='SC-'+str(len(clauses)+1).zfill(2),heading_type='Custom',heading=text,blocks=[],imported=True)
        elif active is not None:
            if waiting and text.strip():active['heading']=text;waiting=False
            else:active['blocks'].append(deepcopy(block))
        elif text.strip() or block['kind'] in ('image','table'):raise ValueError('Content appears before an identified SC heading. Supply clear SC headings/numbers; no wording was discarded.')
    finish()
    if not clauses:raise ValueError('No SC headings were identified. Use SC-01 followed by its heading, or numbered Word/PDF headings.')
    numbers=[row['number'] for row in clauses]
    if len({re.sub(r'[^0-9]','',number).lstrip('0') or number for number in numbers})!=len(numbers):raise ValueError('Duplicate SC headings/numbers require review before replacement.')
    if len(json.dumps(clauses,ensure_ascii=False).encode())>16*1024*1024:raise ValueError('The extracted SC content exceeds 16 MB; use a smaller source.')
    return clauses
