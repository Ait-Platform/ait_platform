"""Word rendering of the shared SC blocks, including immutable images and merged cells."""
import base64,re
from xml.etree import ElementTree as ET
W='http://schemas.openxmlformats.org/wordprocessingml/2006/main'
R='http://schemas.openxmlformats.org/officeDocument/2006/relationships'
REL='http://schemas.openxmlformats.org/package/2006/relationships'
CT='http://schemas.openxmlformats.org/package/2006/content-types'
q=lambda name:'{'+W+'}'+name


class WordBlocks:
    def __init__(self,parts=None):
        self.parts=dict(parts or {})
        self.rels=ET.fromstring(self.parts.get('word/_rels/document.xml.rels',('<Relationships xmlns="'+REL+'"/>').encode()))
        self.types=ET.fromstring(self.parts.get('[Content_Types].xml',('<Types xmlns="'+CT+'"/>').encode()))
        self.serial=0

    def paragraph(self,parent,value):
        p=ET.SubElement(parent,q('p'));run=ET.SubElement(p,q('r'))
        for part in re.split(r'(\r\n|\n|\r|\t)',value):
            if part=='\t':ET.SubElement(run,q('tab'))
            elif part in ('\r\n','\n','\r'):ET.SubElement(run,q('br'))
            elif part:ET.SubElement(run,q('t'),{'{http://www.w3.org/XML/1998/namespace}space':'preserve'}).text=part
        return p

    def picture(self,parent,block):
        from .lease_sc_blocks import image_uri
        image_uri(block)
        extension='png' if block['mime']=='image/png' else 'jpg'
        identifiers={node.get('Id') for node in self.rels}
        while True:
            self.serial+=1;identifier='aitSCImage'+str(self.serial);name='word/media/'+identifier+'.'+extension
            if identifier not in identifiers and name not in self.parts:break
        self.parts[name]=base64.b64decode(block['data'],validate=True)
        ET.SubElement(self.rels,'{'+REL+'}Relationship',Id=identifier,Type=R+'/image',Target='media/'+identifier+'.'+extension)
        if not any(node.get('Extension')==extension for node in self.types):ET.SubElement(self.types,'{'+CT+'}Default',Extension=extension,ContentType=block['mime'])
        width=min(5800000,max(1,int(block.get('width',600)))*9525);height=max(1,round(width*int(block.get('height',400))/max(1,int(block.get('width',600)))))
        if height>9000000:width=max(1,round(width*9000000/height));height=9000000
        # Non-visual identifiers are unique within this SC part and do not alter source images.
        p=ET.SubElement(parent,q('p'));run=ET.SubElement(p,q('r'));drawing=ET.SubElement(run,q('drawing'))
        drawing.append(ET.fromstring(f'''<wp:inline xmlns:wp="http://schemas.openxmlformats.org/drawingml/2006/wordprocessingDrawing" xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" xmlns:pic="http://schemas.openxmlformats.org/drawingml/2006/picture" xmlns:r="{R}"><wp:extent cx="{width}" cy="{height}"/><wp:docPr id="{100000+self.serial}" name="{identifier}"/><a:graphic><a:graphicData uri="http://schemas.openxmlformats.org/drawingml/2006/picture"><pic:pic><pic:nvPicPr><pic:cNvPr id="{100000+self.serial}" name="{identifier}"/><pic:cNvPicPr/></pic:nvPicPr><pic:blipFill><a:blip r:embed="{identifier}"/><a:stretch><a:fillRect/></a:stretch></pic:blipFill><pic:spPr><a:xfrm><a:off x="0" y="0"/><a:ext cx="{width}" cy="{height}"/></a:xfrm><a:prstGeom prst="rect"><a:avLst/></a:prstGeom></pic:spPr></pic:pic></a:graphicData></a:graphic></wp:inline>'''))

    def blocks(self,parent,blocks):
        for block in blocks:
            if block['kind']=='paragraph':self.paragraph(parent,block['text'])
            elif block['kind']=='image':self.picture(parent,block)
            elif block['kind']=='table':
                if block.get('source_image') and not block.get('source_modified'):
                    self.picture(parent,block['source_image']);continue
                table=ET.SubElement(parent,q('tbl'));props=ET.SubElement(table,q('tblPr'));borders=ET.SubElement(props,q('tblBorders'))
                for edge in ('top','left','bottom','right','insideH','insideV'):ET.SubElement(borders,q(edge),{q('val'):'single',q('sz'):'4'})
                pending={}
                for row in block['rows']:
                    tr=ET.SubElement(table,q('tr'));column=0;cells=iter(row);cell=next(cells,None);next_pending={}
                    while cell is not None or column in pending:
                        tc=ET.SubElement(tr,q('tc'));pr=ET.SubElement(tc,q('tcPr'))
                        if column in pending:
                            span,left=pending[column];ET.SubElement(pr,q('vMerge'))
                            if left>1:next_pending[column]=(span,left-1)
                            self.paragraph(tc,'')
                        else:
                            span=int(cell.get('colspan',1)) if isinstance(cell,dict) else 1
                            height=int(cell.get('rowspan',1)) if isinstance(cell,dict) else 1
                            if height>1:ET.SubElement(pr,q('vMerge'),{q('val'):'restart'});next_pending[column]=(span,height-1)
                            self.blocks(tc,cell['blocks']) if isinstance(cell,dict) else self.paragraph(tc,cell)
                            if not len(tc) or tc[-1].tag!=q('p'):self.paragraph(tc,'')
                            cell=next(cells,None)
                        if span>1:ET.SubElement(pr,q('gridSpan'),{q('val'):str(span)})
                        column+=span
                    pending=next_pending
            else:raise ValueError('Unsupported saved SC content.')

    def package(self):
        self.parts['word/_rels/document.xml.rels']=ET.tostring(self.rels,encoding='utf-8',xml_declaration=True)
        self.parts['[Content_Types].xml']=ET.tostring(self.types,encoding='utf-8',xml_declaration=True)
        return self.parts
