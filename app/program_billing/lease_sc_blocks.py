"""Safe, lossless paragraph/table/image content for saved Special Conditions."""
import json,re
from copy import deepcopy
from markupsafe import Markup,escape
W='http://schemas.openxmlformats.org/wordprocessingml/2006/main'


def plain_text(blocks):
    result=[]
    for block in blocks:
        if block['kind']=='paragraph':result.append(block['text'])
        elif block['kind']=='table':result.append('\n'.join('\t'.join(plain_text(cell['blocks']) if isinstance(cell,dict) else cell for cell in row) for row in block['rows']))
        elif block['kind']=='image':
            if block.get('alt_text'):result.append(block['alt_text'])
        else:raise ValueError('Unsupported saved clause block.')
    return '\n'.join(result)


def image_uri(block):
    if block.get('mime') not in ('image/png','image/jpeg') or not re.fullmatch(r'[A-Za-z0-9+/=\r\n]+',block.get('data','')):raise ValueError('Invalid saved SC image.')
    return 'data:'+block['mime']+';base64,'+block['data']


def legal_blocks(blocks,image_resolver=None):
    from .lease_document_format import legal_text
    result=[]
    for block in blocks:
        if block['kind']=='paragraph':result.append('<div style="white-space:pre-wrap">'+(str(escape(block['text'])).replace('\n','<br>') if block.get('literal') else str(legal_text(block['text'])))+'</div>')
        elif block['kind']=='image':result.append('<img alt="" style="max-width:100%;max-height:240mm;height:auto;display:block" src="'+(image_resolver(block) if image_resolver else image_uri(block))+'">')
        elif block['kind']=='table':
            if block.get('source_image') and not block.get('source_modified'):
                result.append(str(legal_blocks([block['source_image']],image_resolver)));continue
            table=['<table class="legal-utility-table"><tbody>']
            for index,row in enumerate(block['rows']):
                table.append('<tr>')
                for cell in row:
                    tag='th' if index==0 else 'td'
                    if isinstance(cell,dict):
                        colspan=int(cell.get('colspan',1));rowspan=int(cell.get('rowspan',1))
                        if not 1<=colspan<=100 or not 1<=rowspan<=500:raise ValueError('Invalid saved SC table span.')
                        table.append('<'+tag+' colspan="'+str(colspan)+'" rowspan="'+str(rowspan)+'">'+str(legal_blocks(cell['blocks'],image_resolver))+'</'+tag+'>')
                    else:table.append('<'+tag+'>'+str(escape(cell)).replace('\n','<br>')+'</'+tag+'>')
                table.append('</tr>')
            table.append('</tbody></table>');result.append(''.join(table))
        else:raise ValueError('Unsupported saved clause block.')
    return Markup(''.join(result))


def edit_blocks(original,raw):
    """Only text leaves can change; images, table topology and source bytes are immutable."""
    if len(raw)>4*1024*1024:raise ValueError('SC edits exceed the supported size.')
    changes=json.loads(raw)
    if not isinstance(changes,list) or len(changes)>6000:raise ValueError('Invalid SC block edits.')
    result=deepcopy(original)
    for patch in changes:
        if not isinstance(patch,dict) or set(patch)!={'path','text'}:raise ValueError('Invalid SC text edit.')
        path=patch['path'];value=patch['text']
        if not isinstance(path,list) or not path or len(path)>30 or not isinstance(value,str) or len(value)>200000 or '\x00' in value:raise ValueError('Invalid SC text edit.')
        target=result;parents=[]
        try:
            for token in path[:-1]:
                parents.append(target)
                if isinstance(target,list):
                    if type(token) is not int or not 0<=token<len(target):raise ValueError('Invalid SC block index.')
                elif token not in ('rows','blocks','text'):raise ValueError('Only clause text can be edited.')
                target=target[token]
            final=path[-1]
            if isinstance(target,dict):
                if final!='text' or target.get('kind')!='paragraph':raise ValueError('Only paragraph wording can be edited.')
                target['text']=value
            elif isinstance(target,list) and type(final) is int and 0<=final<len(target) and isinstance(target[final],str):target[final]=value
            else:raise ValueError('Only clause/table wording can be edited.')
            for ancestor in parents:
                if isinstance(ancestor,dict) and ancestor.get('kind')=='table':
                    if ancestor.get('text_editable') is False:raise ValueError('Revise the merged PDF table in its source document to preserve its structure.')
                    ancestor['source_modified']=True
        except (KeyError,TypeError,IndexError):raise ValueError('The saved clause structure changed. Reopen the clause.') from None
    return result


def clause_title(clause,index):
    """Format one heading; never rewrite stored clause text or content blocks."""
    number=str(clause.get('number') if clause.get('number') is not None else 'SC-%02d'%index)
    heading=str(clause.get('heading') or '')
    if not number:return heading
    if re.match(r'^\s*'+re.escape(number)+r'(?=$|[\s.:;\-\u2013\u2014])',heading,re.I):return heading
    return number+(' \u2014 ' if heading else '')+heading
