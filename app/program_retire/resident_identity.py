"""Local identity format checks, age and protected duplicate keys; no identity lookup."""
import hashlib
import hmac
import re
import unicodedata
from datetime import date,datetime,timezone
from app.franchise_crypto import shared_key


def today():return datetime.now(timezone.utc).date()


def age_on(born,on=None):
    if born is None:return None
    on=on or today()
    return on.year-born.year-((on.month,on.day)<(born.month,born.day))


def normal_name(value):return ' '.join(unicodedata.normalize('NFKC',value or '').split())


def normal_identity(value):
    value=unicodedata.normalize('NFKC',value or '')
    value=re.sub(r'[\s-]+','',value).upper()
    if value and not re.fullmatch(r'[A-Z0-9]{3,80}',value):
        raise ValueError('Use 3 to 80 letters or digits for the ID/passport number.')
    return value


def protected_digest(home_id,label,value):
    context='rcm-resident-'+label+'-v1\0'+str(home_id)+'\0'+value
    return hmac.new(shared_key(),context.encode(),hashlib.sha256).hexdigest()


def demographic_key(home_id,first_names,surname,born):
    value='\0'.join((normal_name(first_names).casefold(),normal_name(surname).casefold(),born.isoformat() if born else 'date-unknown'))
    return protected_digest(home_id,'demographic',value)


def sa_identity(value):
    """Return plausible birth dates and recorded sex. This does not prove issuance."""
    if not re.fullmatch(r'[0-9]{13}',value):raise ValueError('A South African ID must contain 13 digits.')
    if value[10] not in '01':raise ValueError('The South African ID citizenship digit must be 0 or 1.')
    total=0
    for index,char in enumerate(reversed(value)):
        digit=int(char)
        if index%2:digit=digit*2-9 if digit>=5 else digit*2
        total+=digit
    if total%10:raise ValueError('The South African ID checksum is invalid. Check the number.')
    on=today();dates=[]
    for year in range(max(1,on.year-150),on.year+1):
        if year%100!=int(value[:2]):continue
        try:born=date(year,int(value[2:4]),int(value[4:6]))
        except ValueError:continue
        if born<=on and 0<=age_on(born,on)<=150:dates.append(born)
    if not dates:raise ValueError('The ID contains an invalid or future date of birth.')
    return dates,'Male' if int(value[6:10])>=5000 else 'Female'
