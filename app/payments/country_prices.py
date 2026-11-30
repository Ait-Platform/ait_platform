"""Central current monetary country prices; no token or entitlement policy.

Reads never fall back to another country/base price. Existing payment snapshots
must be verified independently of this current-price service.
"""
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from sqlalchemy import text

AIT_MINIMUM_ZAR_CENTS = 2000
PAYSTACK_MINIMUMS = {"ZAR": 100, "NGN": 5000, "USD": 200, "GHS": 10, "KES": 300, "XOF": 100}

class PricingError(ValueError):
    pass

def validate_transaction(amount, currency):
    if type(amount) is not int or amount <= 0:
        raise PricingError("A positive integer transaction amount is required.")
    currency = (currency or "").upper()
    minimum = PAYSTACK_MINIMUMS.get(currency)
    if minimum is None:
        raise PricingError("Payment currency requires Admin review.")
    if currency == "ZAR":
        minimum = max(minimum, AIT_MINIMUM_ZAR_CENTS)
    if amount < minimum:
        raise PricingError("Configured price is below the minimum transaction amount. Contact Admin.")

def money_to_cents(value):
    try:
        amount = Decimal(str(value))
        if not amount.is_finite() or amount <= 0 or amount != amount.quantize(Decimal("0.01")):
            raise PricingError("Enter a positive price with at most two decimal places.")
        return int(amount * 100)
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise PricingError("Enter a positive price with at most two decimal places.") from exc


def local_base_quote(base_local, fx_to_zar):
    """Definitive local-number policy. FX is ZAR per one local major unit.

    Round display amounts to cents; after the floor the stored settlement is
    exactly R20, not a second conversion of the rounded local display amount.
    """
    local = money_to_cents(base_local)
    try:
        fx = Decimal(str(fx_to_zar))
        if not fx.is_finite() or fx <= 0:
            raise PricingError('A positive finite exchange rate is required.')
        converted=local * fx
        zar = int(converted.quantize(Decimal('1'), rounding=ROUND_HALF_UP))
        floor = converted < AIT_MINIMUM_ZAR_CENTS
        if floor:
            zar = AIT_MINIMUM_ZAR_CENTS
            local = int((Decimal(zar) / fx).quantize(Decimal('1'), rounding=ROUND_HALF_UP))
        if local <= 0:
            raise PricingError('The local display amount requires Admin review.')
        return dict(local_cents=local, zar_cents=zar, minimum_applied=floor,
                    tokens=str(Decimal(local) / 100))
    except (InvalidOperation, ValueError, TypeError) as exc:
        if isinstance(exc, PricingError): raise
        raise PricingError('A positive finite exchange rate is required.') from exc


def admin_price_product(subject_id, product, has_product):
    # RCM commercial registration uses the existing authoritative programme
    # rows consumed by checkout. Never create a second registration price slot.
    if subject_id is not None and int(subject_id) == 46 and product == 'registration':
        return 'programme'
    if product != 'programme' and not has_product:
        raise PricingError('This separate product requires the approved product-price schema. Programme prices can be managed now.')
    return product


def settlement_issue(row):
    """Existing active-country configuration is the permission gate; never guess FX."""
    if not row.get('is_active'):
        return 'Country disabled for settlement'
    currency=row.get('currency') or ''
    if len(currency)!=3 or not currency.isalpha() or currency!=currency.upper() or currency in ('XXX','XTS'):
        return 'Currency requires Admin review'
    try:
        fx=Decimal(str(row.get('fx_to_zar')))
        if not fx.is_finite() or fx<=0:
            return 'Settlement exchange rate unavailable or invalid'
    except (InvalidOperation,ValueError,TypeError):
        return 'Settlement exchange rate unavailable or invalid'
    return None


def country_settlement_register(session, *, lock=False):
    """One complete-register validation pass, including disabled countries."""
    rows=session.execute(text("""SELECT alpha2,currency,is_active,
        to_jsonb(c)->>'name' AS name,to_jsonb(c)->>'fx_to_zar' AS fx_to_zar
        FROM ref_country_currency c ORDER BY alpha2"""+(' FOR SHARE' if lock else ''))).mappings().all()
    return [dict(row,settlement_issue=settlement_issue(row)) for row in rows]


def save_supported_country_prices(session,subject_id,base_local,*,product='programme'):
    """Validation adapter for the single atomic writer; exclusions are read-only."""
    money_to_cents(base_local)
    with session.begin_nested():
        session.execute(text("SET LOCAL lock_timeout='5s'"))
        session.execute(text("SET LOCAL statement_timeout='30s'"))
        register=country_settlement_register(session,lock=True)
        if not register:raise PricingError('No countries are configured. No prices were changed.')
        supported=[r['alpha2'] for r in register if r['settlement_issue'] is None]
        excluded=[dict(country=r['alpha2'],currency=r['currency'],reason=r['settlement_issue'])
                  for r in register if r['settlement_issue'] is not None]
        changed=save_country_prices(session,subject_id,{cc:base_local for cc in supported},product=product,recalculate=True)
        return dict(updated=changed,unchanged=len(supported)-changed,supported=supported,excluded=excluded)

def get_country_price(subject_id, country_code, *, session=None, product="programme"):
    if session is None:
        from app.extensions import db
        session = db.session
    try:
        subject_id = int(subject_id)
    except (ValueError, TypeError) as exc:
        raise PricingError("A programme identity is required.") from exc
    country = (country_code or "").strip().upper()
    if len(country) != 2 or not country.isalpha():
        raise PricingError("Select a configured country.")
    rows = session.execute(text("""SELECT p.id, p.subject_id, p.country_code,
        p.local_amount_cents, p.zar_amount_cents, p.local_currency,
        p.price_version, c.currency AS reference_currency, to_jsonb(c)->>'fx_to_zar' AS settlement_fx
        FROM subject_country_price p JOIN ref_country_currency c ON c.alpha2=p.country_code
        JOIN auth_subject s ON s.id=p.subject_id AND COALESCE(to_jsonb(s)->>'is_active','1') IN ('1','true')
        WHERE p.subject_id=:subject AND p.country_code=:country
          AND p.is_active=true AND c.is_active=true
          AND COALESCE(to_jsonb(p)->>'product_code','programme')=:product"""),
        {"subject": subject_id, "country": country, "product": product}).mappings().all()
    if len(rows) != 1:
        raise PricingError("An unambiguous active country price is required. Contact Admin.")
    row = dict(rows[0])
    issue=settlement_issue(dict(currency=row['reference_currency'],is_active=True,fx_to_zar=row.pop('settlement_fx')))
    if issue:
        raise PricingError('Country unavailable for new payments: '+country+'. '+issue+'. Contact Admin.')
    if (row["local_currency"] != row.pop("reference_currency")
            or not row["local_currency"] or row["local_amount_cents"] <= 0
            or row["zar_amount_cents"] <= 0 or not row["price_version"]):
        raise PricingError("Country price configuration requires Admin review.")
    return row

def save_country_prices(session, subject_id, amounts, *, product="programme", settlement_amounts=None, recalculate=False):
    """Update current rows in place; insert only absent programme/country slots.

    Preserve row identities, uniqueness and immutable payment snapshots. The
    savepoint rolls back the entire batch on failure; caller owns final COMMIT.
    """
    with session.begin_nested():
        return _save_country_prices(session, subject_id, amounts, product=product,
            settlement_amounts=settlement_amounts, recalculate=recalculate)


def _save_country_prices(session, subject_id, amounts, *, product, settlement_amounts, recalculate):
    subject_id = int(subject_id)
    session.execute(text("SET LOCAL lock_timeout='5s'"))
    session.execute(text("SET LOCAL statement_timeout='30s'"))
    session.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))"),
                    {"key": "ait-country-price:" + str(subject_id)})
    if not session.scalar(text("SELECT EXISTS(SELECT 1 FROM auth_subject WHERE id=:id AND is_active=1)"), {"id": subject_id}):
        raise PricingError("Select an active programme.")
    if product not in ('programme','wallet_topup','subscription','registration','subtopic','meter_base','meter_extra'):
        raise PricingError("Select a supported commercial product.")
    has_product = session.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('subject_country_price') AND attname='product_code' AND NOT attisdropped)"))
    if product != 'programme' and not has_product:
        raise PricingError("The approved global product-price schema is not installed.")
    changed = 0
    for country, value in sorted(amounts.items()):
        local = money_to_cents(value)
        ref = session.execute(text("SELECT currency,fx_to_zar FROM ref_country_currency WHERE alpha2=:cc AND is_active=true"), {"cc": country}).mappings().one_or_none()
        if ref is None:
            raise PricingError("Country is unavailable: " + country)
        rows = session.execute(text("SELECT * FROM subject_country_price WHERE subject_id=:sid AND country_code=:cc AND COALESCE(to_jsonb(subject_country_price)->>'product_code','programme')=:product FOR UPDATE"), {"sid": subject_id, "cc": country, "product": product}).mappings().all()
        if len(rows) > 1:
            raise PricingError("Ambiguous existing country price: " + country)
        old = rows[0] if rows else None
        # A no-op Save must preserve cents AND the approved stored ZAR value.
        if not recalculate and old and old["is_active"] and old["local_amount_cents"] == local and old["local_currency"] == ref["currency"] and (settlement_amounts is None or old["zar_amount_cents"] == settlement_amounts[country]):
            continue
        fx = Decimal(str(ref["fx_to_zar"])) if ref["fx_to_zar"] is not None else Decimal(0)
        if not fx.is_finite() or fx <= 0:
            raise PricingError("A valid settlement exchange rate is required for " + country)
        calculated = local_base_quote(Decimal(local) / 100, fx)
        local, zar = calculated['local_cents'], calculated['zar_cents']
        if settlement_amounts is not None:
            zar = settlement_amounts[country]
            if type(zar) is not int:
                raise PricingError('Settlement must be integer cents.')
        if old and old['is_active'] and old['local_amount_cents']==local and old['zar_amount_cents']==zar and old['local_currency']==ref['currency']:
            continue
        if zar <= 0:
            raise PricingError("The settlement amount must be positive.")
        if product != "meter_extra":
            validate_transaction(zar, "ZAR")
        version = session.scalar(text("SELECT COALESCE(max(price_version),0)+1 FROM subject_country_price WHERE subject_id=:sid AND country_code=:cc AND COALESCE(to_jsonb(subject_country_price)->>'product_code','programme')=:product"), {"sid": subject_id, "cc": country, "product": product})
        params={"sid":subject_id,"cc":country,"currency":ref["currency"],"local":local,"zar":zar,"version":version,"product":product}
        if old:
            # The deployed (subject_id,country_code) key covers inactive rows too.
            # Reuse the original ID so existing references remain valid.
            session.execute(text("""UPDATE subject_country_price SET local_currency=:currency,
                local_amount_cents=:local,zar_amount_cents=:zar,is_active=true,
                price_version=:version WHERE id=:id"""),dict(params,id=old['id']))
        else:
            columns = "subject_id,country_code,local_currency,local_amount_cents,zar_amount_cents,is_active,price_version"
            values = ":sid,:cc,:currency,:local,:zar,true,:version"
            if has_product:
                columns += ",product_code"
                values += ",:product"
            session.execute(text(f"INSERT INTO subject_country_price ({columns}) VALUES ({values})"),params)
        changed += 1
    return changed


def selected_country():
    """Explicit customer choice, never an inferred currency/ZA monetary fallback."""
    from flask import has_request_context, request, session
    if not has_request_context():
        return None
    return (request.values.get('country') or session.get('country_code')
            or session.get('pp_country') or '').strip().upper() or None

def subject_country_quote(subject_slug, country=None, *, product="programme"):
    from app.extensions import db
    sid = db.session.scalar(text("SELECT id FROM auth_subject WHERE slug=:slug"), {'slug':subject_slug})
    if not sid:
        raise PricingError('Programme pricing requires Admin review.')
    return get_country_price(sid, country or selected_country(), product=product)


def programme_product_quote(subject_slug, product, country=None):
    """Programme adapter: missing product configuration is explicit, never a fee fallback."""
    from flask import abort
    try:
        quote = subject_country_quote(subject_slug, country, product=product)
        if product != 'meter_extra':
            validate_transaction(quote['zar_amount_cents'], 'ZAR')
        return quote
    except PricingError as exc:
        abort(409, description=str(exc))


def enabled_product_quote(subject_slug, product, country=None):
    """Staged adoption: None means product rollout has NOT been published.

    Once Admin publishes any active row for that explicit product, every country
    must use the central service; missing/ambiguous country rows then fail closed.
    This is not a fallback after a failed quote and never enables a new charge.
    """
    from app.extensions import db
    if not db.session.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('subject_country_price') AND attname='product_code' AND NOT attisdropped)")):
        return None  # Staged programme adapters are dormant before approved schema.
    enabled=db.session.scalar(text("""SELECT EXISTS(SELECT 1 FROM subject_country_price p
        JOIN auth_subject s ON s.id=p.subject_id WHERE s.slug=:slug AND p.is_active=true
        AND COALESCE(to_jsonb(p)->>'product_code','programme')=:product)"""),
        {'slug':subject_slug,'product':product})
    if not enabled:
        return None
    return programme_product_quote(subject_slug, product, country)
