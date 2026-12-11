from app.extensions import db
from datetime import datetime, timezone


class ProTradeBusiness(db.Model):
    """Explicit independent business client identity for ProTrade.

    One independent business constitutes one subscription client regardless of how many
    trades or branches (``mech_shops``) are explicitly linked to it.
    """
    __tablename__ = 'protrade_business'

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id', ondelete='RESTRICT'), nullable=False)
    business_name = db.Column(db.String(150), nullable=False)
    registration_number = db.Column(db.String(100), nullable=True)
    tax_number = db.Column(db.String(100), nullable=True)
    contact_email = db.Column(db.String(150), nullable=True)
    contact_phone = db.Column(db.String(50), nullable=True)
    is_archived = db.Column(db.Boolean, nullable=False, default=False)
    created_at = db.Column(
        db.DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
    )
    updated_at = db.Column(
        db.DateTime(timezone=True),
        nullable=False,
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
    )
    __table_args__ = (
        db.CheckConstraint('length(trim(business_name)) > 0', name='ck_protrade_business_name'),
        db.UniqueConstraint('id', 'user_id', name='uq_protrade_business_id_user'),
    )


class MechShop(db.Model):
    __tablename__ = 'mech_shops'
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id'), nullable=False)
    business_name = db.Column(db.String(150))
    address = db.Column(db.Text)
    phone = db.Column(db.String(50))
    email = db.Column(db.String(150))
    registration_number = db.Column(db.String(100))
    tax_number = db.Column(db.String(100))
    vat_rate = db.Column(db.Float, default=0.0)
    vat_registered = db.Column(db.Boolean, nullable=True)
    logo_url = db.Column(db.String(255))
    letterhead_url = db.Column(db.String(255))
    use_custom_letterhead = db.Column(db.Boolean, default=False)
    terms_and_conditions = db.Column(db.Text)
    bank_details = db.Column(db.Text)
    trade = db.Column(db.String(50), default='mechanic')
    onboarding_status = db.Column(db.String(50), default='draft_setup') # draft_setup, draft_review, active
    shadow_spent_cents = db.Column(db.Integer, default=0)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)

class MechCatalogPart(db.Model):
    __tablename__ = 'mech_catalog_parts'
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id'), nullable=True) # Null for global pre-populated, specific for learned
    shop_id = db.Column(db.Integer, db.ForeignKey('mech_shops.id'), nullable=True)
    trade = db.Column(db.String(50), nullable=True) # NULL denotes legacy mechanic pricing
    part_name = db.Column(db.String(150), nullable=False)
    item_code = db.Column(db.String(50))
    category = db.Column(db.String(50)) # e.g. Engine, Brakes, Suspension
    default_price = db.Column(db.Float, default=0.0)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)

    __table_args__ = (db.UniqueConstraint('shop_id','trade','item_code',name='uq_protrade_catalogue_code'),)


class ProTradeBoqItem(db.Model):
    """Canonical client/category construction prices, including unsplit legacy rates."""
    __tablename__ = 'protrade_boq_items'
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id'), nullable=False)
    shop_id = db.Column(db.Integer, db.ForeignKey('mech_shops.id'), nullable=False)
    trade = db.Column(db.String(50), nullable=False)
    code = db.Column(db.String(50), nullable=False)
    activity_code = db.Column(db.String(50), nullable=True)
    unit_id = db.Column(db.String(24), nullable=True)
    description = db.Column(db.Text, nullable=False)
    unit = db.Column(db.String(8), nullable=False)
    material_rate = db.Column(db.Numeric(14, 2), nullable=True)
    labour_rate = db.Column(db.Numeric(14, 2), nullable=True)
    combined_rate = db.Column(db.Numeric(), nullable=True)
    legacy_part_id = db.Column(db.Integer, db.ForeignKey('mech_catalog_parts.id'))
    total_rate = db.Column(db.Numeric(), db.Computed('coalesce(combined_rate, material_rate + labour_rate)', persisted=True))
    quantity = db.Column(db.Numeric(14, 3), nullable=False, default=1, server_default='1')
    total_amount = db.Column(db.Numeric(28, 2), db.Computed('round(quantity * coalesce(combined_rate, material_rate + labour_rate), 2)', persisted=True))
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    __table_args__ = (
        db.UniqueConstraint('shop_id', 'trade', 'code', 'unit', name='uq_protrade_boq_shop_trade_code_unit'),
        db.UniqueConstraint('legacy_part_id', name='uq_protrade_legacy_part'),
        db.CheckConstraint('quantity > 0 AND quantity <= 99999999999.999', name='ck_protrade_boq_quantity'),
        db.CheckConstraint("unit <> 'Each' OR quantity = trunc(quantity)", name='ck_protrade_boq_each_quantity'),
        db.CheckConstraint("code = upper(trim(code)) AND length(code) > 0", name='ck_protrade_boq_code'),
        db.CheckConstraint("length(trim(description)) > 0", name='ck_protrade_boq_description'),
        db.CheckConstraint("unit IN ('Each', 'm', 'm\u00b2', 'm\u00b3', 'Hour','Hours','Days','kg','t','Loads','Sum','Item','Bags','Litres')", name='ck_protrade_boq_unit'),
        db.CheckConstraint("(combined_rate IS NOT NULL AND combined_rate >= 0 AND combined_rate <= 999999999999.99 AND material_rate IS NULL AND labour_rate IS NULL) OR (combined_rate IS NULL AND material_rate IS NOT NULL AND labour_rate IS NOT NULL)", name='ck_protrade_price_basis'),
        db.CheckConstraint('material_rate BETWEEN 0 AND 999999999999.99 AND labour_rate BETWEEN 0 AND 999999999999.99', name='ck_protrade_boq_rates'),
    )


class ProTradeBoqQuote(db.Model):
    """Saved BOQ quote snapshots, independent of vehicle job cards."""
    __tablename__ = 'protrade_boq_quotes'
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id'), nullable=False)
    shop_id = db.Column(db.Integer, db.ForeignKey('mech_shops.id'), nullable=False)
    debtor_id = db.Column(db.Integer, db.ForeignKey('debtor.id'), nullable=True)
    client_id = db.Column(db.Integer, db.ForeignKey('mech_clients.id'), nullable=True)
    is_draft = db.Column(db.Boolean, nullable=True)
    trade = db.Column(db.String(50), nullable=False)
    quote_number = db.Column(db.String(50), nullable=False, unique=True)
    boq_sections = db.Column(db.JSON, nullable=False, default=list, server_default='[]')
    quotation_seq = db.Column(db.Integer, server_default=db.FetchedValue())

    @property
    def display_quote_number(self):
        return f'Q-{self.quotation_seq:04d}' if self.quotation_seq is not None else self.quote_number
    client_name = db.Column(db.String(150), nullable=False)
    client_phone = db.Column(db.String(50))
    client_email = db.Column(db.String(150))
    client_address = db.Column(db.Text)
    items = db.Column(db.JSON, nullable=False)
    grand_total = db.Column(db.Numeric(28, 2), nullable=False)
    tax_snapshot = db.Column(db.JSON)
    created_at = db.Column(db.DateTime, default=datetime.utcnow, nullable=False)
    __table_args__ = (
        db.UniqueConstraint('shop_id','quotation_seq',name='uq_boq_shop_quote_number'),
        db.Index('uq_protrade_boq_open_draft','shop_id','debtor_id',unique=True,postgresql_where=db.text('is_draft IS TRUE AND debtor_id IS NOT NULL')),
        db.CheckConstraint("trade <> 'mechanic' AND length(trim(trade)) > 0", name='ck_protrade_boq_quote_trade'),
        db.CheckConstraint('grand_total >= 0', name='ck_protrade_boq_quote_total'),
    )


class ProTradeOutputEmail(db.Model):
    """Durable at-most-once SMTP attempt for Output or an original saved PDF."""
    __tablename__ = 'protrade_output_email'
    __table_args__ = (db.CheckConstraint("debtor_id IS NOT NULL OR selection LIKE 'history:%' OR selection = 'price_list:all'", name='ck_protrade_email_history_debtor'),)
    id = db.Column(db.Integer, primary_key=True)
    request_key = db.Column(db.String(64), nullable=False, unique=True)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id'), nullable=False)
    shop_id = db.Column(db.Integer, db.ForeignKey('mech_shops.id'), nullable=False)
    debtor_id = db.Column(db.Integer, db.ForeignKey('debtor.id'), nullable=True)
    selection = db.Column(db.String(100), nullable=False)
    recipient = db.Column(db.String(150), nullable=False)
    status = db.Column(db.String(30), nullable=False, default='attempted')
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)

class MechClient(db.Model):
    __tablename__ = 'mech_clients'
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id'), nullable=True) # Optional linking to main auth
    shop_id = db.Column(db.Integer, db.ForeignKey('mech_shops.id'), nullable=True)
    name = db.Column(db.String(150), nullable=False)
    phone = db.Column(db.String(50))
    email = db.Column(db.String(150))
    address = db.Column(db.Text)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    
    vehicles = db.relationship('MechVehicle', backref='client', lazy=True)

class MechVehicle(db.Model):
    __tablename__ = 'mech_vehicles'
    id = db.Column(db.Integer, primary_key=True)
    client_id = db.Column(db.Integer, db.ForeignKey('mech_clients.id'), nullable=False)
    make = db.Column(db.String(50))
    model = db.Column(db.String(50))
    year = db.Column(db.Integer)
    vin = db.Column(db.String(50))
    license_plate = db.Column(db.String(20))
    engine_no = db.Column(db.String(50))
    gvm = db.Column(db.String(20))
    tare = db.Column(db.String(20))
    disk_license_no = db.Column(db.String(50))
    mileage = db.Column(db.Integer)
    license_disk_url = db.Column(db.String(500))
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    
    job_cards = db.relationship('MechJobCard', backref='vehicle', lazy=True)

class MechJobCard(db.Model):
    __tablename__ = 'mech_job_cards'
    id = db.Column(db.Integer, primary_key=True)
    shop_id = db.Column(db.Integer, db.ForeignKey('mech_shops.id'), nullable=True)
    debtor_id = db.Column(db.Integer, db.ForeignKey('debtor.id'), nullable=True)
    is_draft = db.Column(db.Boolean, nullable=True)
    job_number = db.Column(db.String(50), unique=True, nullable=False)
    quotation_seq = db.Column(db.Integer, server_default=db.FetchedValue())

    @property
    def display_quote_number(self):
        return f'Q-{self.quotation_seq:04d}' if self.quotation_seq is not None else self.job_number

    @property
    def display_document_number(self):
        return self.display_quote_number if self.tax_snapshot or self.status in ('Quote','Rejected') else self.job_number
    vehicle_id = db.Column(db.Integer, db.ForeignKey('mech_vehicles.id'), nullable=False)
    status = db.Column(db.String(50), default='Quote') # Quote, Approved, In Progress, Quality Check, Ready, Billed
    description = db.Column(db.Text)
    vat_rate = db.Column(db.Float, default=0.0)
    tax_snapshot = db.Column(db.JSON)
    deposit_amount = db.Column(db.Float, default=0.0)
    payment_method = db.Column(db.String(50), default='EFT')
    next_service_due = db.Column(db.String(100), nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    completed_at = db.Column(db.DateTime)
    
    __table_args__ = (db.UniqueConstraint('shop_id','quotation_seq',name='uq_mechanic_shop_quote_number'), db.Index('uq_protrade_mech_open_draft','shop_id','debtor_id',unique=True,postgresql_where=db.text("status = 'Quote' AND is_draft IS TRUE AND debtor_id IS NOT NULL")),)

    labor_lines = db.relationship('MechLaborLine', backref='job_card', lazy=True)
    part_lines = db.relationship('MechPartLine', backref='job_card', lazy=True)
    invoices = db.relationship('MechInvoice', backref='job_card', lazy=True)

class MechLaborLine(db.Model):
    __tablename__ = 'mech_labor_lines'
    id = db.Column(db.Integer, primary_key=True)
    job_card_id = db.Column(db.Integer, db.ForeignKey('mech_job_cards.id'), nullable=False)
    mechanic_name = db.Column(db.String(100))
    description = db.Column(db.String(255))
    time_in = db.Column(db.String(10)) # e.g. 08:00
    time_out = db.Column(db.String(10)) # e.g. 10:30
    hours = db.Column(db.Float, default=0.0)
    rate_per_hour = db.Column(db.Float, default=0.0)

class MechPartLine(db.Model):
    __tablename__ = 'mech_part_lines'
    id = db.Column(db.Integer, primary_key=True)
    job_card_id = db.Column(db.Integer, db.ForeignKey('mech_job_cards.id'), nullable=False)
    part_number = db.Column(db.String(100))
    description = db.Column(db.String(255))
    quantity = db.Column(db.Integer, default=1)
    unit_cost = db.Column(db.Float, default=0.0)
    markup_price = db.Column(db.Float, default=0.0)

class MechInvoice(db.Model):
    __tablename__ = 'mech_invoices'
    id = db.Column(db.Integer, primary_key=True)
    job_card_id = db.Column(db.Integer, db.ForeignKey('mech_job_cards.id'), nullable=True)
    boq_quote_id = db.Column(db.Integer, db.ForeignKey('protrade_boq_quotes.id'), unique=True)
    invoice_number = db.Column(db.String(50), unique=True)
    source_data = db.Column(db.JSON)
    subtotal = db.Column(db.Float, default=0.0)
    tax = db.Column(db.Float, default=0.0)
    total = db.Column(db.Float, default=0.0)
    status = db.Column(db.String(50), default='Unpaid') # Unpaid, Paid, Void
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    __table_args__ = (
        db.CheckConstraint('(job_card_id IS NULL) <> (boq_quote_id IS NULL)',name='ck_protrade_invoice_source'),
        db.Index('uq_protrade_converted_job','job_card_id',unique=True,postgresql_where=db.text('invoice_number IS NOT NULL')),
    )




class MechCommunication(db.Model):
    __tablename__ = 'mech_communications'
    id = db.Column(db.Integer, primary_key=True)
    job_card_id = db.Column(db.Integer, db.ForeignKey('mech_job_cards.id'), nullable=False)
    comm_type = db.Column(db.String(50), nullable=False) # e.g. "Email", "Phone", "WhatsApp"
    recipient = db.Column(db.String(150), nullable=True) # e.g. email address or phone number
    message = db.Column(db.Text, nullable=True)
    status = db.Column(db.String(50), default='Logged')
    created_at = db.Column(db.DateTime, default=datetime.utcnow)

    job_card = db.relationship('MechJobCard', backref=db.backref('communications', lazy=True))


class ProTradeQuoteCounter(db.Model):
    __tablename__ = 'protrade_quote_counter'
    shop_id = db.Column(db.Integer, db.ForeignKey('mech_shops.id'), primary_key=True)
    last_number = db.Column(db.Integer, nullable=False)
    __table_args__ = (db.CheckConstraint('last_number > 0', name='ck_protrade_quote_counter'),)


class ProTradeQuoteNumber(db.Model):
    __tablename__ = 'protrade_quote_number'
    shop_id = db.Column(db.Integer, db.ForeignKey('mech_shops.id'), primary_key=True)
    number = db.Column(db.Integer, primary_key=True)
    document_kind = db.Column(db.String(16), nullable=False)
    document_id = db.Column(db.Integer, nullable=False)
    __table_args__ = (
        db.UniqueConstraint('document_kind','document_id',name='uq_protrade_quote_document'),
        db.CheckConstraint("number > 0 AND document_kind IN ('boq','mechanic')", name='ck_protrade_quote_number'),
    )


class ProTradeDocument(db.Model):
    """Immutable receipt for one completed paid document; SOAs retain their PDF."""
    __tablename__='protrade_document'
    id=db.Column(db.Integer,primary_key=True)
    user_id=db.Column(db.Integer,db.ForeignKey('user.id'),nullable=False)
    shop_id=db.Column(db.Integer,db.ForeignKey('mech_shops.id'))
    debtor_id=db.Column(db.Integer,db.ForeignKey('debtor.id'))
    document_key=db.Column(db.String(120),nullable=False)
    kind=db.Column(db.String(12),nullable=False)
    token_transaction_id=db.Column(db.Integer,db.ForeignKey('ait_token_transaction.id'),nullable=True,unique=True)
    tokens=db.Column(db.Integer,nullable=False,default=10)
    snapshot=db.Column(db.JSON)
    pdf=db.Column(db.LargeBinary)
    created_at=db.Column(db.DateTime,nullable=False,default=datetime.utcnow)
    __table_args__=(db.UniqueConstraint('user_id','document_key',name='uq_protrade_document_key'),
        db.CheckConstraint("kind IN ('quote','invoice','soa','boq_section') AND ((tokens > 0 AND token_transaction_id IS NOT NULL) OR (tokens = 0 AND token_transaction_id IS NULL))",name='ck_protrade_document_charge'),
        db.CheckConstraint("kind<>'soa' OR (shop_id IS NOT NULL AND debtor_id IS NOT NULL AND snapshot IS NOT NULL AND pdf IS NOT NULL)",name='ck_protrade_soa_snapshot'))


class ProTradeVatRate(db.Model):
    __tablename__ = 'protrade_vat_rate'
    id = db.Column(db.Integer, primary_key=True)
    effective_date = db.Column(db.Date, nullable=False)
    rate = db.Column(db.Numeric(5,2), nullable=False)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id'))
    reason = db.Column(db.String(400), nullable=False)
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)
    __table_args__ = (db.CheckConstraint('rate > 0 AND rate <= 100', name='ck_protrade_vat_rate'),)


class ProTradePricingRevision(db.Model):
    """Approved settings and immutable audit snapshots; token tariffs stay universal."""
    __tablename__ = 'protrade_pricing_revision'
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id'))
    values = db.Column(db.JSON, nullable=False)
    reason = db.Column(db.String(400), nullable=False)
    created_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)
    transaction_id = db.Column(db.BigInteger, nullable=False, server_default=db.text('txid_current()'))


class ProTradeBoqPreparation(db.Model):
    """Private preparation telemetry; never a billable or client work record."""
    __tablename__ = 'protrade_boq_preparation'
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id'), nullable=False)
    shop_id = db.Column(db.Integer, db.ForeignKey('mech_shops.id'), nullable=False)
    debtor_id = db.Column(db.Integer, db.ForeignKey('debtor.id'), nullable=False)
    quote_key = db.Column(db.String(32), nullable=False)
    quote_id = db.Column(db.Integer, db.ForeignKey('protrade_boq_quotes.id'))
    started_at = db.Column(db.DateTime, nullable=False)
    completed_at = db.Column(db.DateTime)
    total_seconds = db.Column(db.Numeric(16, 3), nullable=False, default=0)
    last_seen_at = db.Column(db.DateTime)
    tab_key = db.Column(db.String(32))
    tick = db.Column(db.Integer, nullable=False, default=0)
    __table_args__ = (
        db.UniqueConstraint('user_id', 'quote_key', name='uq_boq_preparation_key'),
        db.UniqueConstraint('user_id', 'quote_id', name='uq_boq_preparation_quote'),
        db.CheckConstraint('total_seconds >= 0 AND tick >= 0', name='ck_boq_preparation_time'),
    )


class ProTradeWorkActivity(db.Model):
    """Append-only work records and corrections for an existing client account."""
    __tablename__ = 'protrade_work_activity'
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('user.id'), nullable=False)
    shop_id = db.Column(db.Integer, db.ForeignKey('mech_shops.id'), nullable=False)
    debtor_id = db.Column(db.Integer, db.ForeignKey('debtor.id'), nullable=False)
    entry_key = db.Column(db.String(32), nullable=False)
    revision = db.Column(db.Integer, nullable=False)
    previous_id = db.Column(db.Integer, db.ForeignKey('protrade_work_activity.id'), unique=True)
    work_date = db.Column(db.Date, nullable=False)
    description = db.Column(db.Text, nullable=False)
    recorded_at = db.Column(db.DateTime, nullable=False, default=datetime.utcnow)
    __table_args__ = (
        db.UniqueConstraint('user_id', 'entry_key', 'revision', name='uq_protrade_work_revision'),
        db.CheckConstraint('revision > 0 AND ((revision=1 AND previous_id IS NULL) OR (revision>1 AND previous_id IS NOT NULL))', name='ck_protrade_work_revision'),
        db.CheckConstraint('length(trim(description)) BETWEEN 1 AND 4000', name='ck_protrade_work_description'),
    )
