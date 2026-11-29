"""RCM-owned durable commercial records; no startup creation or legacy backfill."""
from app.extensions import db
from sqlalchemy.dialects.postgresql import JSONB


class RetirementRegistrationOrder(db.Model):
    __tablename__='retirement_registration_order'
    id=db.Column(db.String(36),primary_key=True)
    owner_user_id=db.Column(db.Integer,db.ForeignKey('user.id'),nullable=False)
    home_name=db.Column(db.String(200),nullable=False)
    name_key=db.Column(db.String(200),nullable=False)
    email=db.Column(db.String(255),nullable=False)
    tokens=db.Column(db.Integer,nullable=False)
    policy_version=db.Column(db.Integer,nullable=False)
    pricing_values=db.Column(JSONB,nullable=False)
    status=db.Column(db.String(20),nullable=False,server_default='draft')
    reference=db.Column(db.String(80),nullable=False,unique=True)
    country_code=db.Column(db.String(2))
    local_currency=db.Column(db.String(3))
    local_cents=db.Column(db.BigInteger)
    settlement_currency=db.Column(db.String(3))
    amount_cents=db.Column(db.BigInteger)
    price_id=db.Column(db.Integer)
    price_version=db.Column(db.Integer)
    authorization_url=db.Column(db.Text)
    organisation_id=db.Column(db.Integer,db.ForeignKey('retirement_organisation.id'),unique=True)
    created_at=db.Column(db.DateTime(timezone=True),nullable=False,server_default=db.func.now())
    paid_at=db.Column(db.DateTime(timezone=True))
    __table_args__=(
        db.UniqueConstraint('owner_user_id','name_key',name='uq_rcm_registration_owner_name'),
        db.UniqueConstraint('reference','organisation_id',name='uq_rcm_order_home_reference'),
        db.UniqueConstraint('reference','organisation_id','tokens','amount_cents','settlement_currency',name='uq_rcm_order_credit_terms'),
        db.CheckConstraint('length(trim(home_name))>0'),
        db.CheckConstraint('tokens>0'),db.CheckConstraint('policy_version>0'),
        db.CheckConstraint("status IN ('draft','initializing','initialized','paid')"),
        db.CheckConstraint("status='draft' OR (country_code IS NOT NULL AND local_currency IS NOT NULL AND local_cents IS NOT NULL AND local_cents>0 AND settlement_currency IS NOT NULL AND amount_cents IS NOT NULL AND amount_cents>0 AND price_id IS NOT NULL AND price_version IS NOT NULL)",name='ck_rcm_order_quote'),
        db.CheckConstraint("(status='paid')=(organisation_id IS NOT NULL AND paid_at IS NOT NULL)",name='ck_rcm_order_paid'),
        db.CheckConstraint('(organisation_id IS NULL)=(paid_at IS NULL)',name='ck_rcm_order_home'),
    )


class RetirementHomeWallet(db.Model):
    __tablename__='retirement_home_wallet'
    organisation_id=db.Column(db.Integer,db.ForeignKey('retirement_organisation.id'),primary_key=True)
    balance=db.Column(db.Numeric,nullable=False,server_default='0')
    activated_at=db.Column(db.DateTime(timezone=True),nullable=False)
    activation_reference=db.Column(db.String(80),db.ForeignKey('retirement_registration_order.reference'),nullable=False,unique=True)
    accepts_members=db.Column(db.Boolean,nullable=False,server_default=db.true())
    __table_args__=(db.CheckConstraint('balance>=0'),
        db.ForeignKeyConstraint(['activation_reference','organisation_id'],['retirement_registration_order.reference','retirement_registration_order.organisation_id']))


class RetirementHomeCredit(db.Model):
    __tablename__='retirement_home_credit'
    reference=db.Column(db.String(80),db.ForeignKey('retirement_registration_order.reference'),primary_key=True)
    organisation_id=db.Column(db.Integer,db.ForeignKey('retirement_home_wallet.organisation_id'),nullable=False)
    tokens=db.Column(db.Integer,nullable=False)
    amount_cents=db.Column(db.BigInteger,nullable=False)
    currency=db.Column(db.String(3),nullable=False)
    created_at=db.Column(db.DateTime(timezone=True),nullable=False,server_default=db.func.now())
    __table_args__=(db.CheckConstraint('tokens>0'),db.CheckConstraint('amount_cents>0'),
        db.ForeignKeyConstraint(['reference','organisation_id','tokens','amount_cents','currency'],
            ['retirement_registration_order.reference','retirement_registration_order.organisation_id','retirement_registration_order.tokens','retirement_registration_order.amount_cents','retirement_registration_order.settlement_currency']))
