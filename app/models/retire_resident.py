"""Home-owned residents are independent of AIT user memberships."""
from app.extensions import db
from .retire import utcnow

class RetirementResident(db.Model):
    __tablename__='retirement_resident'
    __table_args__=(
        db.UniqueConstraint('organisation_id','id',name='uq_rcm_resident_home_id'),
        db.UniqueConstraint('organisation_id','reference',name='uq_rcm_resident_reference'),
        db.UniqueConstraint('organisation_id','identity_digest',name='uq_rcm_resident_identity'),
        db.Index('ix_rcm_resident_demographic','organisation_id','demographic_digest',postgresql_where=db.text('demographic_digest IS NOT NULL')),
        db.CheckConstraint("length(trim(first_names))>0 AND (surname IS NULL OR length(trim(surname))>0)",name='ck_rcm_resident_name'),
        db.CheckConstraint("identity_kind IN ('none','sa_id','passport')",name='ck_rcm_resident_identity_kind'),
        db.CheckConstraint("(identity_ciphertext IS NULL)=(identity_digest IS NULL) AND (identity_ciphertext IS NULL)=(identity_last4 IS NULL) AND (identity_kind<>'none' OR identity_ciphertext IS NULL)",name='ck_rcm_resident_identity_pair'),
        db.CheckConstraint("sex IN ('Female','Male','Other','Not stated')",name='ck_rcm_resident_sex'),
        db.CheckConstraint("status IN ('Active','Inactive','Discharged','Deceased')",name='ck_rcm_resident_status'),
        db.CheckConstraint('monthly_contribution>=0 AND monthly_contribution<1000000000000',name='ck_rcm_resident_contribution'),
        db.CheckConstraint("contribution_currency ~ '^[A-Z]{3}$'",name='ck_rcm_resident_currency'),
        db.CheckConstraint('monthly_contribution IS NULL OR contribution_currency IS NOT NULL',name='ck_rcm_resident_contribution_currency'),
        db.CheckConstraint('manual_age IS NULL OR manual_age BETWEEN 0 AND 150',name='ck_rcm_resident_age'),
        db.CheckConstraint('revision>0',name='ck_rcm_resident_revision'),
        db.Index('ix_rcm_resident_home_status','organisation_id','status'),
    )
    id=db.Column(db.BigInteger,primary_key=True)
    organisation_id=db.Column(db.Integer,db.ForeignKey('retirement_organisation.id'),nullable=False)
    # Assigned by the database on INSERT; changing a name never changes this value.
    # FetchedValue also reads the legacy generated value until approved migration 012.
    reference=db.Column(db.String(32),server_default=db.FetchedValue(),nullable=False)
    first_names=db.Column(db.String(200),nullable=False)
    surname=db.Column(db.String(200),nullable=True)
    identity_kind=db.Column(db.String(16),nullable=False)
    identity_ciphertext=db.Column(db.Text)
    identity_digest=db.Column(db.String(64))
    identity_last4=db.Column(db.String(4))
    demographic_digest=db.Column(db.String(64),nullable=True)
    date_of_birth=db.Column(db.Date)
    manual_age=db.Column(db.Integer)
    sex=db.Column(db.String(16),nullable=True)
    admission_date=db.Column(db.Date,nullable=True)
    monthly_contribution=db.Column(db.Numeric(14,2),nullable=True)
    contribution_currency=db.Column(db.String(3),nullable=True)
    status=db.Column(db.String(16),nullable=False,default='Active')
    revision=db.Column(db.Integer,nullable=False,default=1)
    created_at=db.Column(db.DateTime(timezone=True),nullable=False,default=utcnow)
    updated_at=db.Column(db.DateTime(timezone=True),nullable=False,default=utcnow)
    created_by_user_id=db.Column(db.Integer,db.ForeignKey('user.id'),nullable=False)
    updated_by_user_id=db.Column(db.Integer,db.ForeignKey('user.id'),nullable=False)


class RetirementResidentOutputEmail(db.Model):
    __tablename__='retirement_resident_output_email'
    __table_args__=(db.CheckConstraint("status IN ('attempted','accepted','uncertain')",name='ck_rcm_resident_email_status'),)
    request_key=db.Column(db.String(64),primary_key=True)
    organisation_id=db.Column(db.Integer,db.ForeignKey('retirement_organisation.id'),nullable=False)
    user_id=db.Column(db.Integer,db.ForeignKey('user.id'),nullable=False)
    report_digest=db.Column(db.String(64),nullable=False)
    status=db.Column(db.String(16),nullable=False)
    created_at=db.Column(db.DateTime(timezone=True),nullable=False,default=utcnow)
    finished_at=db.Column(db.DateTime(timezone=True))


class RetirementResidentCapture(db.Model):
    """One explicit Add/Save form creates at most one resident, even without identity data."""
    __tablename__='retirement_resident_capture'
    __table_args__=(db.ForeignKeyConstraint(['organisation_id','resident_id'],['retirement_resident.organisation_id','retirement_resident.id']),)
    request_key=db.Column(db.String(64),primary_key=True)
    organisation_id=db.Column(db.Integer,db.ForeignKey('retirement_organisation.id'),nullable=False)
    resident_id=db.Column(db.BigInteger,nullable=False)
    user_id=db.Column(db.Integer,db.ForeignKey('user.id'),nullable=False)
    created_at=db.Column(db.DateTime(timezone=True),nullable=False,default=utcnow)
