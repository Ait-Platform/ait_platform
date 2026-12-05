"""Global reusable AIT geographical reference models: Country -> Province -> Municipality."""
from __future__ import annotations

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import relationship

from app.extensions import db


class RefProvince(db.Model):
    __tablename__ = "ref_province"
    __table_args__ = (
        UniqueConstraint("country_code", "code", name="uq_ref_province_country_code"),
        UniqueConstraint("country_code", "short_code", name="uq_ref_province_country_short_code"),
        UniqueConstraint("country_code", "name", name="uq_ref_province_country_name"),
        Index("ix_ref_province_country_active", "country_code", "is_active", "name"),
    )

    id = Column(Integer, primary_key=True)
    country_code = Column(
        String(2),
        ForeignKey("ref_country_currency.alpha2", ondelete="RESTRICT"),
        nullable=False,
    )
    code = Column(String(16), nullable=False)
    short_code = Column(String(8), nullable=False)
    name = Column(String(120), nullable=False)
    is_active = Column(Boolean, nullable=False, default=True, server_default="true")
    created_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

    municipalities = relationship("RefMunicipality", back_populates="province", lazy="select")


class RefMunicipality(db.Model):
    __tablename__ = "ref_municipality"
    __table_args__ = (
        UniqueConstraint("official_code", name="uq_ref_municipality_official_code"),
        UniqueConstraint("province_id", "name", "municipality_type", name="uq_ref_municipality_prov_name_type"),
        CheckConstraint(
            "municipality_type IN ('metropolitan', 'local', 'district')",
            name="ck_ref_municipality_type",
        ),
        CheckConstraint(
            "category_code IN ('A', 'B', 'C')",
            name="ck_ref_municipality_category",
        ),
        CheckConstraint(
            "municipality_type <> 'district' OR parent_municipality_id IS NULL",
            name="ck_ref_municipality_district_no_parent",
        ),
        CheckConstraint(
            "municipality_type <> 'metropolitan' OR parent_municipality_id IS NULL",
            name="ck_ref_municipality_metro_no_parent",
        ),
        Index("ix_ref_municipality_province_type_name", "province_id", "municipality_type", "name"),
        Index("ix_ref_municipality_parent", "parent_municipality_id"),
    )

    id = Column(Integer, primary_key=True)
    province_id = Column(
        Integer,
        ForeignKey("ref_province.id", ondelete="RESTRICT"),
        nullable=False,
    )
    parent_municipality_id = Column(
        Integer,
        ForeignKey("ref_municipality.id", ondelete="RESTRICT"),
        nullable=True,
    )
    official_code = Column(String(24), nullable=False)
    name = Column(String(150), nullable=False)
    municipality_type = Column(String(24), nullable=False)
    category_code = Column(String(4), nullable=False)
    is_selectable_for_property = Column(Boolean, nullable=False, default=True, server_default="true")
    is_active = Column(Boolean, nullable=False, default=True, server_default="true")
    created_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

    province = relationship("RefProvince", back_populates="municipalities")
    parent_municipality = relationship("RefMunicipality", remote_side=[id], lazy="select")
    billing_config = relationship(
        "RefMunicipalityBillingConfig",
        back_populates="municipality",
        uselist=False,
        lazy="select",
    )


class RefMunicipalityBillingConfig(db.Model):
    __tablename__ = "ref_municipality_billing_config"
    __table_args__ = (
        UniqueConstraint("municipality_id", name="uq_ref_muni_billing_config_municipality"),
        CheckConstraint(
            "NOT automated_billing_supported OR (billing_engine_key IS NOT NULL AND length(trim(billing_engine_key)) > 0)",
            name="ck_ref_muni_billing_engine_required",
        ),
    )

    id = Column(Integer, primary_key=True)
    municipality_id = Column(
        Integer,
        ForeignKey("ref_municipality.id", ondelete="RESTRICT"),
        nullable=False,
    )
    general_pm_available = Column(Boolean, nullable=False, default=True, server_default="true")
    automated_billing_supported = Column(Boolean, nullable=False, default=False, server_default="false")
    billing_engine_key = Column(String(64), nullable=True)
    tariff_system_label = Column(String(120), nullable=True)
    notes = Column(Text, nullable=True)
    updated_at = Column(DateTime(timezone=True), nullable=False, server_default=func.now())

    municipality = relationship("RefMunicipality", back_populates="billing_config")
