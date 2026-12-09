"""Shared isolated SQLAlchemy ORM model definitions for ProTrade PostgreSQL temp-table test suites."""
import datetime
from flask_login import UserMixin
from sqlalchemy import Boolean, Column, DateTime, Float, ForeignKey, Integer, String, Text
from sqlalchemy.orm import declarative_base, relationship

Base = declarative_base()


class User(Base, UserMixin):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True)
    name = Column(String(100))
    email = Column(String(100), unique=True)
    role = Column(String(50), default="user")
    active = Column(Boolean, default=True)

    @property
    def is_active(self):
        return self.active


class MechShop(Base):
    __tablename__ = "mech_shops"
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    business_name = Column(String(150))
    address = Column(Text)
    phone = Column(String(50))
    email = Column(String(150))
    tax_number = Column(String(100))
    vat_rate = Column(Float, default=15.0)
    logo_url = Column(String(255))
    letterhead_url = Column(String(255))
    use_custom_letterhead = Column(Boolean, default=False)
    terms_and_conditions = Column(Text)
    trade = Column(String(50), default="mechanic")
    onboarding_status = Column(String(50), default="active")
    created_at = Column(DateTime, default=datetime.datetime.utcnow)


class MechClient(Base):
    __tablename__ = "mech_clients"
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=True)
    name = Column(String(150), nullable=False)
    phone = Column(String(50))
    email = Column(String(150))
    address = Column(Text)
    created_at = Column(DateTime, default=datetime.datetime.utcnow)

    vehicles = relationship("MechVehicle", backref="client", lazy=True)


class MechVehicle(Base):
    __tablename__ = "mech_vehicles"
    id = Column(Integer, primary_key=True)
    client_id = Column(Integer, ForeignKey("mech_clients.id"), nullable=False)
    make = Column(String(50))
    model = Column(String(50))
    year = Column(Integer)
    vin = Column(String(50))
    license_plate = Column(String(20))
    created_at = Column(DateTime, default=datetime.datetime.utcnow)

    job_cards = relationship("MechJobCard", backref="vehicle", lazy=True)


class MechJobCard(Base):
    __tablename__ = "mech_job_cards"
    id = Column(Integer, primary_key=True)
    job_number = Column(String(50), unique=True, nullable=False)
    vehicle_id = Column(Integer, ForeignKey("mech_vehicles.id"), nullable=False)
    status = Column(String(50), default="Quote")
    description = Column(Text)
    vat_rate = Column(Float, default=0.0)
    payment_method = Column(String(50), default="EFT")
    next_service_due = Column(String(100), nullable=True)
    created_at = Column(DateTime, default=datetime.datetime.utcnow)


class Debtor(Base):
    __tablename__ = "debtors"
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    name = Column(String(150), nullable=False)
    phone = Column(String(50))
    email = Column(String(150))
    slug_reference = Column(String(50), default="mechanic")
    reference_id = Column(Integer, nullable=True)
    sender_profile_id = Column(Integer, nullable=True)
    created_at = Column(DateTime, default=datetime.datetime.utcnow)


class SenderProfile(Base):
    __tablename__ = "sender_profiles"
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    business_name = Column(String(150))
    address = Column(Text)
    phone = Column(String(50))
    email = Column(String(150))
    is_default = Column(Boolean, default=True)


class AitTokenWallet(Base):
    __tablename__ = "ait_token_wallets"
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    balance = Column(Integer, default=50)
