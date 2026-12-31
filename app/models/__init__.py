# app/models/__init__.py
from .auth import User, ApprovedAdmin, UserEnrollment, AuthPaymentLog, AitTokenWallet, AitTokenTransaction
from .franchisee import FranchiseeRegistration
from .franchise_client import FranchiseBillingProfile, FranchiseClientAccount, FranchiseClientTransaction
from .billing import (
    BilProperty, BilTenant, BilMeter,
    BilMeterReading, BilTariff, BilFixedItem, BilMeterFixedCharge,
    BilPayment, BilLease, BilConsumption
)

__all__ = [
    "User", "ApprovedAdmin", "UserEnrollment", "AuthPaymentLog",
    "BilProperty", "BilTenant", "BilMeter",
    "BilMeterReading", "BilTariff", "BilFixedItem", "BilMeterFixedCharge",
    "BilPayment", "BilLease", "BilConsumption",
    "AitTokenWallet", "AitTokenTransaction"
]

# app/models/__init__.py
# existing exports...
from .loss import (
    LcaOverallItem, LcaExplain,LcaInstruction, LcaPause,
    LcaPhase, LcaPhaseItem, LcaProgressItem, LcaQuestion
)

from .adv_math import AdvMathProgress, AdvMathAssessment, AdvMathQuestion, AdvMathStep
from .practice_crm import CrmPractice, CrmPracticeUser, CrmEnquiry, CrmAuditLog
from .hds import HdsOrganization, HdsClaim

from .debtors import SoaProfile, Debtor, DebtorLedger, DebtorChargeMap

import app.models.culturalfire
import app.models.healthcore

from .cptd import CptdRegistration, CptdProgress, CptdEvaluation
__all__.extend(['CptdRegistration', 'CptdProgress', 'CptdEvaluation'])

from .sace import SaceDocument, SaceWorkshopInteraction
__all__.extend(['SaceDocument', 'SaceWorkshopInteraction'])


from .core import CoreOrganization, CoreOrganizationMember, CoreRole, CorePermission, CoreRolePermission, CoreRoleAssignment, CoreInteraction, CoreTask, CoreRemunerationRule, CoreRemunerationEvent, CoreAuditEvent, CoreAiRequest, CoreAiUsage
__all__.extend(['CoreOrganization', 'CoreOrganizationMember', 'CoreRole', 'CorePermission', 'CoreRolePermission', 'CoreRoleAssignment', 'CoreInteraction', 'CoreTask', 'CoreRemunerationRule', 'CoreRemunerationEvent', 'CoreAuditEvent', 'CoreAiRequest', 'CoreAiUsage'])

from .uip import UipProvider, UipWorkOrder, UipMunicipalReferral, UipCommitteeMeeting, UipResolution

from .uip import (UipMemberProfile, UipProperty, UipPropertyMember,
                 UipMemberRepresentative, UipCommunicationPreference, UipAuditEvent)
__all__.extend(["UipMemberProfile", "UipProperty", "UipPropertyMember",
                "UipMemberRepresentative", "UipCommunicationPreference", "UipAuditEvent"])

from .uip import UipProviderCapability, UipProviderUser, UipWorkOrderAction
__all__.extend(["UipProviderCapability", "UipProviderUser", "UipWorkOrderAction"])

from .uip_governance import UipSurvey, UipSurveyResponse, UipDecisionEvent, UipDelegation, UipCommitteeTerm, UipCommitteeMember
__all__.extend(["UipSurvey", "UipSurveyResponse", "UipDecisionEvent", "UipDelegation", "UipCommitteeTerm", "UipCommitteeMember"])

from .retire import (RetirementOrganisation, RetirementRole, RetirementMembership,
                     RetirementWaitingUser, RetirementAssociationReview,
                     RetirementRelationship, RetirementStaffRoleAssignment, RetirementAuthorityEvent)
__all__.extend(["RetirementOrganisation", "RetirementRole", "RetirementMembership"])

# Independent HOME endorsement metadata (no startup writes).
from .sace_home import (HomeController, HomeProvisioning, HomeInvitation, HomePledge,
                        HomeAssignment, HomeDocument, HomeDocumentVersion, HomeEvidence)

from .sace_reading_engagement import (ReadingEngagement, ReadingControllerAppointment, ReadingAssignmentContext)
__all__.extend(["ReadingEngagement", "ReadingControllerAppointment", "ReadingAssignmentContext"])

from .sace_reading_audit import ReadingAuditEvent
__all__.append("ReadingAuditEvent")

from .tenant_identity import BilTenantIdentity

from .contact_email import ContactEmailAttempt

from .password_reset_email import PasswordResetRequest, PasswordResetSend

from .retire_payments import RetirementRegistrationOrder, RetirementHomeWallet, RetirementHomeCredit
__all__.extend(['RetirementRegistrationOrder','RetirementHomeWallet','RetirementHomeCredit'])

from .geo import RefProvince, RefMunicipality, RefMunicipalityBillingConfig
__all__.extend(['RefProvince', 'RefMunicipality', 'RefMunicipalityBillingConfig'])

from .retire_resident import RetirementResident, RetirementResidentOutputEmail, RetirementResidentCapture
__all__.extend(["RetirementResident", "RetirementResidentOutputEmail", "RetirementResidentCapture"])
