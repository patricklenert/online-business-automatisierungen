from typing import List, Optional, Dict, Any
from datetime import datetime


class Link:
    self: str
    next: Optional[str]
    previous: Optional[str]


class Address:
    street: str
    units: List[str]


class Responsibility:
    roleName: str
    roleType: str
    contactId: str
    contactInternalId: int
    contactName: str
    email: Optional[str]
    telephone: str


class Property:
    id: str
    internalId: int
    name: str
    note: str
    country: str
    city: str
    postalCode: str
    number: str
    mscNumber: Optional[str]
    mscProviderName: Optional[str]
    mscProviderIdentifier: Optional[str]
    images: List[Any]
    addresses: List[Address]
    responsibilities: List[Responsibility]
    customFields: Dict[str, Any]
    appLink: str


class Contract:
    id: str
    startDate: datetime
    endDate: Optional[datetime]
    unitId: Optional[str]
    propertyId: Optional[str]
    type: str
    contacts: Optional[List[str]]


class Unit:
    id: str
    internalId: int
    number: str
    purpose: str
    area: Optional[str]
    floor: Optional[str]
    rooms: Optional[str]
    mscNumber: Optional[str]
    propertyMscNumber: Optional[str]
    votingShare: Optional[float]
    name: str
    note: str
    propertyId: Optional[str]
    address: Optional[str]
    contracts: List[Contract]
    customFields: Dict[str, Any]
    appLink: str


class Contact:
    id: str
    internalId: int
    title: str
    salutation: str
    firstName: str
    lastName: str
    companyName: str
    companyRole: str
    email: Optional[str]
    telephone: str
    mobile: str
    fax: str
    website: Optional[str]
    street: str
    postalCode: str
    city: str
    country: str
    note: str
    isRegistered: bool
    preferredWayOfContact: str
    customFields: Dict[str, Optional[str]]
    contracts: List[Contract]
    isInvited: bool
    appLink: str


class Properties:
    _links: Link
    list: List[Property]


class Units:
    _links: Link
    list: List[Unit]


class Contacts:
    _links: Link
    list: List[Contact]
