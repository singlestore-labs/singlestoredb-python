#!/usr/bin/env python
"""SingleStoreDB Cloud Billing Usage."""
import datetime
from typing import Any
from typing import Dict
from typing import List
from typing import Optional

from .manager import Manager
from .utils import camel_to_snake
from .utils import to_datetime_strict
from .utils import vars_to_str


class UsageItem:
    """Usage statistics."""

    def __init__(
        self,
        start_time: datetime.datetime,
        end_time: datetime.datetime,
        owner_id: str,
        resource_id: str,
        resource_name: str,
        resource_type: str,
        value: str,
    ):
        #: Starting time for the usage duration
        self.start_time = start_time

        #: Ending time for the usage duration
        self.end_time = end_time

        #: Owner ID
        self.owner_id = owner_id

        #: Resource ID
        self.resource_id = resource_id

        #: Resource name
        self.resource_name = resource_name

        #: Resource type
        self.resource_type = resource_type

        #: Usage statistic value
        self.value = value

        self._manager: Optional[Manager] = None

    def __str__(self) -> str:
        """Return string representation."""
        return vars_to_str(self)

    def __repr__(self) -> str:
        """Return string representation."""
        return str(self)

    @classmethod
    def from_dict(
        cls,
        obj: Dict[str, Any],
        manager: Manager,
    ) -> 'UsageItem':
        """
        Convert dictionary to a ``UsageItem`` object.

        Parameters
        ----------
        obj : dict
            Key-value pairs to retrieve billing usage information from
        manager : ClusterManager, optional
            The ClusterManager the UsageItem belongs to

        Returns
        -------
        :class:`UsageItem`

        """
        out = cls(
            end_time=to_datetime_strict(obj['endTime']),
            start_time=to_datetime_strict(obj['startTime']),
            owner_id=obj['ownerID'],
            resource_id=obj['resourceID'],
            resource_name=obj['resourceName'],
            resource_type=obj['resourceType'],
            value=obj['value'],
        )
        out._manager = manager
        return out


class BillingUsageItem:
    """Billing usage item."""

    def __init__(
        self,
        description: str,
        metric: str,
        usage: List[UsageItem],
    ):
        """Use :attr:`ClusterManager.billing.usage` instead."""
        #: Description of the usage metric
        self.description = description

        #: Name of the usage metric
        self.metric = metric

        #: Usage statistics
        self.usage = list(usage)

        self._manager: Optional[Manager] = None

    def __str__(self) -> str:
        """Return string representation."""
        return vars_to_str(self)

    def __repr__(self) -> str:
        """Return string representation."""
        return str(self)

    @classmethod
    def from_dict(
        cls,
        obj: Dict[str, Any],
        manager: Manager,
    ) -> 'BillingUsageItem':
        """
        Convert dictionary to a ``BillingUsageItem`` object.

        Parameters
        ----------
        obj : dict
            Key-value pairs to retrieve billing usage information from
        manager : ClusterManager, optional
            The ClusterManager the BillingUsageItem belongs to

        Returns
        -------
        :class:`BillingUsageItem`

        """
        # The server sends ``Usage``; the OpenAPI spec says ``usage``. Read
        # either, so a server brought in line with its spec still parses.
        usage = obj['Usage'] if 'Usage' in obj else obj['usage']
        out = cls(
            description=obj['description'],
            metric=str(camel_to_snake(obj['metric'])),
            usage=[UsageItem.from_dict(x, manager) for x in usage],
        )
        out._manager = manager
        return out
