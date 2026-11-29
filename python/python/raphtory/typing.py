from datetime import datetime, date
from decimal import Decimal
from typing import Union, Literal, Mapping, Any
import raphtory

PropValue = Union[
    bool,
    int,
    float,
    Decimal,
    datetime,
    str,
    list["PropValue"],
    dict[str, "PropValue"],
]

GID = Union[int, str]

PropInput = Mapping[str, PropValue]

Direction = Literal["in", "out", "both"]

NodeInput = Union[int, str, "Node"]

TimeInput = Union[
    int, str, float, datetime, date, raphtory.EventTime, raphtory.OptionalEventTime
]

# Timestamps accepted by update methods (add_node, add_edge, ...): no EventTime.
UpdateTimeInput = Union[int, str, float, datetime, date]

Config = Mapping[str, Any]
