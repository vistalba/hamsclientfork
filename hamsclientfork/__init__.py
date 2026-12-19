"""meteoswiss - Library to get data from meteo swiss"""

__version__ = "0.4.0"
__author__ = "websylv <div@webhu.org>"
__all__ = [
    "AsyncMeteoSwissClient",
    "ForecastPoint",
    "ForecastRun",
    "LocalForecast",
    "MeteoSwissFormatError",
    "PointType",
    "PollenMeasurement",
    "PollenStation",
    "StationType",
    "meteoSwissClient",
]

from .aio import AsyncMeteoSwissClient, LocalForecast
from .client import MeteoSwissFormatError, StationType, meteoSwissClient
from .local_forecast import ForecastPoint, ForecastRun, PointType
from .pollen import PollenMeasurement, PollenStation
