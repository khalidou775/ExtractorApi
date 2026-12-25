"""Framework d'extraction Web configurable."""
from .Api_Extractor import ApiExtractor
from .factory import ExtractorFactory
from .orchestrator import Orchestrator
__all__ = ["ApiExtractor", "ExtractorFactory", "Orchestrator"]
