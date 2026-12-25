from .base import BaseExtractor
from .config import SourceConfig
from .Api_Extractor import ApiExtractor
from .storage import LocalStorage

class ExtractorFactory:
    """Registre extensible de classes d'extraction."""
    registry: dict[str, type[BaseExtractor]] = {"api": ApiExtractor}

    @classmethod
    def create(cls, config: SourceConfig, storage: LocalStorage | None = None) -> BaseExtractor:
        return cls.registry[config.type](config, storage)

    @classmethod
    def register(cls, name: str, extractor: type[BaseExtractor]) -> None:
        cls.registry[name] = extractor
