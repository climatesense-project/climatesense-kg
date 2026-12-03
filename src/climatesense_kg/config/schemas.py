"""Configuration schemas for the ClimateSense KG Pipeline."""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from .enrichment import CARDSClassifierName, default_cimple_model_versions


@dataclass
class FileProviderConfig:
    """Local-file provider configuration."""

    provider_type: Literal["file"]
    file_path: str | Path


@dataclass
class GitHubProviderConfig:
    """GitHub release-asset or repository-file configuration."""

    provider_type: Literal["github"]
    repository: str
    asset_pattern: str = "*.json"
    tag_pattern: str = ""
    extract_file: str | None = None
    mode: Literal["release", "repository"] = "release"
    repository_path: str = ""
    repository_ref: str = "main"
    max_download_size: str = "512MB"
    max_extract_size: str = "256MB"
    download_spool_threshold_bytes: int = 8 * 1024 * 1024

    timeout: int = 30

    def __post_init__(self) -> None:
        if not self.repository:
            raise ValueError("GitHub provider config requires 'repository'")
        if self.mode == "repository" and not self.repository_path:
            raise ValueError(
                "GitHub provider config in repository mode requires 'repository_path'"
            )
        if not self.repository_ref:
            raise ValueError("GitHub provider config requires 'repository_ref'")
        if self.download_spool_threshold_bytes <= 0:
            raise ValueError(
                "GitHub download spool threshold must be greater than zero"
            )


@dataclass
class GraphQLProviderConfig:
    """Paginated GraphQL provider configuration."""

    provider_type: Literal["graphql"]
    endpoint: str
    query: str
    variables: dict[str, Any] = field(default_factory=dict[str, Any])
    batch_size: int = 100
    max_retries: int = 3

    rate_limit_delay: float = 1.0
    timeout: int = 30

    def __post_init__(self) -> None:
        if not self.endpoint:
            raise ValueError("GraphQL provider config requires 'endpoint'")
        if not self.query:
            raise ValueError("GraphQL provider config requires 'query'")
        if self.batch_size <= 0:
            raise ValueError("GraphQL provider batch_size must be greater than zero")
        if self.max_retries <= 0:
            raise ValueError("GraphQL provider max_retries must be greater than zero")


@dataclass
class XWikiProviderConfig:
    """XWiki fact-check API provider configuration."""

    provider_type: Literal["xwiki"]
    base_url: str
    tags: list[str] = field(default_factory=list[str])
    rate_limit_delay: float = 1.0
    timeout: int = 30

    def __post_init__(self) -> None:
        if not self.base_url:
            raise ValueError("XWiki provider config requires 'base_url'")


@dataclass
class HttpProviderConfig:
    """Static HTTP download provider configuration."""

    provider_type: Literal["http"]
    url: str
    timeout: int = 30

    def __post_init__(self) -> None:
        if not self.url:
            raise ValueError("HTTP provider config requires 'url'")


ProviderConfig = (
    FileProviderConfig
    | GitHubProviderConfig
    | GraphQLProviderConfig
    | XWikiProviderConfig
    | HttpProviderConfig
)


@dataclass
class DataSourceConfig:
    """Configuration for a data source."""

    name: str
    type: Literal[
        "claimreviewdata",
        "climafacts",
        "euroclimatecheck",
        "dbkf",
        "defacto",
        "desmog",
        "climate-fever",
    ]
    provider: ProviderConfig
    enabled: bool = True
    cache_ttl_hours: float | None = None

    def __post_init__(self) -> None:
        if (
            not self.name
            or "/" in self.name
            or "\\" in self.name
            or self.name in (".", "..")
        ):
            raise ValueError(f"Invalid data source name: {self.name!r}")


@dataclass
class DocumentExtractionConfig:
    """Configuration for pre-identity document extraction."""

    enabled: bool = True
    max_workers: int = 32
    rate_limit_delay: float = 0.5
    timeout: int = 15
    max_retries: int = 2
    transient_retry_delay_hours: float = 1
    blocked_retry_delay_hours: float = 24 * 30
    dns_retry_delay_hours: float = 24 * 7
    content_retry_delay_hours: float = 24 * 30
    progress_interval_seconds: float = 10.0

    def __post_init__(self) -> None:
        if self.max_workers <= 0:
            raise ValueError("Document extraction max_workers must be positive")
        if any(
            delay < 0
            for delay in (
                self.transient_retry_delay_hours,
                self.blocked_retry_delay_hours,
                self.dns_retry_delay_hours,
                self.content_retry_delay_hours,
            )
        ):
            raise ValueError("Document extraction retry delays must be non-negative")
        if self.progress_interval_seconds < 0:
            raise ValueError(
                "Document extraction progress_interval_seconds must be non-negative"
            )


@dataclass
class DbpediaSpotlightConfig:
    """Configuration for DBpedia Spotlight entity extraction."""

    enabled: bool = False
    api_url: str = "https://dbpedia-spotlight.tools.eurecom.fr/rest/annotate"
    model_id: str = "dbpedia-spotlight-en"
    confidence: float = 0.5
    support: int = 20
    timeout: int = 20
    max_workers: int = 8

    def __post_init__(self) -> None:
        if self.max_workers <= 0:
            raise ValueError("DBpedia Spotlight max_workers must be positive")


@dataclass
class DbpediaEntityPropertiesConfig:
    """Configuration for DBpedia entity property enrichment."""

    enabled: bool = False
    sparql_endpoint: str = "https://dbpedia.org/sparql"
    properties: list[str] = field(default_factory=list[str])
    timeout: int = 20
    rate_limit_delay: float = 0.1


@dataclass
class OpenTapiocaConfig:
    """Configuration for OpenTapioca Wikidata entity extraction."""

    enabled: bool = False
    api_url: str = "https://opentapioca.tools.eurecom.fr/api/annotate"
    confidence: float = 0.5
    timeout: int = 20
    max_workers: int = 8

    def __post_init__(self) -> None:
        if self.max_workers <= 0:
            raise ValueError("OpenTapioca max_workers must be positive")


@dataclass
class RefinedConfig:
    """Configuration for ReFinED Wikidata entity extraction."""

    enabled: bool = False
    api_url: str = "https://refined.tools.eurecom.fr/annotate_text"
    confidence: float = 0.5
    timeout: int = 60
    max_workers: int = 6

    def __post_init__(self) -> None:
        if self.max_workers <= 0:
            raise ValueError("ReFinED max_workers must be positive")


@dataclass
class WikidataEntityPropertiesConfig:
    """Configuration for Wikidata entity property enrichment."""

    enabled: bool = False
    sparql_endpoint: str = "https://query.wikidata.org/sparql"
    properties: list[str] = field(default_factory=list[str])
    timeout: int = 20
    rate_limit_delay: float = 0.1


@dataclass
class CimpleConfig:
    """Configuration for individually persisted CIMPLE models."""

    enabled: bool = False
    model_versions: dict[str, str] = field(
        default_factory=default_cimple_model_versions
    )
    batch_size: int = 32
    max_length: int = 128
    timeout: int = 60
    rate_limit_delay: float = 0.1
    max_workers: int = 1

    def __post_init__(self) -> None:
        if self.batch_size <= 0:
            raise ValueError("CIMPLE batch_size must be positive")
        if self.max_workers <= 0:
            raise ValueError("CIMPLE max_workers must be positive")


@dataclass
class CARDSConfig:
    """Configuration for the CARDS taxonomy enricher."""

    enabled: bool = False
    classifier: CARDSClassifierName = "matcher"
    min_threshold: float = 0.25
    preset: str | None = None
    provider: str | None = None
    model: str | None = None
    cache_path: str | None = None
    use_preclassifier: bool = True
    concurrency: int | None = None
    climate_related_gate: bool = False
    languages: list[str] | None = None
    batch_size: int = 32
    max_workers: int = 1

    def __post_init__(self) -> None:
        if self.batch_size <= 0:
            raise ValueError("CARDS batch_size must be positive")
        if self.languages is not None and not self.languages:
            raise ValueError("CARDS languages must not be empty")
        if self.max_workers <= 0:
            raise ValueError("CARDS max_workers must be positive")
        if not 0 <= self.min_threshold <= 1:
            raise ValueError("CARDS min_threshold must be between 0 and 1")
        if self.concurrency is not None and self.concurrency <= 0:
            raise ValueError("CARDS concurrency must be positive")
        if self.classifier != "llm" and (
            self.preset
            or self.provider
            or self.model
            or not self.use_preclassifier
            or self.concurrency is not None
        ):
            raise ValueError(
                "CARDS preset, provider, model, use_preclassifier and concurrency "
                "only apply to the llm classifier"
            )


@dataclass
class EnrichmentConfig:
    """Configuration for enrichment methods."""

    progress_interval_seconds: float = 10.0
    dbpedia_spotlight: DbpediaSpotlightConfig = field(
        default_factory=DbpediaSpotlightConfig
    )
    dbpedia_entity_properties: DbpediaEntityPropertiesConfig = field(
        default_factory=DbpediaEntityPropertiesConfig
    )
    opentapioca: OpenTapiocaConfig = field(default_factory=OpenTapiocaConfig)
    refined: RefinedConfig = field(default_factory=RefinedConfig)
    wikidata_entity_properties: WikidataEntityPropertiesConfig = field(
        default_factory=WikidataEntityPropertiesConfig
    )
    cimple: CimpleConfig = field(default_factory=CimpleConfig)
    cards: CARDSConfig = field(default_factory=CARDSConfig)

    def __post_init__(self) -> None:
        if self.progress_interval_seconds < 0:
            raise ValueError(
                "Enrichment progress_interval_seconds must be non-negative"
            )
        if (
            self.dbpedia_entity_properties.enabled
            and not self.dbpedia_spotlight.enabled
        ):
            raise ValueError(
                "DBpedia entity properties require DBpedia Spotlight to be enabled"
            )
        if (
            self.wikidata_entity_properties.enabled
            and not self.opentapioca.enabled
            and not self.refined.enabled
        ):
            raise ValueError(
                "Wikidata entity properties require OpenTapioca or ReFinED "
                "to be enabled"
            )


@dataclass
class SnapshotRetentionConfig:
    """Retention policy for full RDF snapshot runs."""

    keep_latest: int = 0


@dataclass
class OutputConfig:
    """Configuration for RDF output."""

    output_path: str | Path = "data/rdf/{DATETIME}/{SOURCE}.nt.gz"
    base_uri: str = "http://data.climatesense-project.eu"
    retention: SnapshotRetentionConfig = field(default_factory=SnapshotRetentionConfig)

    def __post_init__(self) -> None:
        if self.retention.keep_latest < 0:
            raise ValueError("Output retention keep_latest must be non-negative")


@dataclass
class LoggingConfig:
    """Configuration for logging."""

    level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    format: str = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    file_path: str | Path | None = None
    max_file_size: str = "10MB"
    backup_count: int = 5


@dataclass
class CacheConfig:
    """Configuration for data cache."""

    cache_dir: str | Path = "cache"
    default_ttl_hours: float = 24.0


@dataclass
class PipelineConfig:
    """Main pipeline configuration."""

    data_sources: list[DataSourceConfig] = field(default_factory=list[DataSourceConfig])
    batch_size: int = 500
    progress_interval_seconds: float = 10.0
    document_extraction: DocumentExtractionConfig = field(
        default_factory=DocumentExtractionConfig
    )
    enrichment: EnrichmentConfig = field(default_factory=EnrichmentConfig)
    output: OutputConfig = field(default_factory=OutputConfig)
    logging: LoggingConfig = field(default_factory=LoggingConfig)
    cache: CacheConfig = field(default_factory=CacheConfig)

    def __post_init__(self) -> None:
        if self.batch_size <= 0:
            raise ValueError("Pipeline batch_size must be positive")
        if self.progress_interval_seconds < 0:
            raise ValueError("Pipeline progress interval must be non-negative")
