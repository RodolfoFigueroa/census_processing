from census_processing.defs.assets.census.census_2010_2020 import census_ingest_factory
from census_processing.ingestion.builder import EditionReader

READERS = {"census": EditionReader(census_ingest_factory, shape="collection")}
