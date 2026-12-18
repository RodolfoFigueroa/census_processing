from census_processing.defs.assets.denue import denue_factory
from census_processing.ingestion.builder import EditionReader

READERS = {"denue": EditionReader(denue_factory, shape="collection")}
