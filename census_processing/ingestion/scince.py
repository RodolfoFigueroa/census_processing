from census_processing.defs.assets.scince.common.common_2010_2020 import (
    scince_2010_2020_factory,
)
from census_processing.ingestion.builder import EditionReader

READERS = {"scince": EditionReader(scince_2010_2020_factory, shape="collection")}
