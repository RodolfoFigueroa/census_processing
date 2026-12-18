from census_processing.defs.assets.centroid import historical_centroids
from census_processing.ingestion.builder import EditionReader

READERS = {
    "historical_centroids": EditionReader(historical_centroids, shape="collection")
}
