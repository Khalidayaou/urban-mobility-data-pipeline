import glob
import os
import dlt
import pandas as pd


@dlt.resource(name="trips", write_disposition="replace")
def citibike_trips_resource(data_dir: str):
    csv_files = sorted(glob.glob(os.path.join(data_dir, "*.csv")))
    if not csv_files:
        raise FileNotFoundError(f"Aucun fichier CSV trouvé dans {data_dir}")

    for file_path in csv_files:
        print(f"Lecture de {os.path.basename(file_path)}...")
        for chunk in pd.read_csv(file_path, chunksize=100_000, low_memory=False):
            chunk.columns = [c.strip().lower().replace(" ", "_") for c in chunk.columns]
            yield chunk.to_dict(orient="records")


def run_pipeline():
    raw_dir = os.getenv("DATA_LAKE_DIR", os.path.join("data-lake", "raw", "citibike"))
    pg_host = os.getenv("POSTGRES_HOST", "localhost")

    pipeline = dlt.pipeline(
        pipeline_name="citibike_postgres_pipeline",
        destination="postgres",
        dataset_name="raw_citibike",
    )

    print(f"Démarrage du chargement vers PostgreSQL ({pg_host}, schéma: raw_citibike)...")
    load_info = pipeline.run(
        citibike_trips_resource(raw_dir),
        credentials=f"postgresql://admin:password@{pg_host}:5432/mobility_db",
    )
    print(load_info)


if __name__ == "__main__":
    run_pipeline()