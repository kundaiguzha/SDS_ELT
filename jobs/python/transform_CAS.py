from pyspark.sql import SparkSession
import os
import json
from pyspark.serializers import PickleSerializer, AutoBatchedSerializer
from pyspark.sql.types import StructType, StructField, StringType, FloatType
import pandas as pd
import glob

spark = SparkSession.builder.appName("CASDataLoader").getOrCreate()

# Ingestion from json files

def load_experimental_properties(json_dir):
    """
    Load experimentalProperties from multiple JSON files into a Spark DataFrame.
    """
    rows = []
    for file in os.listdir(json_dir):
        if file.endswith(".json"):
            with open(os.path.join(json_dir, file), "r", encoding="utf-8") as f:
                data = json.load(f)

            rn = data.get("rn")
            for prop in data.get("experimentalProperties", []):
                rows.append({
                    "rn": rn,
                    "property_name": prop.get("name"),
                    "property_value": prop.get("property"),
                    "property_sourceNumber": prop.get("sourceNumber")
                })

    return spark.createDataFrame(rows)


def load_property_citations(json_dir):
    """
    Load propertyCitations from multiple JSON files into a Spark DataFrame.
    """
    rows = []
    for file in os.listdir(json_dir):
        if file.endswith(".json"):
            with open(os.path.join(json_dir, file), "r", encoding="utf-8") as f:
                data = json.load(f)

            rn = data.get("rn")
            for cit in data.get("propertyCitations", []):
                rows.append({
                    "rn": rn,
                    "citation_docUri": cit.get("docUri"),
                    "citation_sourceNumber": cit.get("sourceNumber"),
                    "citation_source": cit.get("source")
                })

    return spark.createDataFrame(rows)


def load_synonyms(json_dir):
    """
    Load synonyms from multiple JSON files into a Spark DataFrame.
    """
    rows = []
    for file in os.listdir(json_dir):
        if file.endswith(".json"):
            with open(os.path.join(json_dir, file), "r", encoding="utf-8") as f:
                data = json.load(f)

            rn = data.get("rn")
            for syn in data.get("synonyms", []):
                rows.append({
                    "rn": rn,
                    "synonym": syn
                })

    return spark.createDataFrame(rows)


def load_replaced_rns(json_dir):
    """
    Load replacedRns from multiple JSON files into a Spark DataFrame.
    """
    rows = []
    for file in os.listdir(json_dir):
        if file.endswith(".json"):
            with open(os.path.join(json_dir, file), "r", encoding="utf-8") as f:
                data = json.load(f)

            rn = data.get("rn")
            for r in data.get("replacedRns", []):
                rows.append({
                    "rn": rn,
                    "replaced_rn": r
                })

    return spark.createDataFrame(rows)
def load_chemicals(json_dir):

    # Define the folder path
    folder_path = 'opt/airflow/s3-drive/bronze_data/details/'

    # Get list of JSON files in the folder
    json_files = glob.glob(os.path.join(folder_path, "*.json"))

    # Define schema for DataFrame
    schema = StructType([
        StructField("uri", StringType(), True),
        StructField("rn", StringType(), True),
        StructField("name", StringType(), True),
        StructField("inchi", StringType(), True),
        StructField("inchiKey", StringType(), True),
        StructField("smile", StringType(), True),
        StructField("canonicalSmile", StringType(), True),
        StructField("molecularFormula", StringType(), True),
        StructField("molecularMass", StringType(), True),
        StructField("hasMolfile", StringType(), True)
    ])

    # Initialize an empty list to collect data
    all_data = []

    # Iterate over each JSON file
    for file_path in json_files:
        #print(f"Processing file: {file_path}")
        try:
            # Load JSON data
            with open(file_path, 'r') as file:
                data = json.load(file)

            # Prepare data as a dictionary with proper type casting
            row = {
                "uri": str(data.get('uri', '')),
                "rn": str(data.get('rn', '')),
                "name": str(data.get('name', '')),
                "inchi": str(data.get('inchi', '')),
                "inchiKey": str(data.get('inchiKey', '')),
                "smile": str(data.get('smile', '')),
                "canonicalSmile": str(data.get('canonicalSmile', '')),
                "molecularFormula": str(data.get('molecularFormula', '')),
                "molecularMass": float(data.get('molecularMass', 0.0)),  # Cast to float
                "hasMolfile": str(data.get('hasMolfile', ''))
            }

            # Append to the data list
            all_data.append(row)

        except Exception as e:
            print(f"Error processing {file_path}: {str(e)}")
        # Create a single DataFrame from all collected data

    df = spark.createDataFrame(all_data, schema)
    return df

# Main execution
if __name__ == "__main__":

    json_dir = "/opt/airflow/s3-drive/bronze_data/details/"

    df_experimental = load_experimental_properties(json_dir)
    df_citations = load_property_citations(json_dir)
    df_synonyms = load_synonyms(json_dir)
    df_replaced = load_replaced_rns(json_dir)

    # Changing the column names
    df_citations = df_citations.select(
        "rn",
        "citation_sourceNumber",
        "citation_source",
        "citation_docUri"
    )
    df_citations = df_citations \
        .withColumnRenamed("rn", "cas_number") \
        .withColumnRenamed("citation_sourceNumber", "source_number") \
        .withColumnRenamed("citation_source", "source_text") \
        .withColumnRenamed("citation_docUri", "doc_uri") 
    df_experimental = df_experimental.select(
        "rn",
        "property_name",
        "property_sourceNumber",
        "property_value"
    )
    df_experimental = df_experimental \
        .withColumnRenamed("rn", "cas_number") \
        .withColumnRenamed("property_sourceNumber", "source_number")

    df_synonyms = df_synonyms \
        .withColumnRenamed("rn", "cas_number") \
        .withColumnRenamed("synonym", "synonym_name")

    df_replaced = df_replaced.select(
        "rn",
        "replaced_rn"
    )
    df_replaced = df_replaced \
        .withColumnRenamed("rn", "cas_number")

    # Write Paquet files to the silver folder
    
    # Replaced RN numbers

    output_path = r'/opt/airflow/s3-drive/silver_data/replaced_rn/replaced_rn.parquet'
    df_replaced=df_replaced.toPandas()
    df_replaced.to_parquet(output_path, index=False)

    # Synonyms

    output_path = r'/opt/airflow/s3-drive/silver_data/synonyms/synonyms.parquet'
    df_synonyms=df_synonyms.toPandas()
    df_synonyms.to_parquet(output_path, index=False) 

    # Experimental

    output_path = r'/opt/airflow/s3-drive/silver_data/experimental/experimental.parquet'
    df_experimental =df_experimental.toPandas()
    df_experimental.to_parquet(output_path, index=False) 

    # Citations

    output_path = r'/opt/airflow/s3-drive/silver_data/replaced_rn/replaced_rn.parquet'
    df_citations=df_citations.toPandas()
    df_citations.to_parquet(output_path, index=False) 
    
    df_chemicals = load_chemicals(json_dir)
    # Show schema and data for verification
    print("Final DataFrame Schema:")
    df_chemicals.printSchema()
    #print("Final DataFrame Data:")
    
    # Write Paquet files to the silver folder
    output_path = r'/opt/airflow/s3-drive/silver_data/chemicals/chemicals.parquet'
    df_chemicals=df_chemicals.toPandas()
    df_chemicals.to_parquet(output_path, index=False)
    

# Stop Spark session
spark.stop()


