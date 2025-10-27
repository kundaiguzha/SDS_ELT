from pyspark.sql import SparkSession
from pyspark.sql import Row
import os
import json

spark = SparkSession.builder.appName("CASDataLoader").getOrCreate()

def load_multiple_csv(paths, header=True, infer_schema=True, delimiter=","):
    """
    Load multiple CSV files into a single Spark DataFrame.

    Args:
        paths (str or list): A directory path with wildcards (e.g., "/path/*.csv")
                             or a list of file paths.
        header (bool): Whether CSVs have a header row.
        infer_schema (bool): Whether to infer column types automatically.
        delimiter (str): Column delimiter (default is comma).

    Returns:
        DataFrame: Spark DataFrame containing all CSV data.
    """
    df = (
        spark.read
        .option("header", header)
        .option("inferSchema", infer_schema)
        .option("delimiter", delimiter)
        .csv(paths)
    )
    return df
def remove_dependencies(df , column ):

    # Convert DataFrame to RDD
    rdd = df.rdd
    cas_numbers = []
    def expand_row(row):
        """Split cas numbers and return multiple Row objects."""
        row_dict = row.asDict()
        cas_number = str(row_dict.get(column, '')).strip()

        # Detect delimiter
        if ';' in cas_number:
            cas_numbers.append([a.strip() for a in cas_number.split(';')])
        elif ',' in cas_number:
            cas_numbers.append([a.strip() for a in cas_number.split(',')])
        else:
            cas_numbers = [cas_number]

        # Create one Row per cas_number value
        new_rows = []
        for cas_number in cas_numbers:
            if cas_number:
                new_dict = row_dict.copy()
                new_dict['cas_number'] = cas_number
                new_rows.append(Row(**new_dict))

        return new_rows

    # Apply transformation using flatMap
    transformed_rdd = rdd.flatMap(expand_row)

    # Convert to DataFrame
    df_transformed = spark.createDataFrame(transformed_rdd)
    return df_transformed
# Main execution
if __name__ == "__main__":

    # ingest specific CSV files

    df_abbreviation_oel_restricted = load_multiple_csv([
    '/opt/airflow/s3-drive/bronze_data/abbreviation_oel_restricted.csv'
    ])
    df_abbreviation_oel_max = load_multiple_csv([
    '/opt/airflow/s3-drive/bronze_data/abbreviations_oel_max.csv.csv'
    ])
    df_biological_exposure_indices = load_multiple_csv([
    '/opt/airflow/s3-drive/bronze_data/biological_exposure_indices.csv'
    ])
    df_notations_biological_exposure_indices = load_multiple_csv([
    '/opt/airflow/s3-drive/bronze_data/notations_bei.csv'
    ])
    df_notations_oel_max = load_multiple_csv([
    '/opt/airflow/s3-drive/bronze_data/notations_oel_max.csv'
    ])
    df_occupational_exposure_limits_restricted = load_multiple_csv([
    '/opt/airflow/s3-drive/bronze_data/OCCUPATIONAL_EXPOSURE_LIMITS_RESTRICTED_LIMITS.csv'
    ])
    df_occupational_exposure_limits_max = load_multiple_csv([
    '/opt/airflow/s3-drive/bronze_data/occupational_exposure_limits.csv'
    ])
    df_prohibited_hazardous_chemicals= load_multiple_csv([
    '/opt/airflow/s3-drive/bronze_data/PROHIBITED_HAZARDOUS_CHEMICAL_AGENTS.csv'
    ])


    # Renaming columns

    df_abbreviation_oel_restricted = df_abbreviation_oel_restricted \
        .withColumnRenamed("Abbreviation", "abbreviation") \
        .withColumnRenamed("Full Form", "full_form") \
        .withColumnRenamed("Description", "description")

    df_abbreviation_oel_max = df_abbreviation_oel_max \
        .withColumnRenamed("Abbreviation", "abbreviation") \
        .withColumnRenamed("Full Form", "full_form") \
        .withColumnRenamed("Description", "description")
    all_abbreviations_df = df_abbreviation_oel_restricted.union(df_abbreviation_oel_max)


    df_biological_exposure_indices = df_biological_exposure_indices.select(
        "CAS Number",
        "Sample Matrix",
        "Sampling Time",
        "Value",
        "Unit",
        "Notation"
    )
    df_biological_exposure_indices = df_biological_exposure_indices \
        .withColumnRenamed("CAS Number", "cas_number") \
        .withColumnRenamed("Sample Matrix", "sample_matrix") \
        .withColumnRenamed("Sampling Time", "sampling_time") \
        .withColumnRenamed("Value", "value") \
        .withColumnRenamed("Unit", "unit") \
        .withColumnRenamed("Notation", "notation")

    all_notations_df = df_notations_biological_exposure_indices.union(df_notations_oel_max)


    all_notations_df = all_notations_df.select(
        "Notation",
        "Description"
    )
    all_notations_df = all_notations_df \
        .withColumnRenamed("Notation", "notation_code") \
        .withColumnRenamed("Description", "notation_description") 
    all_notations_df = all_notations_df.dropDuplicates(["notation_code"])

    df_occupational_exposure_limits_restricted = df_occupational_exposure_limits_restricted.select(
        "CAS_NUMBER",
        "FORMULA",
        "OEL_8HR_TWA_ppm",
        "OEL_8HR_TWA_mg_m3",
        "OEL_STEL_C_ppm",
        "OEL_STEL_C_mg_m3"
    )
    df_occupational_exposure_limits_restricted = df_occupational_exposure_limits_restricted \
        .withColumnRenamed("CAS_NUMBER", "cas_number") \
        .withColumnRenamed("FORMULA", "formula") \
        .withColumnRenamed("OEL_8HR_TWA_ppm", "oel_8hr_twa_ppm") \
        .withColumnRenamed("OEL_8HR_TWA_mg_m3", "oel_8hr_twa_mg_m3") \
        .withColumnRenamed("OEL_STEL_C_ppm", "oel_stel_c_ppm") \
        .withColumnRenamed("OEL_STEL_C_mg_m3", "oel_stel_c_mg_m3") 
    #df_prohibited_hazardous_chemicals = df_prohibited_hazardous_chemicals.select("CAS NUMBER")
    #df_prohibited_hazardous_chemicals= df_prohibited_hazardous_chemicals \
        #.withColumnRenamed("CAS NUMBER", "cas_number") \
        
    # Removing Dependencies cas_number

    #df_occupational_exposure_limits_max = remove_dependencies(df_occupational_exposure_limits_max , 'cas_number')
    #df_occupational_exposure_limits_restricted = remove_dependencies(df_occupational_exposure_limits_restricted , 'cas_number' )
    #df_biological_exposure_indices = remove_dependencies(df_biological_exposure_indices , 'cas_number')
    #all_abbreviations_df = remove_dependencies(all_abbreviations_df , 'cas_number')

        # Removing Dependencies notations

    #df_prohibited_hazardous_chemicals = remove_dependencies(df_prohibited_hazardous_chemicals , 'notations')
    #df_occupational_exposure_limits_restricted = remove_dependencies(df_occupational_exposure_limits_restricted , 'notations' )
    #df_biological_exposure_indices = remove_dependencies(df_biological_exposure_indices , 'notations')

        # Write Paquet files to the silver folder
    
    # Occupational_expossure_limits_restricted

    output_path = r'/opt/airflow/s3-drive/silver_data/occupational_exposure_limits_restricted/occupational_exposure_limits_restricted.parquet'
    df_occupational_exposure_limits_restricted = df_occupational_exposure_limits_restricted.toPandas()
    df_occupational_exposure_limits_restricted.to_parquet(output_path, index=False)

    # Occupational_expossure_limits_max

    #output_path = r'/opt/airflow/s3-drive/silver_data/occupational_exposure_limits_max/occupational_exposure_limits_max.parquet'
    #df_occupational_exposure_limits_max = df_occupational_exposure_limits_max.toPandas()
    #df_occupational_exposure_limits_max.to_parquet(output_path, index=False)

    # prohibited_hazardous_chemical_cas_numbernts

    output_path = r'/opt/airflow/s3-drive/silver_data/prohibited_hazardous_chemical_cas_numbernts/prohibited_hazardous_chemical_agents.parquet'
    df_prohibited_hazardous_chemicals = df_prohibited_hazardous_chemicals.toPandas()
    df_prohibited_hazardous_chemicals.to_parquet(output_path, index=False) 

    # biological_exposure_indices

    output_path = r'/opt/airflow/s3-drive/silver_data/biological_exposure_indices/biological_exposure_indices.parquet'
    df_biological_exposure_indices = df_biological_exposure_indices.toPandas()
    df_biological_exposure_indices.to_parquet(output_path, index=False) 

    # all_abbreviations

    output_path = r'/opt/airflow/s3-drive/silver_data/all_abbreviations/all_abbreviations.parquet'
    all_abbreviations_df = all_abbreviations_df.toPandas()
    all_abbreviations_df.to_parquet(output_path, index=False) 

# Stop Spark session
spark.stop()
   