import requests
import os
import json
import pdfplumber
import pandas as pd
import logging
from pyspark.sql import SparkSession

# Set up logging
logging.basicConfig(level=logging.INFO)

# Create a Spark session
spark = SparkSession.builder \
    .appName("Pandas to Spark") \
    .getOrCreate()
# Base URL
BASE_URL = "https://commonchemistry.cas.org/api"

# Directory to store JSON files
# Update paths to use Airflow's mounted directory
SAVE_DIR_RESULTS = "/opt/airflow/s3-drive/bronze_data/results/"
SAVE_DIR_DETAILS = "/opt/airflow/s3-drive/bronze_data/details/"

# Ensure directories exist
os.makedirs(SAVE_DIR_RESULTS, exist_ok=True)
os.makedirs(SAVE_DIR_DETAILS, exist_ok=True)

# Function to search for substances
def search_substances(query, page=1):
    """Search for substances and save the results to a JSON file."""
    endpoint = f"{BASE_URL}/search"
    params = {"q": query, "page": page}
    response = requests.get(endpoint, params=params)

    if response.status_code == 200:
        data = response.json()
        file_path = os.path.join(SAVE_DIR_RESULTS, f"search_results_{query}.json")

        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=4)

        print(f"✅ Search results saved: {file_path}")

        # Extract CAS RNs
        cas_rns = [item["rn"] for item in data.get("results", [])]
        return cas_rns
    else:
        print(f"❌ Error {response.status_code}: {response.text}")
        return []

# Function to get substance details
def get_substance_details(cas_rn):
    """Retrieve substance details and save to a JSON file."""
    endpoint = f"{BASE_URL}/detail"
    params = {"cas_rn": cas_rn}
    response = requests.get(endpoint, params=params)

    if response.status_code == 200:
        data = response.json()
        file_path = os.path.join(SAVE_DIR_DETAILS, f"details_{cas_rn}.json")

        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=4)

        print(f"✅ Details saved: {file_path}")
    else:
        print(f"❌ Error {response.status_code}: {response.text}")

# create a list for rns numbers in the pdf document
def get_list(paths):
    """
    Read multiple CSV files into Spark DataFrames and extract all CAS numbers into a list.
    
    Args:
        paths (list): List of CSV file paths to read
    
    Returns:
        tuple: (list_of_dataframes, cas_numbers_list)
    """
    dataframes = []
    all_cas_numbers = []
    
    # Read CSV files into Spark DataFrames
    for csv_path in paths:
        df = spark.read.csv(
            csv_path,
            header=True,
            inferSchema=True,
            quote='"',         # Treat text inside double quotes as one field
            escape='"',        # Escape quotes inside quoted values
            multiLine=False    # Set to True if values can span multiple lines
        )
        
        # Add the DataFrame to our list
        dataframes.append(df)
        
        # Extract CAS numbers from this DataFrame
        # Handle different possible column names for CAS numbers
        cas_column_names = ['CAS_NUMBER', 'CAS_Number', 'CAS Number', 'cas_number']
        cas_column = None
        
        for col_name in cas_column_names:
            if col_name in df.columns:
                cas_column = col_name
                break
        
        if cas_column:
            # Collect CAS numbers from this DataFrame
            cas_numbers = df.select(cas_column).rdd.flatMap(lambda x: x).collect()
            
            # Process each CAS number entry, splitting on delimiters
            for cas_entry in cas_numbers:
                if cas_entry is not None and str(cas_entry).strip() != "":
                    cas_str = str(cas_entry).strip()
                    
                    # Split on common delimiters: semicolon, comma, ampersand
                    # First split on semicolons, then commas, then ampersands
                    individual_cas = []
                    for part in cas_str.split(';'):
                        for subpart in part.split(','):
                            for final_part in subpart.split('&'):
                                cleaned_cas = final_part.strip()
                                if cleaned_cas and cleaned_cas != "":
                                    individual_cas.append(cleaned_cas)
                    
                    # Add all individual CAS numbers to our master list
                    all_cas_numbers.extend(individual_cas)
        else:
            print(f"Warning: No CAS number column found in {csv_path}")
    
    # Remove duplicates while preserving order
    unique_cas_numbers = list(dict.fromkeys(all_cas_numbers))
    
    print(f"Successfully loaded {len(dataframes)} CSV files into Spark DataFrames")
    print(f"Extracted {len(unique_cas_numbers)} unique CAS numbers")
    
    return unique_cas_numbers

# Main execution
if __name__ == "__main__":
    # Path to your CSV file
    csv_path = "/opt/airflow/s3-drive/bronze_data/occupational_exposure_limits.csv"
    csv_path2 = '/opt/airflow/s3-drive/bronze_data/biological_exposure_indices.csv'
    csv_path3 = '/opt/airflow/s3-drive/bronze_data/OCCUPATIONAL_EXPOSURE_LIMITS_RESTRICTED_LIMITS.csv'
    csv_path4 = '/opt/airflow/s3-drive/bronze_data/PROHIBITED_HAZARDOUS_CHEMICAL_AGENTS.csv'
    paths= [csv_path,csv_path2,csv_path3,csv_path4]
    queries=get_list(paths)
    for query in queries : 
        
        # Step 1: Search for substances
        cas_rns = search_substances(query)

        # Step 2: Fetch details for each CAS RN
        if cas_rns:
            for cas_rn in cas_rns:
                get_substance_details(cas_rn)
        else:
            print("⚠️ No CAS RNs found.")

spark.stop()