import zarr
import s3fs
import boto3
import zipfile
import io
import json
import pandas as pd
import numpy as np
import time
import coiled
import xarray as xr
from tqdm import tqdm
from datetime import datetime
from collections import defaultdict
from botocore.exceptions import ClientError


def s3_key_exists(bucket_name: str, key_name: str) -> bool:
    """
    Checks if a key (object) exists in an S3 bucket.

    Args:
        bucket_name (str): The name of the S3 bucket.
        key_name (str): The full path to the object (key) within the bucket.

    Returns:
        bool: True if the key exists, False otherwise.
    """
    s3_client = boto3.client('s3')
    try:
        # Use head_object to check for existence without downloading the object
        s3_client.head_object(Bucket=bucket_name, Key=key_name)
        return True
    except ClientError as e:
        # If a ClientError is raised, check if it's a 404 Not Found error
        if e.response['Error']['Code'] == '404':
            return False
        else:
            # For other errors (e.g., permission issues, connectivity problems),
            # re-raise the exception or handle it as appropriate for your application.
            print(f"An unexpected error occurred: {e}")
            raise


def save_json_to_s3(data: dict, bucket_name: str, key_name: str) -> bool:
    """
    Saves a Python dictionary as a JSON file to an S3 bucket.

    Args:
        data (dict): The dictionary to be saved as JSON.
        bucket_name (str): The name of the S3 bucket.
        key_name (str): The full path to the object (key) within the bucket
                        (e.g., "data/vcsn_v2.zarr/vcsn_metadata.json").

    Returns:
        bool: True if the file was saved successfully, False otherwise.
    """
    s3_client = boto3.client('s3')
    try:
        # Convert the dictionary to a JSON string
        json_data = json.dumps(data, indent=4) # indent for readability

        # Upload the JSON string to S3
        s3_client.put_object(
            Bucket=bucket_name, 
            Key=key_name, 
            Body=json_data, 
            ContentType='application/json'
            )
        print(f"Successfully saved JSON data to s3://{bucket_name}/{key_name}")
        return True
    except ClientError as e:
        print(f"Error saving JSON data to S3: {e}")
        return False
    except Exception as e:
        print(f"An unexpected error occurred: {e}")
        return False


def read_json_metadata_from_s3(bucket_name, metadata_key):
    """
    Read JSON metadata file from S3
    """
    try:
        # Create an S3 client
        s3_client = boto3.client('s3')
        
        # Get the JSON object from S3
        response = s3_client.get_object(Bucket=bucket_name, Key=metadata_key)
        
        # Read and parse JSON content
        metadata = json.loads(response['Body'].read().decode('utf-8'))
        return metadata
        
    except Exception as e:
        print(f"Error reading metadata: {str(e)}")
        return None


def read_zipped_csv_and_metadata(bucket_name, csv_key, metadata_key):
    """
    Read both the zipped CSV and its metadata from S3
    """
    try:
        # Read metadata first
        metadata = read_json_metadata_from_s3(bucket_name, metadata_key)
        
        # Create an S3 client
        s3_client = boto3.client('s3')
        
        # Get the zipped CSV object
        response = s3_client.get_object(Bucket=bucket_name, Key=csv_key)
        
        # Read the zipped content
        zip_content = io.BytesIO(response['Body'].read())
        
        # Open the zip file and read CSV
        with zipfile.ZipFile(zip_content) as zip_file:
            csv_filename = zip_file.namelist()[0]
            with zip_file.open(csv_filename) as csv_file:
                df = pd.read_csv(csv_file)
        
        return {
            'data': df,
            'metadata': metadata
        }
                
    except Exception as e:
        print(f"Error: {str(e)}")
        return None


# Function to list all files in the S3 bucket with the given key prefix
def list_all_csv_files(bucket_name, prefix):
    files = []
    continuation_token = None
    while True:
        if continuation_token:
            response = s3.list_objects_v2(
                Bucket=bucket_name, 
                Prefix=prefix, 
                ContinuationToken=continuation_token
                )
        else:
            response = s3.list_objects_v2(
                Bucket=bucket_name, 
                Prefix=prefix
                )
        if 'Contents' in response:
            files.extend([obj['Key'] for obj in response['Contents'] if obj['Key'].endswith('.csv.zip')])
        # Check if there are more files to list
        if response.get('IsTruncated'):
            continuation_token = response.get('NextContinuationToken')
        else:
            break
    return files

def write_data(root, data, sensor, ts_idx, te_idx, lat_idx, lon_idx):
    """    Write data to the Zarr store for a specific sensor and location.
    Args:
        root (zarr.hierarchy.Group): The root Zarr group to write data into.
        data (np.ndarray): The data to write, should be shaped as (time, lat, lon).
        sensor (str): The sensor name.
        ts_idx (int): Start index for the time dimension.
        te_idx (int): End index for the time dimension.
        lat_idx (int): Index for the latitude dimension.
        lon_idx (int): Index for the longitude dimension.
    """
    root[sensor][ts_idx:te_idx, lat_idx:lat_idx+1, lon_idx:lon_idx+1] = data
    return root


if __name__ == "__main__":
    '''
    Run this script to list all CSV files in the specified S3 bucket.
    This script uses the boto3 library to interact with AWS S3.
    Make sure to set up your AWS credentials before running this script.
    You can set up your credentials by running:
    aws configure
    or by setting the AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY environment variables.
    '''
    # Set to True to initialize the Zarr store, False to skip initialization
    initialize_flag = False 
    # Initialize a session using Amazon S3
    s3 = boto3.client('s3')

    # Define the bucket name and key prefix
    region_name = 'ap-southeast-2'  # Specify the AWS region
    bucket_name = 'niwa-data-hub'   # Source VCSN data bucket
    vcsn_bucket = 'niwa-data-platform'  # Destination VCSN data bucket
    csv_key = 'vcsn-timeseries/'    # Key prefix for CSV files in the source bucket
    zarr_path = "data/vcsn_v2.zarr" # Path in the destination bucket for the Zarr store
    vcsn_metadata_key = f"{zarr_path}/vcsn_metadata.json"  # Metadata file path in the destination bucket
    # List all files in the specified S3 bucket with the given key prefix
    files = list_all_csv_files(bucket_name, csv_key)
    print(f"total num of files: {len(files)}")

    # Collect current data range & structure
    region_dict = defaultdict(list)
    lon_lst = []
    lat_lst = []
    region_lst = []
    agents_lst = []
    if not s3_key_exists(vcsn_bucket, vcsn_metadata_key):
        for file in tqdm(files):
            metadata_key = file.replace(".csv.zip", "_metadata.json")
            metadata = read_json_metadata_from_s3(
                bucket_name=bucket_name, 
                metadata_key=metadata_key
                )
            metadata = metadata['metadata']
            agentno = metadata['title'].split(',')[1].split('Agentno:')[-1].strip()
            region = metadata['region']
            min_date = metadata['dateMin']['$date']
            max_date = metadata['dateMax']['$date']
            lon_lst.append(metadata['geojson']['coordinates'][0])
            lat_lst.append(metadata['geojson']['coordinates'][1])
            region_lst.append(region)
            region_dict[region].append({agentno: metadata['geojson']['coordinates']})
            agents_lst.append(agentno)
        region_lst = [e for e in region_lst if e is not None]
        sensors = ['WindSpeed', 'VapPress', 'Tmin', 'Tmax', 
            'TempEarth10cm', 'SoilM', 'RH', 'Rain', 
            'Radiation', 'PET', 'MSLPress']
        lat_lst = np.unique(lat_lst)
        lon_lst = np.unique(lon_lst)
        region_lst = np.unique(region_lst)
        agents_lst = np.unique(agents_lst)
        vcsn_metadata = {
            'dateMin': min_date,
            'dateMax': max_date,
            'latitudes': list(lat_lst),
            'longitudes': list(lon_lst),
            'regions': region_dict,
            'sensors': sensors,
            'agents': list(agents_lst)
        }
        save_json_to_s3(
            data=vcsn_metadata, 
            bucket_name=vcsn_bucket, 
            key_name=vcsn_metadata_key
        )
        print("Metadata saving process completed.")
    else:
        vcsn_metadata = read_json_metadata_from_s3(
            bucket_name=vcsn_bucket, 
            metadata_key=vcsn_metadata_key
            )
        min_date = vcsn_metadata['dateMin']
        max_date = vcsn_metadata['dateMax']
        lat_lst = vcsn_metadata['latitudes']
        lon_lst = vcsn_metadata['longitudes']
        sensors = vcsn_metadata['sensors']
        agents_lst = vcsn_metadata['agents']
        region_lst = vcsn_metadata['regions']
        # open a sample metadata file
        file = files[0]
        metadata_key = file.replace(".csv.zip", "_metadata.json")
        metadata = read_json_metadata_from_s3(bucket_name, metadata_key)
        metadata = metadata['metadata']
        max_date_new = metadata['dateMax']['$date']
        if max_date_new != max_date:
            print(f'new max date {max_date_new} is different from recorded {max_date}')
            vcsn_metadata['dateMax'] = max_date_new
            max_date = max_date_new
            save_json_to_s3(
                data=vcsn_metadata, 
                bucket_name=vcsn_bucket, 
                key_name=vcsn_metadata_key
            )
            print('updated metadata with new max date')
    
    # Calculate array dimensions
    min_date = pd.to_datetime(min_date)
    max_date = pd.to_datetime(max_date)
    total_days = (max_date - min_date).days + 1
    n_lats = len(lat_lst)  # use num of unique latitudes
    n_lons = len(lon_lst)  # use num of unique longitudes
    time_lst = pd.date_range(min_date, max_date, freq='D').strftime('%Y-%m-%d').tolist()
    # time_lst = [e for e in time_lst if '-02-29' not in e] # remove lead year date feb29
    total_days = len(time_lst)
    n_agents = len(agents_lst)  # use num of unique agent numbers
    n_regions = len(region_lst)  # use num of unique regions
    # Define chunking scheme for data variables
    # The first dimension (time) is chunked, while lat/lon are not in this example
    # You might adjust chunking based on access patterns (e.g., smaller time chunks)
    chunk_shape = (500, n_lats, n_lons)

    # Configure S3 filesystem
    s3 = s3fs.S3FileSystem()
    bucket = "niwa-data-platform"
    # S3 path (without 's3://' prefix)
    s3_zarr_path = f"{bucket}/{zarr_path}"

    # Create or connect to existing Zarr store on S3
    store = zarr.storage.FsspecStore(
        path=s3_zarr_path,
        fs=s3
    )
    root = zarr.group(store=store, overwrite=False)

    print(f"Successfully connected to Zarr store at: s3://{s3_zarr_path}")
    print(f"Root group contents: {list(root.keys())}")

    # Define chunking scheme
    chunk_shape = (500, n_lats, n_lons)  # (days, lat, lon, sensors)

    # Create a Coiled cluster in the same region as our data
    cluster = coiled.Cluster(
        name="vcsn-zarr-update",
        region=region_name,
        n_workers=100, #50
        worker_vm_types=["t3.small", "t3.medium", "t3.large"], # m6i.xlarge
    )
    client = cluster.get_client()

    # TO-DO: the scripts below are used to update based on failed file lis index during initial
    # ingestion, to continue from last successful index
    # For actual VCSN zarr store update, need to check the max date in the store, and only
    # process data files with date range beyond the current max date in the store
    # TO-DO: Need to create a function to check the max_date, and update the zarr store based on 
    # date chunk index from previous last date index
    for file in tqdm(files[8960:]):
        metadata_key = file.replace(".csv.zip", "_metadata.json")
        result = read_zipped_csv_and_metadata(bucket_name, file, metadata_key)
        df = result['data']
        meta = result['metadata']
        meta = meta['metadata']
        lon = meta['geojson']['coordinates'][0]
        lat = meta['geojson']['coordinates'][1]
        lon_idx = list(lon_lst).index(lon)
        lat_idx = list(lat_lst).index(lat)
        # # removed leap year day 02-29
        # df = df[~df['Date'].str.contains('02-29')]
        df = df.reset_index()
        df["lat"] = lat
        df["lon"] = lon
        df["Date"] = pd.to_datetime(df["Date"])
        df.rename(columns={'Date': 'time'}, inplace=True)
        futures = []
        for i in range(0, df.shape[0], chunk_shape[0]):
            ts_idx = i
            te_idx = i+chunk_shape[0]
            for sensor in sensors + ['time', 'lat', 'lon']:
                data = df[[sensor]].values[ts_idx:te_idx]
                future = client.submit(
                    write_data, 
                    root,
                    data.reshape(data.shape[0], 1, 1), 
                    sensor, 
                    ts_idx, 
                    te_idx, 
                    lat_idx, 
                    lon_idx
                )
                futures.append(future)
        completed = 0
        while not all(future.done() for future in futures):
            new_completed = sum(future.done() for future in futures)
            if new_completed > completed:
                completed = new_completed
            time.sleep(0.1)

    # Consolidate metadata
    zarr.consolidate_metadata(store)