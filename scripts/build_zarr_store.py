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


def initialize_vcsn_zarr_store(
    root: zarr.hierarchy.Group,
    min_date: datetime,
    max_date: datetime,
    n_lats: int,
    n_lons: int,
    lat_lst: list,
    lon_lst: list,
    sensors: list[str],
    chunk_shape: tuple = (1, 100, 100)  # Default chunk shape (time, lat, lon)
) -> zarr.hierarchy.Group:
    """
    Initializes or connects to a Zarr store on S3 for VCSN data,
    creating coordinate arrays (time, lat, lon) and data arrays for sensors.

    Args:
        root (zarr.hierarchy.Group): The root Zarr group to initialize.
        min_date (datetime): The start date for the time coordinate.
        max_date (datetime): The end date for the time coordinate.
        n_lats (int): The number of latitude points.
        n_lons (int): The number of longitude points.
        lat_lst (list): A list of latitude values.
        lon_lst (list): A list of longitude values.
        sensors (list[str]): A list of sensor names (e.g., ['rainfall', 'temperature']).
        chunk_shape (tuple): The shape of the chunks for the data arrays, default is (1, 100, 100).

    Returns:
        zarr.hierarchy.Group: The root Zarr group representing the initialized store.
    """

    # Calculate total days for time dimension
    total_days = (max_date - min_date).days + 1

    # --- Create Coordinate Arrays ---

    # Time coordinate array - Storing as days since min_date as integers
    # Check if 'time' array already exists to avoid recreating
    if 'time' not in root:
        time_coords_values_datetime = pd.date_range(min_date, max_date, freq='D')
        time_coords_values_numeric = (time_coords_values_datetime - min_date).days
        time_arr = root.create(
            name='time', # Standard name for the time coordinate variable
            shape=(total_days,),
            dtype='int32', # Store as integers (days)
            chunks=(total_days,), # Chunk the whole thing or appropriate size
            dimension_names=['time']
            # compressor=Blosc(cname='zstd', clevel=5) # Optional compressor, requires blosc import
        )
        time_arr[:] = time_coords_values_numeric.values # Store the integer values as a NumPy array
        # Add standard CF conventions for time encoding
        time_arr.attrs['units'] = f'days since {min_date.strftime("%Y-%m-%d")}'
        time_arr.attrs['calendar'] = 'proleptic_gregorian' # Standard calendar
        time_arr.attrs['long_name'] = 'time'
        time_arr.attrs['standard_name'] = 'time' # CF standard name
    else:
        print("Time coordinate array already exists. Skipping creation.")
        time_arr = root['time']


    # Latitude coordinate array
    # Check if 'lat' array already exists
    if 'lat' not in root:
        lat_arr = root.create(
            name='lat', # Standard name for the latitude coordinate variable
            shape=(n_lats,),
            dtype='float32',
            chunks=(n_lats,), # Chunk the whole thing
            dimension_names=['lat']
            # compressor=Blosc(cname='zstd', clevel=5) # Optional compressor
        )
        lat_arr[:] = lat_lst
        lat_arr.attrs['_ARRAY_DIMENSIONS'] = ['lat']
        lat_arr.attrs['units'] = 'degrees_north' # CF convention
        lat_arr.attrs['standard_name'] = 'latitude' # CF convention
        lat_arr.attrs['long_name'] = 'latitude'
    else:
        print("Latitude coordinate array already exists. Skipping creation.")
        lat_arr = root['lat']


    # Longitude coordinate array
    # Check if 'lon' array already exists
    if 'lon' not in root:
        lon_arr = root.create(
            name='lon', # Standard name for the longitude coordinate variable
            shape=(n_lons,),
            dtype='float32',
            chunks=(n_lons,), # Chunk the whole thing
            dimension_names=['lon']
            # compressor=Blosc(cname='zstd', clevel=5) # Optional compressor
        )
        lon_arr[:] = lon_lst
        lon_arr.attrs['_ARRAY_DIMENSIONS'] = ['lon']
        lon_arr.attrs['units'] = 'degrees_east' # CF convention
        lon_arr.attrs['standard_name'] = 'longitude' # CF convention
        lon_arr.attrs['long_name'] = 'longitude'
    else:
        print("Longitude coordinate array already exists. Skipping creation.")
        lon_arr = root['lon']


    # --- Create Sensor Data Arrays ---
    for sensor in sensors:
        if sensor not in root:
            # Create the array with appropriate shape and chunks
            arr = root.empty(
                name=sensor,
                shape=(total_days, n_lats, n_lons),
                chunks=chunk_shape,
                dtype='float32',
                dimension_names=['time', 'lat', 'lon']
                # compressor=Blosc(cname='zstd', clevel=5) # Optional compressor
            )
            # Add dimension labels
            arr.attrs['_ARRAY_DIMENSIONS'] = ['time', 'lat', 'lon']
            print(f"Created Zarr array for sensor: {sensor}")
        else:
            print(f"Zarr array for sensor '{sensor}' already exists. Skipping creation.")
            arr = root[sensor]

    # --- Update Root Group Attributes ---
    root.attrs.update({
        '_ARRAY_DIMENSIONS': ['time', 'lat', 'lon'], # This might be redundant for a group, but harmless
        'sensor_names': sensors,
        'time_encoding': {
            'units': f'days since {min_date.strftime("%Y-%m-%d")}',
            'calendar': 'proleptic_gregorian'
        },
        'Conventions': 'CF-1.8'
    })

    return root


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

    # Initialize zarr store
    # Configure S3 filesystem
    s3 = s3fs.S3FileSystem()
    s3_zarr_path = f"{vcsn_bucket}/{zarr_path}"

    # Create or connect to existing Zarr store on S3
    # overwrite=False ensures that if the store exists, it's not overwritten.
    # If it doesn't exist, it will be created.
    store = zarr.storage.FsspecStore(
        path=s3_zarr_path,
        fs=s3
    )
    root = zarr.group(store=store, overwrite=False)
    print(f"Connecting to Zarr store at: s3://{s3_zarr_path}")
    # If initialize_flag is True, initialize the Zarr store
    if initialize_flag:
        root = initialize_vcsn_zarr_store(
                root=root,
                min_date=min_date,
                max_date=max_date,
                n_lats=n_lats,
                n_lons=n_lons,
                lat_lst=lat_lst,
                lon_lst=lon_lst,
                sensors=sensors,
                chunk_shape=chunk_shape
        )
        print(f"Successfully initialized to Zarr store at: s3://{s3_zarr_path}")
    print(f"Root group contents: {list(root.keys())}")

    # Create a Coiled cluster in the same region as our data
    cluster = coiled.Cluster(
        name="vcsn-zarr-write",
        region=region_name,
        n_workers=100, #50
        worker_vm_types=["t3.small", "t3.medium", "t3.large"], # m6i.xlarge
    )
    client = cluster.get_client()

    # Iterate over each file and read the data
    print("Starting to read and write data to Zarr store...")
    for file in tqdm(files):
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
    print("Data writing to Zarr store completed.")

    # Consolidate metadata
    zarr.consolidate_metadata(store)
    print("Metadata consolidation completed.")

    # Close the Zarr store
    store.close()
    print("Zarr store closed.")
