# Data Platform VCSN Zarr Store

Manages VCSN (Virtual Climate Station Network) Zarr store for the data platform project. This pipeline processes VCSN timeseries data from S3 and converts it into an optimized Zarr format for efficient cloud-based access.

## Repository Structure

- [infra](infra/) - Terraform infrastructure as code
  - [1-terraform-init](infra/1-terraform-init/) - Remote state setup (prerequisite)
  - [2-vcsn-zarr](infra/2-vcsn-zarr/) - VCSN Zarr resources
- [scripts](scripts/) - Python scripts for Zarr store operations
  - `build_zarr_store.py` - Initial Zarr store creation from VCSN CSV data
  - `update_zarr_store.py` - Incremental updates to existing Zarr store
- [notebooks](notebooks/) - Jupyter notebooks for testing and demos
  - `build_and_update_vcsn_zarr_store.ipynb` - Build/update workflow
  - `demo_VCSN_Zarr.ipynb` - Usage examples

## Prerequisites

- Python >=3.13
- AWS credentials configured (`aws configure`)
- Terraform (for infrastructure deployment)

## Setup

Install dependencies using uv:
```bash
uv sync
```

Or with pip:
```bash
pip install -e .
```

## Usage

### Building the Zarr Store

Initial creation of the Zarr store from VCSN CSV files:
```bash
python scripts/build_zarr_store.py
```

### Updating the Zarr Store

Incremental updates with new data:
```bash
python scripts/update_zarr_store.py
```

## Zarr Store Architecture

### Data Structure

The VCSN Zarr store is organized as a 3-dimensional array with the following structure:

- **Dimensions**: `(time, lat, lon)`
  - `time`: Daily timeseries from min_date to max_date
  - `lat`: Unique latitude coordinates of VCSN stations
  - `lon`: Unique longitude coordinates of VCSN stations

- **Coordinate Arrays**:
  - `time`: Integer days since min_date (CF-compliant encoding)
  - `lat`: Float32 latitude values in degrees_north
  - `lon`: Float32 longitude values in degrees_east

- **Data Variables** (11 sensors):
  - `WindSpeed`: Wind speed measurements
  - `VapPress`: Vapor pressure
  - `Tmin`: Minimum temperature
  - `Tmax`: Maximum temperature
  - `TempEarth10cm`: Soil temperature at 10cm depth
  - `SoilM`: Soil moisture
  - `RH`: Relative humidity
  - `Rain`: Rainfall
  - `Radiation`: Solar radiation
  - `PET`: Potential evapotranspiration
  - `MSLPress`: Mean sea level pressure

- **Chunking**: `(500, n_lats, n_lons)` - optimized for time-series access
- **Storage**: S3 bucket `niwa-data-platform` at `data/vcsn_v2.zarr`
- **Metadata**: Stored in `vcsn_metadata.json` within the Zarr store

### Store Creation Procedure

The `build_zarr_store.py` script performs the following steps:

1. **Metadata Collection**
   - Lists all CSV files from S3 source bucket (`niwa-data-hub/vcsn-timeseries/`)
   - Extracts metadata from each station's JSON file
   - Collects unique coordinates, date ranges, regions, and agent numbers
   - Saves consolidated metadata to `vcsn_metadata.json`

2. **Store Initialization**
   - Creates coordinate arrays (time, lat, lon) with CF conventions
   - Initializes empty data arrays for all 11 sensors
   - Sets up chunking scheme for optimal cloud access
   - Configures Zarr group attributes and metadata

3. **Data Ingestion**
   - Spawns Coiled cluster (100 workers) in `ap-southeast-2` region
   - Processes each station's zipped CSV file in parallel
   - Maps station coordinates to array indices
   - Writes data in chunks (500 days) to corresponding array positions
   - Uses distributed futures for concurrent S3 writes

4. **Finalization**
   - Consolidates Zarr metadata for faster access
   - Closes store connections

### Update Mechanism

The `update_zarr_store.py` script handles incremental updates:

1. **Change Detection**
   - Reads existing `vcsn_metadata.json` from Zarr store
   - Compares current max_date with source data max_date
   - Identifies new data requiring ingestion

2. **Metadata Update**
   - Updates max_date if new data is available
   - Saves updated metadata back to S3

3. **Incremental Write**
   - Connects to existing Zarr store (no overwrite)
   - Processes only files with data beyond current max_date
   - Writes new time slices to existing arrays
   - Uses same parallel processing with Coiled cluster

4. **Metadata Consolidation**
   - Re-consolidates Zarr metadata after updates

### Key Features

- **Parallel Processing**: Leverages Coiled for distributed writes (100 workers)
- **Cloud-Optimized**: Chunking strategy optimized for S3 access patterns
- **CF-Compliant**: Follows Climate and Forecast metadata conventions
- **Incremental Updates**: Supports efficient append operations without full rebuild
- **Metadata Tracking**: Maintains comprehensive metadata for data discovery

## Data Flow

```
Source: niwa-data-hub/vcsn-timeseries/*.csv.zip
           ↓
    [Extract & Transform]
           ↓
    Coiled Cluster (100 workers)
           ↓
    [Parallel Write to Zarr]
           ↓
Destination: niwa-data-platform/data/vcsn_v2.zarr
```

## Infrastructure Deployment

1. Set up Terraform remote state (one-time):
```bash
cd infra/1-terraform-init
export ENVIRONMENT=dev
export TF_VAR_environment=${ENVIRONMENT}
terraform init
terraform plan -out=plan.tfplan
terraform apply plan.tfplan
```

2. Deploy terraform scripts:
   Initialize Terraform with S3 backend:
   ```bash
   cd infra/2-vcsn-zarr
   export AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
   terraform init -backend-config="bucket=${MAIN_PROJECT}-${ENVIRONMENT}-${AWS_ACCOUNT_ID}-terraform-state" -backend-config="key=${PROJECT_CODE}/${PROJECT_NAME}/${ENVIRONMENT}.tfstate"
   ```

   Review the plan:
   ```bash
   terraform plan -out=plan.tfplan -var="environment=${ENVIRONMENT}"
   ```

   Apply the changes with SSH-key:
   ```bash
   terraform apply -var-file="terraform.tfvars"
   ```