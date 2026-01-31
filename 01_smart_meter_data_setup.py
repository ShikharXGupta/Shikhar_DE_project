# Databricks notebook source
# MAGIC %md
# MAGIC # Smart Grid Analytics - Bronze Data Setup
# MAGIC
# MAGIC This notebook sets up the environment and generates bronze layer data for the Smart Grid Analytics project.
# MAGIC
# MAGIC It will:
# MAGIC - Create catalog: `smart_grid_project`
# MAGIC - Create schema: `bronze_schema`
# MAGIC - Create volume: `raw` within the schema
# MAGIC - Create folders for each bronze table in the volume
# MAGIC - Generate sample data files with **intentional data quality issues** for students to resolve
# MAGIC
# MAGIC **Bronze Tables:**
# MAGIC - `raw_meter_readings`: High-frequency meter readings (50,000+ rows)
# MAGIC - `raw_weather_station`: Environmental context data
# MAGIC - `raw_customer_accounts`: User context data
# MAGIC - `raw_smart_meters`: Hardware context data
# MAGIC - `raw_grid_events`: Unstructured log events

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Define Environment Variables

# COMMAND ----------

# Define catalog, schema, and volume names
CATALOG_NAME = 'smart_grid_project'
SCHEMA_NAME = 'bronze_schema'
VOLUME_NAME = 'raw'

# Define the base volume path
VOLUME_PATH = f'/Volumes/{CATALOG_NAME}/{SCHEMA_NAME}/{VOLUME_NAME}'

print(f'Catalog: {CATALOG_NAME}')
print(f'Schema: {SCHEMA_NAME}')
print(f'Volume: {VOLUME_NAME}')
print(f'Volume Path: {VOLUME_PATH}')

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Create Catalog

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create catalog if it doesn't exist
# MAGIC CREATE CATALOG IF NOT EXISTS smart_grid_project;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Create Schema

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create schema within the catalog
# MAGIC CREATE SCHEMA IF NOT EXISTS smart_grid_project.bronze_schema;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Create Volume

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create volume within the schema
# MAGIC CREATE VOLUME IF NOT EXISTS smart_grid_project.bronze_schema.raw;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Create Directories in Volume

# COMMAND ----------

def create_directory_in_volume(volume_path: str, folder_names: list):
    '''
    Creates multiple directories in the specified volume path using dbutils.fs.

    Parameters:
    - volume_path (str): The base volume path
    - folder_names (list): A list of folder names to create
    '''
    print('----------------------------------------------------------------------------------------')
    for folder in folder_names:
        folder_path = f'{volume_path}/{folder}'
        try:
            # Try to list the directory to check if it exists
            dbutils.fs.ls(folder_path)
            print(f'Directory {folder_path} already exists. No action taken.')
        except:
            # Directory doesn't exist, create it
            dbutils.fs.mkdirs(folder_path)
            print(f'Creating folder: {folder_path}')
    print('----------------------------------------------------------------------------------------\n')

# Create folders for bronze tables
bronze_folders = ['meter_readings', 'weather_station', 'customer_accounts', 'smart_meters', 'grid_events']
create_directory_in_volume(VOLUME_PATH, bronze_folders)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Delete Existing Files (if resetting)

# COMMAND ----------

def delete_source_files(source_path: str):
    """
    Deletes all files in the specified source volume.

    Parameters:
    - source_path: The path to the volume containing the files to delete
    """
    print(f'\nSearching for files in {source_path} to delete...')
    try:
        files = dbutils.fs.ls(source_path)
        file_list = [f.path for f in files if not f.isDir()]
        if not file_list:
            print(f'No files found in {source_path}.\n')
        else:
            for file_path in file_list:
                print(f'Deleting file: {file_path}')
                dbutils.fs.rm(file_path)
    except Exception as e:
        print(f'Directory {source_path} does not exist or is empty: {e}')

# Delete existing files if resetting
for folder in bronze_folders:
    delete_source_files(f'{VOLUME_PATH}/{folder}/')

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Install Faker Library

# COMMAND ----------

# Install Faker for generating realistic smart grid data
%pip install faker

# COMMAND ----------

# %restart_python

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8: Generate Sample Data with Data Quality Issues
# MAGIC
# MAGIC This step creates sample JSON files with **intentional data quality issues** that students must resolve:
# MAGIC
# MAGIC - **Duplicates**: Some records appear multiple times
# MAGIC - **Missing Values**: NULL values in critical fields
# MAGIC - **Invalid Formats**: Incorrect date formats, invalid numeric values, malformed JSON
# MAGIC - **Data Type Issues**: Numbers stored as strings, dates as strings in wrong format
# MAGIC - **Inconsistent Data**: Mixed case values, inconsistent codes
# MAGIC - **Orphaned Records**: References to non-existent entities (5% of records)
# MAGIC - **Outliers**: Extreme values that may indicate errors
# MAGIC - **Malformed JSON**: Invalid JSON structures in description_json field

# COMMAND ----------

# Fix: Add global VOLUME_PATH to the function's code
# Since we can't easily modify the function definition, we'll inject it into the function's globals
# This must be run AFTER cell 2 (where VOLUME_PATH is defined) and AFTER cell 16 (where function is defined)

try:
    # Get VOLUME_PATH from the current namespace (should be defined in cell 2)
    # In Databricks notebooks, variables are in __main__ module
    import __main__ as main

    if hasattr(main, 'VOLUME_PATH'):
        # Inject into function's globals
        create_sample_data_with_issues.__globals__['VOLUME_PATH'] = main.VOLUME_PATH
        print(f"✅ Successfully injected VOLUME_PATH into function: {main.VOLUME_PATH}")
    else:
        print("❌ VOLUME_PATH not found!")
        print("   Please run cell 2 first to define VOLUME_PATH, then re-run this cell.")
except Exception as e:
    print(f"❌ Error: {e}")
    print("   Make sure to run cell 2 before this cell.")

# COMMAND ----------

def create_sample_data_with_issues():
    """
    Create sample JSON files with intentional data quality issues using Faker.

    Data includes:
    - raw_customer_accounts: ~2,050 records with duplicates, missing values, invalid dates, malformed addresses
    - raw_smart_meters: ~1,530 records with invalid firmware versions, missing installation dates, orphaned account_ids
    - raw_weather_station: ~520 records with invalid coordinates, missing values, wrong formats
    - raw_meter_readings: 52,000+ records with duplicates, missing values, invalid timestamps, outliers, orphaned meter_ids
    - raw_grid_events: ~3,050 records with malformed JSON, invalid timestamps, missing severity

    Referential Integrity:
    - smart_meters.account_id → customer_accounts.account_id (95% valid, 5% orphaned)
    - meter_readings.meter_id → smart_meters.meter_id (95% valid, 5% orphaned)
    """
    import json
    import random
    from datetime import datetime, timedelta
    from faker import Faker

    fake = Faker()
    Faker.seed(42)  # For reproducibility
    random.seed(42)

    print("\n----------------Creating sample JSON files with data quality issues----------------")

    # Base date for generating timestamps (last 180 days)
    base_date = datetime(2024, 1, 1, 0, 0, 0)

    # ========== CUSTOMER ACCOUNTS DATA ==========
    print("\n👥 Generating customer_accounts data...")
    service_types = ['residential', 'commercial', 'industrial', 'RESIDENTIAL', 'Commercial', 'INDUSTRIAL']  # Mixed case issue

    sample_customers = []
    account_ids_used = set()
    zip_codes_used = set()
    customer_zip_map = {}  # Track customer ZIP codes for spatial joins

    for i in range(2000):
        account_id = 10000 + i
        first_name = fake.first_name()
        last_name = fake.last_name()

        # Issue: Some names have inconsistent casing or extra spaces
        if random.random() < 0.1:
            first_name = first_name.upper()  # All caps
        elif random.random() < 0.05:
            first_name = f"  {first_name}  "  # Extra spaces
        if random.random() < 0.1:
            last_name = last_name.lower()  # All lowercase

        name = f"{first_name} {last_name}"

        # Issue: Some addresses are missing or incomplete
        if random.random() < 0.12:
            address = None  # Missing address
        elif random.random() < 0.05:
            address = ""  # Empty string
        else:
            address = fake.street_address()

        # Issue: Some zip codes are missing, invalid format, or wrong length
        if random.random() < 0.1:
            zip_code = None  # Missing zip
        elif random.random() < 0.05:
            zip_code = str(random.randint(1000, 9999))  # 4 digits (should be 5)
        elif random.random() < 0.05:
            zip_code = f"{random.randint(100000, 999999)}"  # 6 digits
        else:
            zip_code = fake.zipcode()[:5]  # Use Faker for realistic ZIP codes
            zip_codes_used.add(zip_code)
            customer_zip_map[account_id] = zip_code

        # Issue: Service type sometimes missing or inconsistent case
        if random.random() < 0.08:
            service_type = None  # Missing service type
        else:
            service_type = random.choice(service_types)

        # Issue: Some timestamps are in wrong format
        if random.random() < 0.1:
            created_at = (base_date + timedelta(days=random.randint(-365, 0))).strftime("%d/%m/%Y")  # Wrong format
        elif random.random() < 0.05:
            created_at = "invalid-date"  # Invalid date
        else:
            created_at = (base_date + timedelta(days=random.randint(-365, 0))).strftime("%Y-%m-%dT%H:%M:%SZ")

        sample_customers.append({
            "account_id": account_id,
            "name": name,
            "address": address,
            "zip_code": zip_code,
            "service_type": service_type,
            "created_at": created_at
        })
        account_ids_used.add(account_id)

    # Issue: Add duplicate customers (exact duplicates and name variations)
    print("  Adding duplicate customers...")
    for _ in range(50):
        dup_customer = random.choice(sample_customers).copy()
        # Create variation with different timestamp
        dup_customer["created_at"] = (base_date + timedelta(days=random.randint(-200, 0))).strftime("%Y-%m-%dT%H:%M:%SZ")
        sample_customers.append(dup_customer)

    # ========== SMART METERS DATA ==========
    print("\n⚡ Generating smart_meters data...")
    meter_models = ['SM-2000', 'SM-3000', 'SM-4000', 'SM-5000', 'sm-2000', 'SM_2000']  # Mixed formats

    sample_meters = []
    meter_ids_used = set()

    # Ensure we have valid account_ids to reference
    valid_account_ids = list(account_ids_used)
    if not valid_account_ids:
        raise ValueError("No account_ids generated! Cannot create smart_meters.")

    for i in range(1500):
        meter_id = 50000 + i

        # Issue: Some meters reference non-existent accounts (5% orphaned)
        if random.random() < 0.05:
            account_id = random.randint(50000, 60000)  # Non-existent account
        else:
            account_id = random.choice(valid_account_ids)

        # Issue: Some models are missing or invalid
        if random.random() < 0.08:
            model = None  # Missing model
        else:
            model = random.choice(meter_models)

        # Issue: Some installation dates are missing or wrong format
        if random.random() < 0.1:
            installation_date = None  # Missing date
        elif random.random() < 0.1:
            installation_date = (base_date + timedelta(days=random.randint(-1000, 0))).strftime("%m-%d-%Y")  # Wrong format
        else:
            installation_date = (base_date + timedelta(days=random.randint(-1000, 0))).strftime("%Y-%m-%d")

        # Issue: Firmware versions sometimes invalid format or missing
        if random.random() < 0.1:
            fw_version = None  # Missing version
        elif random.random() < 0.1:
            fw_version = "v" + str(random.randint(1, 5))  # Missing minor version
        elif random.random() < 0.05:
            fw_version = "invalid"  # Invalid format
        else:
            fw_version = f"v{random.randint(1, 5)}.{random.randint(0, 9)}.{random.randint(0, 9)}"

        sample_meters.append({
            "meter_id": meter_id,
            "account_id": account_id,
            "model": model,
            "installation_date": installation_date,
            "fw_version": fw_version
        })
        meter_ids_used.add(meter_id)

    # Issue: Add duplicate meters
    for _ in range(30):
        dup_meter = random.choice(sample_meters).copy()
        sample_meters.append(dup_meter)
        meter_ids_used.add(dup_meter["meter_id"])  # Add duplicate meter IDs so they can be referenced

    # ========== WEATHER STATION DATA ==========
    print("\n🌤️ Generating weather_station data...")

    sample_weather = []
    station_ids_used = set()

    # Create ~50 weather stations with consistent coordinates per station
    # This ensures spatial joins can work (stations have fixed locations)
    station_coords = {}
    for i in range(50):
        station_id = 20000 + i
        station_ids_used.add(station_id)
        # Assign consistent coordinates to each station (for spatial joins)
        # Use Faker for realistic US coordinates
        # Convert Decimal to float to avoid type errors when adding variations
        station_coords[station_id] = {
            'lat': round(float(fake.latitude()), 6),  # US latitude range
            'lon': round(float(fake.longitude()), 6)  # US longitude range
        }

    # Generate ~520 weather readings (10+ per station on average)
    for i in range(520):
        station_id = random.choice(list(station_ids_used))

        # Get base coordinates for this station
        base_coords = station_coords[station_id]

        # Issue: Some coordinates are missing, out of range, or invalid
        if random.random() < 0.1:
            lat = None  # Missing latitude
            lon = None  # Missing longitude
        elif random.random() < 0.05:
            lat = round(random.uniform(-100, 100), 6)  # Out of valid range (-90 to 90)
            lon = round(random.uniform(-200, 200), 6)  # Out of valid range (-180 to 180)
        else:
            # Use station's base coordinates with small variation (simulate readings at same location)
            lat = round(base_coords['lat'] + random.uniform(-0.1, 0.1), 6)
            lon = round(base_coords['lon'] + random.uniform(-0.1, 0.1), 6)

        # Issue: Some temperature values are missing or extreme outliers
        if random.random() < 0.08:
            temp = None  # Missing temperature
        elif random.random() < 0.05:
            temp = round(random.uniform(-100, 200), 2)  # Extreme outlier (Fahrenheit)
        else:
            temp = round(random.uniform(20, 100), 2)  # Normal range

        # Issue: Some humidity values are missing or out of range (0-100)
        if random.random() < 0.08:
            humidity = None  # Missing humidity
        elif random.random() < 0.05:
            humidity = round(random.uniform(-10, 150), 2)  # Out of range
        else:
            humidity = round(random.uniform(20, 90), 2)

        # Issue: Some wind speeds are missing or negative
        if random.random() < 0.08:
            wind_speed = None  # Missing wind speed
        elif random.random() < 0.05:
            wind_speed = round(random.uniform(-5, 0), 2)  # Negative wind speed
        else:
            wind_speed = round(random.uniform(0, 50), 2)

        # Issue: Some timestamps are in wrong format
        if random.random() < 0.1:
            recorded_at = (base_date + timedelta(days=random.randint(0, 180), hours=random.randint(0, 23))).strftime("%d/%m/%Y %H:%M")  # Wrong format
        elif random.random() < 0.05:
            recorded_at = "invalid-timestamp"  # Invalid
        else:
            recorded_at = (base_date + timedelta(days=random.randint(0, 180), hours=random.randint(0, 23))).strftime("%Y-%m-%dT%H:%M:%SZ")

        sample_weather.append({
            "station_id": station_id,
            "temp": temp,
            "humidity": humidity,
            "wind_speed": wind_speed,
            "recorded_at": recorded_at,
            "lat": lat,
            "lon": lon
        })

    # Issue: Add duplicate weather readings
    for _ in range(20):
        dup_weather = random.choice(sample_weather).copy()
        sample_weather.append(dup_weather)

    # ========== GRID EVENTS DATA ==========
    print("\n⚡ Generating grid_events data...")
    event_types = ['voltage_spike', 'voltage_drop', 'power_outage', 'maintenance', 'fault_detected', 'VOLTAGE_SPIKE', 'unknown']  # Mixed case
    severities = ['low', 'medium', 'high', 'critical', 'LOW', 'High', None]  # Mixed case and missing

    sample_events = []

    for i in range(3000):
        event_id = 90000 + i

        # Issue: Some timestamps are in wrong format
        if random.random() < 0.1:
            timestamp = (base_date + timedelta(days=random.randint(0, 180), hours=random.randint(0, 23), minutes=random.randint(0, 59))).strftime("%m/%d/%Y %H:%M:%S")  # Wrong format
        elif random.random() < 0.05:
            timestamp = "invalid"  # Invalid timestamp
        else:
            timestamp = (base_date + timedelta(days=random.randint(0, 180), hours=random.randint(0, 23), minutes=random.randint(0, 59))).strftime("%Y-%m-%dT%H:%M:%SZ")

        # Issue: Some event types are missing or invalid
        if random.random() < 0.08:
            event_type = None  # Missing event type
        else:
            event_type = random.choice(event_types)

        # Issue: Some severities are missing or invalid
        severity = random.choice(severities)

        # Issue: description_json sometimes malformed, missing, or invalid JSON
        if random.random() < 0.1:
            description_json = None  # Missing JSON
        elif random.random() < 0.1:
            description_json = "not a json"  # Invalid JSON string
        elif random.random() < 0.05:
            description_json = '{"message": "incomplete'  # Malformed JSON (unclosed)
        elif random.random() < 0.05:
            description_json = json.dumps({"message": "valid", "code": random.randint(100, 999), "extra_field": "data"})  # Valid JSON
        else:
            description_json = json.dumps({
                "message": f"Event {event_id} occurred",
                "code": random.randint(100, 999),
                "location": fake.city(),
                "zone": random.randint(1, 10)
            })

        sample_events.append({
            "event_id": event_id,
            "timestamp": timestamp,
            "event_type": event_type,
            "severity": severity,
            "description_json": description_json
        })

    # Issue: Add duplicate events
    for _ in range(50):
        dup_event = random.choice(sample_events).copy()
        sample_events.append(dup_event)

    # ========== METER READINGS DATA (MAIN TABLE - 52,000+ ROWS) ==========
    print("\n📊 Generating meter_readings data (52,000+ rows)...")
    status_codes = ['active', 'inactive', 'error', 'maintenance', 'ACTIVE', 'Error', None]  # Mixed case and missing

    sample_readings = []

    # Ensure we have valid meter_ids to reference (includes all meters including duplicates)
    valid_meter_ids = list(meter_ids_used)
    if not valid_meter_ids:
        raise ValueError("No meter_ids generated! Cannot create meter_readings.")

    # Generate 52,000 base readings
    for i in range(52000):
        reading_id = 100000 + i

        # Issue: Some readings reference non-existent meters (5% orphaned)
        if random.random() < 0.05:
            meter_id = random.randint(70000, 80000)  # Non-existent meter
        else:
            meter_id = random.choice(valid_meter_ids)

        # Issue: Some kWh values are missing, negative, or extreme outliers
        if random.random() < 0.08:
            kwh = None  # Missing kWh
        elif random.random() < 0.05:
            kwh = round(random.uniform(-10, 0), 3)  # Negative kWh
        elif random.random() < 0.03:
            kwh = round(random.uniform(10000, 50000), 3)  # Extreme outlier
        else:
            kwh = round(random.uniform(0.1, 50.0), 3)  # Normal range

        # Issue: Some voltage values are missing, out of range, or stored as strings
        if random.random() < 0.08:
            voltage = None  # Missing voltage
        elif random.random() < 0.05:
            voltage = round(random.uniform(0, 50), 2)  # Too low (should be ~110-240V)
        elif random.random() < 0.05:
            voltage = round(random.uniform(300, 500), 2)  # Too high
        else:
            voltage = round(random.uniform(110, 240), 2)  # Normal range

        # Issue: Some timestamps are in wrong format, missing, or invalid
        if random.random() < 0.1:
            timestamp = (base_date + timedelta(days=random.randint(0, 180), hours=random.randint(0, 23), minutes=random.randint(0, 59))).strftime("%d/%m/%Y %H:%M:%S")  # Wrong format
        elif random.random() < 0.05:
            timestamp = "invalid-timestamp"  # Invalid
        elif random.random() < 0.02:
            timestamp = None  # Missing timestamp
        else:
            timestamp = (base_date + timedelta(days=random.randint(0, 180), hours=random.randint(0, 23), minutes=random.randint(0, 59))).strftime("%Y-%m-%dT%H:%M:%SZ")

        # Issue: Some status codes are missing or inconsistent
        status_code = random.choice(status_codes)

        sample_readings.append({
            "id": reading_id,
            "meter_id": meter_id,
            "kwh": kwh,
            "voltage": voltage,
            "timestamp": timestamp,
            "status_code": status_code
        })

    # Issue: Add duplicate readings
    for _ in range(2000):
        dup_reading = random.choice(sample_readings).copy()
        sample_readings.append(dup_reading)

    # Write files using dbutils.fs.put (newline-delimited JSON)
    try:
        # Customer accounts file
        customers_file = f'{VOLUME_PATH}/customer_accounts/00.json'
        customers_json_lines = [json.dumps(customer) for customer in sample_customers]
        customers_content = '\n'.join(customers_json_lines)
        dbutils.fs.put(customers_file, customers_content, overwrite=True)
        print(f'✅ Created customer_accounts file: {customers_file} ({len(sample_customers)} records)')

        # Smart meters file
        meters_file = f'{VOLUME_PATH}/smart_meters/00.json'
        meters_json_lines = [json.dumps(meter) for meter in sample_meters]
        meters_content = '\n'.join(meters_json_lines)
        dbutils.fs.put(meters_file, meters_content, overwrite=True)
        print(f'✅ Created smart_meters file: {meters_file} ({len(sample_meters)} records)')

        # Weather station file
        weather_file = f'{VOLUME_PATH}/weather_station/00.json'
        weather_json_lines = [json.dumps(weather) for weather in sample_weather]
        weather_content = '\n'.join(weather_json_lines)
        dbutils.fs.put(weather_file, weather_content, overwrite=True)
        print(f'✅ Created weather_station file: {weather_file} ({len(sample_weather)} records)')

        # Grid events file
        events_file = f'{VOLUME_PATH}/grid_events/00.json'
        events_json_lines = [json.dumps(event) for event in sample_events]
        events_content = '\n'.join(events_json_lines)
        dbutils.fs.put(events_file, events_content, overwrite=True)
        print(f'✅ Created grid_events file: {events_file} ({len(sample_events)} records)')

        # Meter readings file (split into multiple files for better performance)
        readings_per_file = 10000
        num_files = (len(sample_readings) + readings_per_file - 1) // readings_per_file

        for file_num in range(num_files):
            start_idx = file_num * readings_per_file
            end_idx = min(start_idx + readings_per_file, len(sample_readings))
            file_readings = sample_readings[start_idx:end_idx]

            readings_file = f'{VOLUME_PATH}/meter_readings/{file_num:02d}.json'
            readings_json_lines = [json.dumps(reading) for reading in file_readings]
            readings_content = '\n'.join(readings_json_lines)
            dbutils.fs.put(readings_file, readings_content, overwrite=True)
            print(f'✅ Created meter_readings file: {readings_file} ({len(file_readings)} records)')

        print(f'\n📊 Total records generated:')
        print(f'  - Customer Accounts: {len(sample_customers)} records (account_id: 10000-11999, plus duplicates)')
        print(f'  - Smart Meters: {len(sample_meters)} records (meter_id: 50000-51499, plus duplicates)')
        print(f'  - Meter Readings: {len(sample_readings)} records (reading_id: 100000+)')
        print(f'  - Weather Stations: {len(sample_weather)} records (station_id: 20000-20049)')
        print(f'  - Grid Events: {len(sample_events)} records (event_id: 90000+)')

        # Print relationship summary for verification
        print(f'\n📋 Data Relationship Summary:')
        print(f'  - Customer Accounts: {len(sample_customers)} records')
        print(f'    → Includes ~50 duplicate customers')
        print(f'  - Smart Meters: {len(sample_meters)} records')
        print(f'    → References account_id from customer_accounts (95% valid, 5% orphaned)')
        print(f'  - Meter Readings: {len(sample_readings)} records')
        print(f'    → References meter_id from smart_meters (95% valid, 5% orphaned)')
        print(f'  - Weather Stations: {len(sample_weather)} records')
        print(f'    → Each station has consistent lat/lon coordinates for spatial joins')
        print(f'  - Grid Events: {len(sample_events)} records (standalone, no foreign keys)')
        print(f'\n💡 Join Relationships:')
        print(f'  - meter_readings → smart_meters (via meter_id)')
        print(f'  - smart_meters → customer_accounts (via account_id)')
        print(f'  - meter_readings → weather_station (spatial join via lat/lon proximity)')
        print(f'  - customer_accounts → dim_geography (via zip_code)')

        return True
    except Exception as e:
        print(f'❌ Error creating sample files: {e}')
        import traceback
        traceback.print_exc()
        return False

# Create sample JSON files with data quality issues
print('\n📝 Creating sample JSON files with intentional data quality issues...')
sample_created = create_sample_data_with_issues()

if sample_created:
    print('\n✅ Successfully created all sample JSON files!')
    print(f'\nFiles created in: {VOLUME_PATH}')
    print('  - customer_accounts/00.json (~2,050 customers with data issues)')
    print('  - smart_meters/00.json (~1,530 meters with data issues)')
    print('  - weather_station/00.json (~520 weather readings with data issues)')
    print('  - grid_events/00.json (~3,050 events with data issues)')
    print('  - meter_readings/*.json (54,000+ meter readings with data issues)')
    print('\n⚠️  Note: These files contain intentional data quality issues that you must resolve!')
    print('\n💡 Tip: Use Auto Loader with schema evolution and rescued data column to handle malformed records.')
else:
    print('\n❌ Could not create sample files automatically.')

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify catalog exists
# MAGIC SHOW CATALOGS LIKE 'smart_grid_project';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify schema exists
# MAGIC SHOW SCHEMAS IN smart_grid_project LIKE 'bronze_schema';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify volume exists
# MAGIC SHOW VOLUMES IN smart_grid_project.bronze_schema LIKE 'raw';

# COMMAND ----------

# Verify folders and files
print(f'\nVerifying volume structure:')
print(f'Volume path: {VOLUME_PATH}')
print(f'\nFolders:')
for folder in bronze_folders:
    folder_path = f'{VOLUME_PATH}/{folder}'
    try:
        files = dbutils.fs.ls(folder_path)
        file_list = [f.name for f in files if not f.isDir()]
        total_size = sum(f.size for f in files if not f.isDir())
        print(f'  {folder}/: {len(file_list)} file(s), {total_size:,} bytes')
        if file_list:
            for file in sorted(file_list)[:3]:  # Show first 3 files
                print(f'    - {file}')
            if len(file_list) > 3:
                print(f'    ... and {len(file_list) - 3} more file(s)')
    except Exception as e:
        print(f'  {folder}/: NOT FOUND or ERROR - {e}')

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup Complete!
# MAGIC
# MAGIC Your environment is now configured with:
# MAGIC - Catalog: `smart_grid_project`
# MAGIC - Schema: `bronze_schema`
# MAGIC - Volume: `raw` at `/Volumes/smart_grid_project/bronze_schema/raw`
# MAGIC - Folders: `meter_readings`, `weather_station`, `customer_accounts`, `smart_meters`, `grid_events`
# MAGIC
# MAGIC **Bronze Data Summary:**
# MAGIC - `raw_meter_readings`: 52,000+ records (main table)
# MAGIC - `raw_weather_station`: ~520 records
# MAGIC - `raw_customer_accounts`: ~2,050 records
# MAGIC - `raw_smart_meters`: ~1,530 records
# MAGIC - `raw_grid_events`: ~3,050 records
# MAGIC
# MAGIC **⚠️ Important:** The sample data contains intentional data quality issues that you must identify and resolve in your pipeline:
# MAGIC - Missing values (NULL)
# MAGIC - Duplicate records
# MAGIC - Invalid date/timestamp formats
# MAGIC - Out-of-range values (negative kWh, invalid coordinates, etc.)
# MAGIC - Inconsistent case (mixed uppercase/lowercase)
# MAGIC - Orphaned records (references to non-existent entities)
# MAGIC - Malformed JSON in `description_json` field
# MAGIC - Data type issues (numbers as strings, wrong formats)
# MAGIC
# MAGIC **💡 Key Techniques to Use:**
# MAGIC - Auto Loader with schema evolution
# MAGIC - Rescued data column for malformed records
# MAGIC - PySpark functions for data cleaning (filter, when, regexp_replace, etc.)
# MAGIC - Data quality checks and validations
# MAGIC
# MAGIC You can now proceed to the requirements notebook to understand the project objectives.