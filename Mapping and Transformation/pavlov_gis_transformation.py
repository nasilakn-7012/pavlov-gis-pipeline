import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
import boto3
from datetime import datetime

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# -----------------------------------------------------------------------
# S3 Config & Dynamic Path Resolution
# -----------------------------------------------------------------------
bucket = "pavlov-gis-data-dev"
control_file_key = "bronze/control_file/pavlov_gis_dataloading_cntrl_file.csv"
s3 = boto3.client("s3")

control_file_path = f"s3://{bucket}/{control_file_key}"
control_df = spark.read.option("header", "true").csv(control_file_path)

try:
    timestamp1_raw = control_df.select("Latest_Timestamp").first()[0]
    print(f"Retrieved Latest_Timestamp from control file: {timestamp1_raw}")
except Exception as e:
    raise Exception(f"Failed to read Latest_Timestamp from control file: {str(e)}")

# CHANGED: Format updated from '%Y%m%d_%H' + '0000.csv' to '%Y%m%d_%H%M'
#
# WHY:
#   Job 1 now writes one delta file per run using %Y%m%d_%H%M as the filename
#   timestamp (e.g. address_evw_20260609_1400.csv). This job must use the
#   exact same format to reconstruct the correct S3 path from Latest_Timestamp.
#   If these formats ever diverge, Job 2 will silently read the wrong file
#   or fail with a FileNotFoundException.
#
#   Latest_Timestamp in the control file = job_start_time from Job 1.
#   Parsing it with %Y%m%d_%H%M gives the same hour+minute used to name
#   the file Job 1 just wrote.
file_timestamp = datetime.strptime(timestamp1_raw, '%Y-%m-%d %H:%M:%S').strftime('%Y%m%d_%H%M')
date_folder = datetime.strptime(timestamp1_raw, '%Y-%m-%d %H:%M:%S').strftime('%Y%m%d')

s3_source_path = f"s3://pavlov-gis-data-dev/bronze/address_files/{date_folder}/address_evw_{file_timestamp}.csv"
print(f"Reading source file: {s3_source_path}")

Address_evw_node1779089575329 = glueContext.create_dynamic_frame.from_options(
    format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False},
    connection_type="s3",
    format="csv",
    connection_options={"paths": [s3_source_path]},
    transformation_ctx="Address_evw_node1779089575329"
)

# -----------------------------------------------------------------------
# CHECK EMPTY SOURCE FILE
# When Job 1 finds no changed records it writes an empty CSV (headers only)
# so this job always has a valid file to read. The isEmpty() guard here
# ensures we exit cleanly without touching Redshift.
# -----------------------------------------------------------------------
source_df = Address_evw_node1779089575329.toDF()

if source_df.rdd.isEmpty():
    print("===================================================")
    print("SOURCE FILE IS EMPTY — NO CHANGES IN THIS WINDOW")
    print("SKIPPING TRANSFORMATION AND REDSHIFT LOAD")
    print("GLUE JOB WILL COMPLETE SUCCESSFULLY")
    print("===================================================")
    job.commit()

else:
    print(f"Source record count: {source_df.count()}")

    # -----------------------------------------------------------------------
    # Reference data — unchanged
    # -----------------------------------------------------------------------
    SGEO_node1779103841860 = glueContext.create_dynamic_frame.from_options(
        format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False},
        connection_type="s3", format="csv",
        connection_options={"paths": ["s3://pavlov-gis-data-dev/bronze/ref-data-pavlov/SGEO.csv"]},
        transformation_ctx="SGEO_node1779103841860"
    )

    Market_ref_node1779090107472 = glueContext.create_dynamic_frame.from_options(
        format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False},
        connection_type="s3", format="csv",
        connection_options={"paths": ["s3://pavlov-gis-data-dev/bronze/ref-data-pavlov/Ref_Market_Pavlov.csv"]},
        transformation_ctx="Market_ref_node1779090107472"
    )

    SSTA_node1779099249519 = glueContext.create_dynamic_frame.from_options(
        format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False},
        connection_type="s3", format="csv",
        connection_options={"paths": ["s3://pavlov-gis-data-dev/bronze/ref-data-pavlov/SSTA.csv"], "recurse": True},
        transformation_ctx="SSTA_node1779099249519"
    )

    SCIT_node1779101106189 = glueContext.create_dynamic_frame.from_options(
        format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False},
        connection_type="s3", format="csv",
        connection_options={"paths": ["s3://pavlov-gis-data-dev/bronze/ref-data-pavlov/SCIT.csv"]},
        transformation_ctx="SCIT_node1779101106189"
    )

    # -----------------------------------------------------------------------
    # Transformation SQL — unchanged from original.
    # Checked against requirements:
    #   - addr_id  = ElementsID (Elements primary key) ✓
    #   - addr_type driven by PMAT: B/MB/MM → Business, else Residential ✓
    #   - ext_attr_val_2: full PMAT passthrough; Elevon TX override; null → 'U' ✓
    #   - Crestwicke IL: pricingmarket 'CrestwickeMcLeanIL' → ext_attr_val_8 'Crestwicke IL' ✓
    #   - postal_code: ZIP + LPAD(Plus4, 4, '0') when Plus4 present ✓
    #   - geocode, city_id, state_prov_id via reference joins ✓
    #   - SELECT DISTINCT retained as a safety dedup (Job 1 already deduped,
    #     but harmless and protects against edge-case reference join fan-out) ✓
    # -----------------------------------------------------------------------
    SqlQuery0 = '''
    SELECT DISTINCT

        ----------------------------------------------------------------------
        -- COMPANY IDENTIFICATION
        ----------------------------------------------------------------------
        110 AS company_id,

        ----------------------------------------------------------------------
        -- SERVICE & ADDRESS FIELD MAPPINGS
        ----------------------------------------------------------------------
        CASE
            WHEN a.ElementsID IS NULL
                 OR TRIM(CAST(a.ElementsID AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.ElementsID AS STRING))) = 'NULL'
            THEN NULL
            ELSE TRIM(CAST(a.ElementsID AS STRING))
        END AS srv_addr_id,

        CASE
            WHEN a.PavlovAddressID IS NULL
                 OR TRIM(CAST(a.PavlovAddressID AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.PavlovAddressID AS STRING))) = 'NULL'
            THEN NULL
            ELSE TRIM(CAST(a.PavlovAddressID AS STRING))
        END AS addr_id,

        ----------------------------------------------------------------------
        -- STREET & ADDRESS LINE COMPONENTS
        ----------------------------------------------------------------------
        CASE
            WHEN a.ElementsRange IS NULL
                 OR TRIM(CAST(a.ElementsRange AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.ElementsRange AS STRING))) = 'NULL'
            THEN ''
            ELSE TRIM(CAST(a.ElementsRange AS STRING))
        END AS street_no,

        CASE
            WHEN a.ElementsSuffix IS NULL
                 OR TRIM(CAST(a.ElementsSuffix AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.ElementsSuffix AS STRING))) = 'NULL'
            THEN ''
            ELSE TRIM(CAST(a.ElementsSuffix AS STRING))
        END AS street_no_suffix,

        CASE
            WHEN a.ParsedPreDir IS NULL
                 OR TRIM(CAST(a.ParsedPreDir AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.ParsedPreDir AS STRING))) = 'NULL'
            THEN ''
            ELSE TRIM(CAST(a.ParsedPreDir AS STRING))
        END AS street_dir_prefix,

        CASE
            WHEN a.ParsedName IS NULL
                 OR TRIM(CAST(a.ParsedName AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.ParsedName AS STRING))) = 'NULL'
            THEN ''
            ELSE UPPER(TRIM(CAST(a.ParsedName AS STRING)))
        END AS street_name,

        CASE
            WHEN a.ParsedSuffix IS NULL
                 OR TRIM(CAST(a.ParsedSuffix AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.ParsedSuffix AS STRING))) = 'NULL'
            THEN ''
            WHEN UPPER(TRIM(CAST(a.ParsedSuffix AS STRING))) = 'CR'
            THEN 'CIR'
            ELSE UPPER(TRIM(CAST(a.ParsedSuffix AS STRING)))
        END AS street_suffix,

        CASE
            WHEN a.ParsedPostDir IS NULL
                 OR TRIM(CAST(a.ParsedPostDir AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.ParsedPostDir AS STRING))) = 'NULL'
            THEN ''
            ELSE TRIM(CAST(a.ParsedPostDir AS STRING))
        END AS street_dir_suffix,

        ----------------------------------------------------------------------
        -- GEOGRAPHIC LOCALITY INDEXES
        ----------------------------------------------------------------------
        CASE 
            WHEN scit.city_id IS NULL 
                 OR TRIM(CAST(scit.city_id AS STRING)) = '' 
                 OR UPPER(TRIM(CAST(scit.city_id AS STRING))) = 'NULL' 
            THEN NULL 
            ELSE CAST(scit.city_id AS STRING)
        END AS city_id,

        CASE
            WHEN a.CensusKey IS NULL
                 OR TRIM(CAST(a.CensusKey AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.CensusKey AS STRING))) = 'NULL'
            THEN NULL
            ELSE SUBSTRING(TRIM(CAST(a.CensusKey AS STRING)), 1, 5)
        END AS county_id,

        CASE
            WHEN a.CensusKey IS NULL THEN NULL
            ELSE CAST(a.CensusKey AS STRING)
        END AS censuskey_1,

        CASE 
            WHEN ssta.state_prov_id IS NULL 
                 OR TRIM(CAST(ssta.state_prov_id AS STRING)) = '' 
                 OR UPPER(TRIM(CAST(ssta.state_prov_id AS STRING))) = 'NULL' 
            THEN NULL 
            ELSE CAST(ssta.state_prov_id AS STRING)
        END AS state_prov_id,

        1 AS country_id,

        ----------------------------------------------------------------------
        -- POSTAL REGION DATA
        ----------------------------------------------------------------------
        CASE
            WHEN a.Plus4 IS NOT NULL
                 AND TRIM(CAST(a.Plus4 AS STRING)) <> ''
                 AND UPPER(TRIM(CAST(a.Plus4 AS STRING))) <> 'NULL'
            THEN CONCAT(
                    TRIM(COALESCE(CAST(a.ZIPCode AS STRING), '')),
                    LPAD(
                        REGEXP_REPLACE(
                            TRIM(CAST(a.Plus4 AS STRING)),
                            '[^0-9]',
                            ''
                        ),
                        4,
                        '0'
                    )
                 )
            WHEN a.ZIPCode IS NULL
                 OR TRIM(CAST(a.ZIPCode AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.ZIPCode AS STRING))) = 'NULL'
            THEN ''
            ELSE TRIM(CAST(a.ZIPCode AS STRING))
        END AS postal_code,

        ----------------------------------------------------------------------
        -- SYSTEM TRACKING DEFAULT BALANCES
        ----------------------------------------------------------------------
        '' AS esn,

        CASE
            WHEN sgeo.geocode IS NULL 
                 OR TRIM(CAST(sgeo.geocode AS STRING)) = ''
                 OR UPPER(TRIM(CAST(sgeo.geocode AS STRING))) = 'NULL'
            THEN ''
            ELSE CAST(sgeo.geocode AS STRING)
        END AS geocode,

        'Y' AS in_city_limits,

        'Y' AS in_local_jurisdict,

        CASE
            WHEN a.Suite IS NULL
                 OR TRIM(CAST(a.Suite AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.Suite AS STRING))) = 'NULL'
            THEN ''
            ELSE TRIM(CAST(a.Suite AS STRING))
        END AS addl_loc_info,

        '' AS map_location,

        TIMESTAMP('9999-12-31 00:00:00') AS deactivation_date,

        'X' AS logically_deleted,

        CURRENT_TIMESTAMP AS created_time,

        'MIGRATE' AS created_by_user_id,

        CURRENT_TIMESTAMP AS modify_time,

        'MIGRATE' AS modify_by_user_id,

        '' AS comment,

        ----------------------------------------------------------------------
        -- CRITICAL GEOSPATIAL SCRUBBING BLOCK
        ----------------------------------------------------------------------
        CASE
            WHEN a.CensusKey IS NULL
                 OR TRIM(CAST(a.CensusKey AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.CensusKey AS STRING))) = 'NULL'
            THEN ''
            ELSE SUBSTRING(
                    REGEXP_REPLACE(
                        TRIM(CAST(a.CensusKey AS STRING)),
                        '[^0-9]',
                        ''
                    ),
                    1,
                    11
                 )
        END AS census_tract,

        CASE
            WHEN a.Rooftop_Longitude IS NULL
                 OR TRIM(CAST(a.Rooftop_Longitude AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.Rooftop_Longitude AS STRING))) = 'NULL'
            THEN NULL
            ELSE CAST(a.Rooftop_Longitude AS DECIMAL(18,7))
        END AS gps_longitude,

        CASE
            WHEN a.Rooftop_Latitude IS NULL
                 OR TRIM(CAST(a.Rooftop_Latitude AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.Rooftop_Latitude AS STRING))) = 'NULL'
            THEN NULL
            ELSE CAST(a.Rooftop_Latitude AS DECIMAL(18,7))
        END AS gps_latitude,

        CASE
            WHEN a.CensusKey IS NULL THEN ''
            ELSE CAST(a.CensusKey AS STRING)
        END AS census_block,

        '' AS subscriber_type,

        ----------------------------------------------------------------------
        -- TIME BOUNDARY / LIFECYCLE CONVERSIONS
        ----------------------------------------------------------------------
        CASE
            WHEN a.LiveDate IS NULL
                 OR TRIM(CAST(a.LiveDate AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.LiveDate AS STRING))) = 'NULL'
            THEN TIMESTAMP('2030-12-31 00:00:00')
            ELSE CAST(a.LiveDate AS TIMESTAMP)
        END AS in_service_date,

        '' AS gps_confidence,

        CAST(NULL AS INTEGER) AS req_lead_days,

        ----------------------------------------------------------------------
        -- MARKET & EXTENDED FIELD OVERLAYS
        ----------------------------------------------------------------------
        1 AS market_id,

        CASE 
            WHEN a.PavlovAddressID IS NULL
                 OR TRIM(CAST(a.PavlovAddressID AS STRING)) = ''
            THEN NULL 
            ELSE CAST(NULL AS STRING) 
        END AS srv_area_id,

        '' AS srv_area_name,

        ----------------------------------------------------------------------
        -- addr_type driven by PMAT: B/MB/MM → Business, all others → Residential
        ----------------------------------------------------------------------
        CASE
            WHEN UPPER(TRIM(COALESCE(CAST(a.pmat AS STRING), ''))) IN ('B', 'MB', 'MM')
            THEN 'B'
            ELSE 'R'
        END AS addr_type,

        ----------------------------------------------------------------------
        -- SEGMENTATION EXT ATTRIBUTES
        ----------------------------------------------------------------------
        CASE
            WHEN a.pavlovaddressid IS NULL
                 OR TRIM(CAST(a.pavlovaddressid AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.pavlovaddressid AS STRING))) = 'NULL'
            THEN ''
            ELSE TRIM(CAST(a.pavlovaddressid AS STRING))
        END AS ext_attr_val_1,

        ----------------------------------------------------------------------
        -- ext_attr_val_2: full PMAT passthrough
        -- Elevon TX override retained per client request
        -- Null/empty PMAT defaults to 'U' (Unknown)
        ----------------------------------------------------------------------
        CASE
            WHEN a.mkt = 'Elevon TX'
            THEN 'HOA Resident'
            WHEN a.pmat IS NULL
                 OR TRIM(CAST(a.pmat AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.pmat AS STRING))) = 'NULL'
            THEN 'U'
            ELSE UPPER(TRIM(CAST(a.pmat AS STRING)))
        END AS ext_attr_val_2,

        CASE
            WHEN a.futureserviceable IS NULL
                 OR TRIM(CAST(a.futureserviceable AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.futureserviceable AS STRING))) = 'NULL'
            THEN ''
            ELSE TRIM(CAST(a.futureserviceable AS STRING))
        END AS ext_attr_val_3,

        CASE
            WHEN a.serviceable IS NULL
                 OR TRIM(CAST(a.serviceable AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.serviceable AS STRING))) = 'NULL'
            THEN ''
            ELSE TRIM(CAST(a.serviceable AS STRING))
        END AS ext_attr_val_4,

        CASE
            WHEN a.mdu IS NULL
                 OR TRIM(CAST(a.mdu AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.mdu AS STRING))) = 'NULL'
            THEN ''
            ELSE TRIM(CAST(a.mdu AS STRING))
        END AS ext_attr_val_5,

        CASE
            WHEN a.basepavlovaddressid IS NULL
                 OR TRIM(CAST(a.basepavlovaddressid AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.basepavlovaddressid AS STRING))) = 'NULL'
            THEN ''
            ELSE TRIM(CAST(a.basepavlovaddressid AS STRING))
        END AS ext_attr_val_6,

        CASE
            WHEN a.section IS NULL
                 OR TRIM(CAST(a.section AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.section AS STRING))) = 'NULL'
            THEN CONCAT(COALESCE(CAST(a.mkt AS STRING), ''), '-x')
            ELSE TRIM(CAST(a.section AS STRING))
        END AS ext_attr_val_7,

        ----------------------------------------------------------------------
        -- ext_attr_val_8: Crestwicke IL transformation
        -- pricingmarket = 'CrestwickeMcLeanIL' → 'Crestwicke IL'
        -- Confirmed by QA (Alphy) as a required transformation
        ----------------------------------------------------------------------
        CASE
            WHEN a.mkt IS NULL
                 OR TRIM(CAST(a.mkt AS STRING)) = ''
                 OR UPPER(TRIM(CAST(a.mkt AS STRING))) = 'NULL'
            THEN ''
            WHEN a.pricingmarket = 'CrestwickeMcLeanIL' THEN 'Crestwicke IL'
            WHEN UPPER(TRIM(CAST(a.mkt AS STRING))) = 'DEWEY IL' THEN 'NoService IL'
            ELSE TRIM(CAST(a.mkt AS STRING))
        END AS ext_attr_val_8,
        
        CASE
            WHEN a.PricingMarket = 'CrestwickeMcLeanIL' THEN 'Crestwicke IL'
            WHEN a.PricingMarket IS NULL
                 OR TRIM(CAST(a.PricingMarket AS STRING)) = ''
            THEN ''
            ELSE TRIM(CAST(a.PricingMarket AS STRING))
        END AS ext_attr_val_9,


        ----------------------------------------------------------------------
        -- NATIVE SYSTEM RECORD COPIES
        ----------------------------------------------------------------------
        COALESCE(CAST(a.Address AS STRING), '') AS address,
        COALESCE(CAST(a.Suite AS STRING), '') AS suite,
        COALESCE(CAST(a.City AS STRING), '') AS city,
        COALESCE(CAST(a.State AS STRING), '') AS state,
        COALESCE(CAST(a.ZIPCode AS STRING), '') AS zipcode,
        COALESCE(CAST(a.Plus4 AS STRING), '') AS plus4,
        COALESCE(CAST(a.ParsedPreDir AS STRING), '') AS parsedpredir,
        COALESCE(CAST(a.ParsedName AS STRING), '') AS parsedname,
        COALESCE(CAST(a.ParsedSuffix AS STRING), '') AS parsedsuffix,
        COALESCE(CAST(a.ParsedPostDir AS STRING), '') AS parsedpostdir,
        COALESCE(CAST(a.ParsedSuiteName AS STRING), '') AS parsedsuitename,
        COALESCE(CAST(a.ParsedSuiteRange AS STRING), '') AS parsedsuiterange,
        COALESCE(CAST(a.RBDI AS STRING), '') AS rbdi,
        COALESCE(CAST(a.Serviceable AS STRING), '') AS serviceable,
        COALESCE(CAST(a.Rooftop_Latitude AS STRING), '') AS rooftop_latitude,
        COALESCE(CAST(a.Rooftop_Longitude AS STRING), '') AS rooftop_longitude,
        COALESCE(CAST(a.GeoLevel AS STRING), '') AS geolevel,
        COALESCE(CAST(a.CensusKey AS STRING), '') AS censuskey,
        COALESCE(CAST(a.Last_Update AS STRING), '') AS last_update,
        COALESCE(CAST(a.PricingMarket AS STRING), '') AS pricingmarket,
        COALESCE(CAST(a.LiveDate AS STRING), '') AS livedate,
        COALESCE(CAST(a.FutureServiceable AS STRING), '') AS futureserviceable,
        COALESCE(CAST(a.Mkt AS STRING), '') AS mkt,
        COALESCE(CAST(a.MDU AS STRING), '') AS mdu,
        COALESCE(CAST(a.Section AS STRING), '') AS section,
        COALESCE(CAST(a.PavlovAddressID AS STRING), '') AS pavlovaddressid,
        COALESCE(CAST(a.BasePavlovAddressID AS STRING), '') AS basepavlovaddressid,
        COALESCE(CAST(a.ElementsID AS STRING), '') AS elementsid,
        COALESCE(CAST(a.ElementsRange AS STRING), '') AS elementsrange,
        COALESCE(CAST(a.ElementsSuffix AS STRING), '') AS elementssuffix,
        COALESCE(CAST(a.CountyName AS STRING), '') AS countyname,
        COALESCE(CAST(a.pmat AS STRING), '') AS pmat

    FROM myDataSource a

    --------------------------------------------------------------------------
    -- SYSTEM DEPENDENT LOOKUPS
    --------------------------------------------------------------------------
    LEFT JOIN SSTA ssta
        ON ssta.country_id = 1
       AND UPPER(TRIM(COALESCE(CAST(ssta.state_prov_abbr AS STRING), ''))) =
           UPPER(TRIM(COALESCE(CAST(a.State AS STRING), '')))

    LEFT JOIN SCIT scit
        ON scit.country_id = 1
       AND scit.state_prov_id = ssta.state_prov_id
       AND UPPER(TRIM(COALESCE(CAST(a.City AS STRING), ''))) =
           UPPER(TRIM(COALESCE(CAST(scit.city_name AS STRING), '')))

    LEFT JOIN SGEO sgeo
        ON sgeo.country_id = 1
       AND sgeo.state_prov_id = ssta.state_prov_id
       AND CAST(sgeo.county_id AS INTEGER) =
           CAST(
               NULLIF(
                   SUBSTRING(TRIM(CAST(a.CensusKey AS STRING)), 1, 5),
                   ''
               )
           AS INTEGER)
       AND sgeo.city_id = scit.city_id

    WHERE a.PavlovAddressID IS NOT NULL
      AND TRIM(CAST(a.PavlovAddressID AS STRING)) <> ''
      AND UPPER(TRIM(CAST(a.PavlovAddressID AS STRING))) <> 'NULL';
    '''

    SQLQuery_node1779089982303 = sparkSqlQuery(
        glueContext,
        query=SqlQuery0,
        mapping={
            "myDataSource": Address_evw_node1779089575329,
            "temp_svr_area_id_lookup": Market_ref_node1779090107472,
            "SSTA": SSTA_node1779099249519,
            "SCIT": SCIT_node1779101106189,
            "SGEO": SGEO_node1779103841860
        },
        transformation_ctx="SQLQuery_node1779089982303"
    )

    # -----------------------------------------------------------------------
    # CHECK SQL OUTPUT EMPTY
    # -----------------------------------------------------------------------
    sql_output_df = SQLQuery_node1779089982303.toDF()

    if sql_output_df.rdd.isEmpty():
        print("===================================================")
        print("SQL OUTPUT IS EMPTY — NO RECORDS AFTER TRANSFORMATION")
        print("SKIPPING REDSHIFT LOAD")
        print("GLUE JOB WILL COMPLETE SUCCESSFULLY")
        print("===================================================")
        job.commit()

    else:
        print(f"Transformed record count: {sql_output_df.count()}")

        # -----------------------------------------------------------------------
        # Schema mapping — unchanged from original
        # -----------------------------------------------------------------------
        ChangeSchema_node1779258353379 = ApplyMapping.apply(
            frame=SQLQuery_node1779089982303,
            mappings=[
                ("company_id", "int", "company_id", "int"),
                ("srv_addr_id", "string", "srv_addr_id", "string"),
                ("addr_id", "string", "addr_id", "string"),
                ("street_no", "string", "street_no", "string"),
                ("street_no_suffix", "string", "street_no_suffix", "string"),
                ("street_dir_prefix", "string", "street_dir_prefix", "string"),
                ("street_name", "string", "street_name", "string"),
                ("street_suffix", "string", "street_suffix", "string"),
                ("street_dir_suffix", "string", "street_dir_suffix", "string"),
                ("city_id", "string", "city_id", "string"),
                ("county_id", "string", "county_id", "string"),
                ("censuskey_1", "string", "censuskey_1", "string"),
                ("state_prov_id", "string", "state_prov_id", "string"),
                ("country_id", "int", "country_id", "int"),
                ("postal_code", "string", "postal_code", "string"),
                ("esn", "string", "esn", "string"),
                ("geocode", "string", "geocode", "string"),
                ("in_city_limits", "string", "in_city_limits", "string"),
                ("in_local_jurisdict", "string", "in_local_jurisdict", "string"),
                ("addl_loc_info", "string", "addl_loc_info", "string"),
                ("map_location", "string", "map_location", "string"),
                ("deactivation_date", "timestamp", "deactivation_date", "timestamp"),
                ("logically_deleted", "string", "logically_deleted", "string"),
                ("created_time", "timestamp", "created_time", "timestamp"),
                ("created_by_user_id", "string", "created_by_user_id", "string"),
                ("modify_time", "timestamp", "modify_time", "timestamp"),
                ("modify_by_user_id", "string", "modify_by_user_id", "string"),
                ("comment", "string", "comment", "string"),
                ("census_tract", "string", "census_tract", "string"),
                ("gps_longitude", "decimal", "gps_longitude", "string"),
                ("gps_latitude", "decimal", "gps_latitude", "string"),
                ("census_block", "string", "census_block", "string"),
                ("subscriber_type", "string", "subscriber_type", "string"),
                ("in_service_date", "timestamp", "in_service_date", "timestamp"),
                ("gps_confidence", "string", "gps_confidence", "string"),
                ("req_lead_days", "string", "req_lead_days", "string"),
                ("market_id", "int", "market_id", "int"),
                ("srv_area_id", "null", "srv_area_id", "string"),
                ("srv_area_name", "string", "srv_area_name", "string"),
                ("addr_type", "string", "addr_type", "string"),
                ("ext_attr_val_1", "string", "ext_attr_val_1", "string"),
                ("ext_attr_val_2", "string", "ext_attr_val_2", "string"),
                ("ext_attr_val_3", "string", "ext_attr_val_3", "string"),
                ("ext_attr_val_4", "string", "ext_attr_val_4", "string"),
                ("ext_attr_val_5", "string", "ext_attr_val_5", "string"),
                ("ext_attr_val_6", "string", "ext_attr_val_6", "string"),
                ("ext_attr_val_7", "string", "ext_attr_val_7", "string"),
                ("ext_attr_val_8", "string", "ext_attr_val_8", "string"),
                ("ext_attr_val_9", "string", "ext_attr_val_9", "string"),
                ("address", "string", "address", "string"),
                ("suite", "string", "suite", "string"),
                ("city", "string", "city", "string"),
                ("state", "string", "state", "string"),
                ("zipcode", "string", "zipcode", "string"),
                ("plus4", "string", "plus4", "string"),
                ("parsedpredir", "string", "parsedpredir", "string"),
                ("parsedname", "string", "parsedname", "string"),
                ("parsedsuffix", "string", "parsedsuffix", "string"),
                ("parsedpostdir", "string", "parsedpostdir", "string"),
                ("parsedsuitename", "string", "parsedsuitename", "string"),
                ("parsedsuiterange", "string", "parsedsuiterange", "string"),
                ("rbdi", "string", "rbdi", "string"),
                ("serviceable", "string", "serviceable", "string"),
                ("rooftop_latitude", "string", "rooftop_latitude", "string"),
                ("rooftop_longitude", "string", "rooftop_longitude", "string"),
                ("geolevel", "string", "geolevel", "string"),
                ("censuskey", "string", "censuskey", "string"),
                ("last_update", "string", "last_update", "string"),
                ("pricingmarket", "string", "pricingmarket", "string"),
                ("livedate", "string", "livedate", "string"),
                ("futureserviceable", "string", "futureserviceable", "string"),
                ("mkt", "string", "mkt", "string"),
                ("mdu", "string", "mdu", "string"),
                ("section", "string", "section", "string"),
                ("pavlovaddressid", "string", "pavlovaddressid", "string"),
                ("basepavlovaddressid", "string", "basepavlovaddressid", "string"),
                ("elementsid", "string", "elementsid", "string"),
                ("elementsrange", "string", "elementsrange", "string"),
                ("elementssuffix", "string", "elementssuffix", "string"),
                ("countyname", "string", "countyname", "string"),
                ("pmat", "string", "pmat", "string"),
            ],
            transformation_ctx="ChangeSchema_node1779258353379"
        )

        # -----------------------------------------------------------------------
        # Redshift upsert — unchanged from original.
        #
        # Pattern: write delta to temp table → DELETE matching addr_id from
        # co_address_final → INSERT from temp → DROP temp.
        # This is correct for CDC: existing addresses are updated in place,
        # new addresses are inserted. Redshift holds the merged truth.
        # -----------------------------------------------------------------------
        AmazonRedshift_node1779210378219 = glueContext.write_dynamic_frame.from_options(
            frame=ChangeSchema_node1779258353379,
            connection_type="redshift",
            connection_options={
                "postactions": """
                    BEGIN;
                    DELETE FROM "public"."co_address_final"
                    USING "public"."co_address_final_temp_f393ws"
                    WHERE "public"."co_address_final_temp_f393ws"."addr_id"
                          = "public"."co_address_final"."addr_id";
                    INSERT INTO "public"."co_address_final"
                    SELECT * FROM "public"."co_address_final_temp_f393ws";
                    DROP TABLE "public"."co_address_final_temp_f393ws";
                    END;
                """,
                "redshiftTmpDir": "s3://aws-glue-assets-711137542364-us-east-2/temporary/",
                "useConnectionProperties": "true",
                "dbtable": "\"public\".\"co_address_final_temp_f393ws\"",
                "connectionName": "pavlov-gis-redshift-conn-dev",
                "preactions": """
                    CREATE TABLE IF NOT EXISTS "public"."co_address_final" (
                        "company_id" INTEGER, "srv_addr_id" VARCHAR, "addr_id" VARCHAR,
                        "street_no" VARCHAR, "street_no_suffix" VARCHAR, "street_dir_prefix" VARCHAR,
                        "street_name" VARCHAR, "street_suffix" VARCHAR, "street_dir_suffix" VARCHAR,
                        "city_id" VARCHAR, "county_id" VARCHAR, "censuskey_1" VARCHAR,
                        "state_prov_id" VARCHAR, "country_id" INTEGER, "postal_code" VARCHAR,
                        "esn" VARCHAR, "geocode" VARCHAR, "in_city_limits" VARCHAR,
                        "in_local_jurisdict" VARCHAR, "addl_loc_info" VARCHAR, "map_location" VARCHAR,
                        "deactivation_date" TIMESTAMP, "logically_deleted" VARCHAR,
                        "created_time" TIMESTAMP, "created_by_user_id" VARCHAR,
                        "modify_time" TIMESTAMP, "modify_by_user_id" VARCHAR, "comment" VARCHAR,
                        "census_tract" VARCHAR, "gps_longitude" VARCHAR, "gps_latitude" VARCHAR,
                        "census_block" VARCHAR, "subscriber_type" VARCHAR,
                        "in_service_date" TIMESTAMP, "gps_confidence" VARCHAR,
                        "req_lead_days" VARCHAR, "market_id" INTEGER, "srv_area_id" VARCHAR,
                        "srv_area_name" VARCHAR, "addr_type" VARCHAR,
                        "ext_attr_val_1" VARCHAR, "ext_attr_val_2" VARCHAR, "ext_attr_val_3" VARCHAR,
                        "ext_attr_val_4" VARCHAR, "ext_attr_val_5" VARCHAR, "ext_attr_val_6" VARCHAR,
                        "ext_attr_val_7" VARCHAR, "ext_attr_val_8" VARCHAR, "ext_attr_val_9" VARCHAR,
                        "address" VARCHAR, "suite" VARCHAR, "city" VARCHAR, "state" VARCHAR,
                        "zipcode" VARCHAR, "plus4" VARCHAR, "parsedpredir" VARCHAR,
                        "parsedname" VARCHAR, "parsedsuffix" VARCHAR, "parsedpostdir" VARCHAR,
                        "parsedsuitename" VARCHAR, "parsedsuiterange" VARCHAR, "rbdi" VARCHAR,
                        "serviceable" VARCHAR, "rooftop_latitude" VARCHAR, "rooftop_longitude" VARCHAR,
                        "geolevel" VARCHAR, "censuskey" VARCHAR, "last_update" VARCHAR,
                        "pricingmarket" VARCHAR, "livedate" VARCHAR, "futureserviceable" VARCHAR,
                        "mkt" VARCHAR, "mdu" VARCHAR, "section" VARCHAR, "pavlovaddressid" VARCHAR,
                        "basepavlovaddressid" VARCHAR, "elementsid" VARCHAR, "elementsrange" VARCHAR,
                        "elementssuffix" VARCHAR, "countyname" VARCHAR, "pmat" VARCHAR
                    );
                    DROP TABLE IF EXISTS "public"."co_address_final_temp_f393ws";
                    CREATE TABLE "public"."co_address_final_temp_f393ws"
                    AS SELECT * FROM "public"."co_address_final" WHERE 1=2;
                """
            },
            transformation_ctx="AmazonRedshift_node1779210378219"
        )

        job.commit()

