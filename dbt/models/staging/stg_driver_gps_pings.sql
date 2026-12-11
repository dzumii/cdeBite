{{ config(materialized='view') }}

select * from {{ staged_parquet('stg_driver_gps_pings') }}
