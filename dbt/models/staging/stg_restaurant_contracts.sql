{{ config(materialized='view') }}

select * from {{ staged_parquet('stg_restaurant_contracts') }}
