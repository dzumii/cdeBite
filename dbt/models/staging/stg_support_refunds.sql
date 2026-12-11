{{ config(materialized='view') }}

select * from {{ staged_parquet('stg_support_refunds') }}
