{{ config(materialized='view') }}

select * from {{ staged_parquet('stg_marketing_campaigns') }}
