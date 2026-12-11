{{ config(materialized='view') }}

select * from {{ staged_parquet('stg_order_items') }}
