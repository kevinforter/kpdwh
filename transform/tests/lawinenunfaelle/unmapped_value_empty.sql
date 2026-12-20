-- Warnt, wenn ein Quellcode (Aktivität, Auslöser, Lawinenart) im Seed value_map fehlt.
select * from {{ ref('meta_lawinenunfaelle__unmapped_value') }}
