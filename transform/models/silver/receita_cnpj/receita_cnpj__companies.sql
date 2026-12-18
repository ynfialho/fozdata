{{ config(
    materialized=silver_materialization(), location=silver_location()
) }}

with latest as (
    {{ latest_version(
        'receita_cnpj__companies', payload_text('cnpj_basico', 'bronze')
    ) }}
)

select
    {{ payload_text('cnpj_basico', 'latest') }} as cnpj_root,
    {{ without_person_id(payload_text('razao_social', 'latest')) }} as legal_name,
    {{ payload_text('natureza_juridica', 'latest') }} as legal_nature_code,
    {{ payload_text('porte', 'latest') }} as size_code,
    {{ brazilian_number(payload_text('capital_social', 'latest')) }} as share_capital,
    {{ without_person_id(payload_text('ente_federativo_responsavel', 'latest')) }}
        as responsible_federal_entity,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
