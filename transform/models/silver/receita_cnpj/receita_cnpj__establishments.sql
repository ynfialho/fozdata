{{ config(
    materialized=silver_materialization(), location=silver_location()
) }}

with latest as (
    {{ latest_version(
        'receita_cnpj__establishments',
        payload_text('cnpj_basico', 'bronze')
        ~ ', ' ~ payload_text('cnpj_ordem', 'bronze')
        ~ ', ' ~ payload_text('cnpj_dv', 'bronze')
    ) }}
)

select
    {{ cnpj(
        payload_text('cnpj_basico', 'latest')
        ~ ' || ' ~ payload_text('cnpj_ordem', 'latest')
        ~ ' || ' ~ payload_text('cnpj_dv', 'latest')
    ) }} as cnpj,
    {{ payload_text('cnpj_basico', 'latest') }} as cnpj_root,
    {{ payload_text('identificador_matriz_filial', 'latest') }} = '1'
        as is_headquarters,
    {{ without_person_id(payload_text('nome_fantasia', 'latest')) }} as trade_name,
    {{ payload_text('situacao_cadastral', 'latest') }} as registration_status_code,
    {{ compact_date(payload_text('data_situacao_cadastral', 'latest')) }}
        as registration_status_date,
    {{ compact_date(payload_text('data_inicio_atividade', 'latest')) }}
        as activity_started_at,
    {{ payload_text('cnae_fiscal_principal', 'latest') }} as main_cnae,
    {{ payload_text('cep', 'latest') }} as cep,
    {{ payload_text('uf', 'latest') }} as uf,
    {{ payload_text('municipio', 'latest') }} as receita_municipality_code,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
