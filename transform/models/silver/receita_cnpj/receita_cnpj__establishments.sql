with latest as (
    {{ latest_version(
        'receita_cnpj__establishments',
        "bronze.payload ->> 'cnpj_basico', "
        ~ "bronze.payload ->> 'cnpj_ordem', "
        ~ "bronze.payload ->> 'cnpj_dv'"
    ) }}
)

select
    {{ cnpj(
        "(latest.payload ->> 'cnpj_basico') "
        ~ "|| (latest.payload ->> 'cnpj_ordem') "
        ~ "|| (latest.payload ->> 'cnpj_dv')"
    ) }} as cnpj,
    latest.payload ->> 'cnpj_basico' as cnpj_root,
    latest.payload ->> 'identificador_matriz_filial' = '1' as is_headquarters,
    {{ without_person_id("latest.payload ->> 'nome_fantasia'") }} as trade_name,
    latest.payload ->> 'situacao_cadastral' as registration_status_code,
    {{ compact_date("latest.payload ->> 'data_situacao_cadastral'") }}
        as registration_status_date,
    {{ compact_date("latest.payload ->> 'data_inicio_atividade'") }}
        as activity_started_at,
    latest.payload ->> 'cnae_fiscal_principal' as main_cnae,
    latest.payload ->> 'cep' as cep,
    latest.payload ->> 'uf' as uf,
    latest.payload ->> 'municipio' as receita_municipality_code,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
