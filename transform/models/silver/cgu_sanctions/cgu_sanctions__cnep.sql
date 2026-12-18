{{ config(
    materialized=silver_materialization(), location=silver_location()
) }}

with latest as (
    {{ latest_version(
        'cgu_sanctions__cnep', payload_text('id', 'bronze')
    ) }}
)

select
    'cnep:' || ({{ payload_text('id', 'latest') }}) as sanction_id,
    {{ payload_text('id', 'latest') }} as source_record_id,
    'CNEP' as sanction_list,
    {{ cnpj(payload_text(['sancionado', 'codigoFormatado'], 'latest')) }}
        as supplier_cnpj,
    {{ without_person_id(payload_text(['sancionado', 'nome'], 'latest')) }}
        as supplier_name,
    {{ payload_text(['tipoSancao', 'descricaoResumida'], 'latest') }}
        as sanction_type,
    {{ without_person_id(
        payload_text(['tipoSancao', 'descricaoPortal'], 'latest')
    ) }} as sanction_description,
    {{ without_person_id(
        payload_text(['orgaoSancionador', 'nome'], 'latest')
    ) }} as sanctioning_body,
    {{ payload_text(['orgaoSancionador', 'siglaUf'], 'latest') }} as sanctioning_uf,
    {{ without_valid_person_id(payload_text('numeroProcesso', 'latest')) }}
        as process_number,
    {{ day_month_year(payload_text('dataInicioSancao', 'latest')) }} as starts_at,
    {{ day_month_year(payload_text('dataFimSancao', 'latest')) }} as ends_at,
    {{ day_month_year(payload_text('dataPublicacaoSancao', 'latest')) }}
        as published_at,
    {{ brazilian_number(payload_text('valorMulta', 'latest')) }} as fine_value,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
