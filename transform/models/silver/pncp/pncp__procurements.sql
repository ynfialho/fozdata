{{ config(
    materialized=silver_materialization(), location=silver_location()
) }}

with latest as (
    {{ latest_version(
        'pncp__procurements',
        payload_text('numeroControlePNCP', 'bronze'),
        local_timestamp(payload_text('dataAtualizacaoGlobal', 'bronze'))
    ) }}
)

select
    {{ payload_text('numeroControlePNCP', 'latest') }} as procurement_id,
    {{ cnpj(payload_text(['orgaoEntidade', 'cnpj'], 'latest')) }} as buyer_cnpj,
    {{ without_person_id(payload_text(['orgaoEntidade', 'razaoSocial'], 'latest')) }}
        as buyer_name,
    {{ without_valid_person_id(
        payload_text(['unidadeOrgao', 'codigoUnidade'], 'latest')
    ) }}
        as buyer_unit_code,
    {{ without_person_id(payload_text(['unidadeOrgao', 'nomeUnidade'], 'latest')) }}
        as buyer_unit_name,
    {{ payload_text(['unidadeOrgao', 'ufSigla'], 'latest') }} as uf,
    {{ payload_text(['unidadeOrgao', 'codigoIbge'], 'latest') }} as municipality_ibge,
    {{ silver_integer(payload_text('anoCompra', 'latest')) }} as procurement_year,
    {{ silver_integer(
        payload_text('sequencialCompra', 'latest')
    ) }} as procurement_sequence,
    {{ without_valid_person_id(payload_text('numeroCompra', 'latest')) }}
        as procurement_number,
    {{ without_valid_person_id(payload_text('processo', 'latest')) }} as process_number,
    {{ silver_integer(payload_text('modalidadeId', 'latest')) }} as modality_id,
    {{ payload_text('modalidadeNome', 'latest') }} as modality_name,
    {{ silver_integer(payload_text('situacaoCompraId', 'latest')) }} as status_id,
    {{ payload_text('situacaoCompraNome', 'latest') }} as status_name,
    {{ payload_text('modoDisputaNome', 'latest') }} as dispute_mode_name,
    {{ without_person_id(payload_text(['amparoLegal', 'nome'], 'latest')) }}
        as legal_basis,
    {{ without_person_id(
        payload_text('objetoCompra', 'latest')
    ) }} as object_description,
    ({{ payload_text('srp', 'latest') }})::boolean as is_price_registration,
    {{ payload_number('valorTotalEstimado', 'latest') }} as estimated_value,
    {{ payload_number('valorTotalHomologado', 'latest') }} as awarded_value,
    {{ local_timestamp(payload_text('dataPublicacaoPncp', 'latest')) }} as published_at,
    {{ local_timestamp(payload_text('dataAberturaProposta', 'latest')) }}
        as proposals_open_at,
    {{ local_timestamp(payload_text('dataEncerramentoProposta', 'latest')) }}
        as proposals_close_at,
    {{ local_timestamp(payload_text('dataAtualizacaoGlobal', 'latest')) }}
        as source_updated_at,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
