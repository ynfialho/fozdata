with latest as (
    {{ latest_version(
        'pncp__procurements',
        "bronze.payload ->> 'numeroControlePNCP'",
        local_timestamp("bronze.payload ->> 'dataAtualizacaoGlobal'")
    ) }}
)

select
    latest.payload ->> 'numeroControlePNCP' as procurement_id,
    {{ cnpj("latest.payload #>> '{orgaoEntidade,cnpj}'") }} as buyer_cnpj,
    {{ without_person_id("latest.payload #>> '{orgaoEntidade,razaoSocial}'") }}
        as buyer_name,
    {{ without_valid_person_id("latest.payload #>> '{unidadeOrgao,codigoUnidade}'") }}
        as buyer_unit_code,
    {{ without_person_id("latest.payload #>> '{unidadeOrgao,nomeUnidade}'") }}
        as buyer_unit_name,
    latest.payload #>> '{unidadeOrgao,ufSigla}' as uf,
    latest.payload #>> '{unidadeOrgao,codigoIbge}' as municipality_ibge,
    (latest.payload ->> 'anoCompra')::integer as procurement_year,
    (latest.payload ->> 'sequencialCompra')::integer as procurement_sequence,
    {{ without_valid_person_id("latest.payload ->> 'numeroCompra'") }}
        as procurement_number,
    {{ without_valid_person_id("latest.payload ->> 'processo'") }} as process_number,
    (latest.payload ->> 'modalidadeId')::integer as modality_id,
    latest.payload ->> 'modalidadeNome' as modality_name,
    (latest.payload ->> 'situacaoCompraId')::integer as status_id,
    latest.payload ->> 'situacaoCompraNome' as status_name,
    latest.payload ->> 'modoDisputaNome' as dispute_mode_name,
    {{ without_person_id("latest.payload #>> '{amparoLegal,nome}'") }}
        as legal_basis,
    {{ without_person_id("latest.payload ->> 'objetoCompra'") }} as object_description,
    (latest.payload ->> 'srp')::boolean as is_price_registration,
    (latest.payload ->> 'valorTotalEstimado')::numeric as estimated_value,
    (latest.payload ->> 'valorTotalHomologado')::numeric as awarded_value,
    {{ local_timestamp("latest.payload ->> 'dataPublicacaoPncp'") }} as published_at,
    {{ local_timestamp("latest.payload ->> 'dataAberturaProposta'") }}
        as proposals_open_at,
    {{ local_timestamp("latest.payload ->> 'dataEncerramentoProposta'") }}
        as proposals_close_at,
    {{ local_timestamp("latest.payload ->> 'dataAtualizacaoGlobal'") }}
        as source_updated_at,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
