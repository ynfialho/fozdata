with latest as (
    {{ latest_version('cgu_sanctions__cnep', "bronze.payload ->> 'id'") }}
)

select
    'cnep:' || (latest.payload ->> 'id') as sanction_id,
    latest.payload ->> 'id' as source_record_id,
    'CNEP' as sanction_list,
    {{ cnpj("latest.payload #>> '{sancionado,codigoFormatado}'") }}
        as supplier_cnpj,
    {{ without_person_id("latest.payload #>> '{sancionado,nome}'") }}
        as supplier_name,
    latest.payload #>> '{tipoSancao,descricaoResumida}' as sanction_type,
    {{ without_person_id("latest.payload #>> '{tipoSancao,descricaoPortal}'") }}
        as sanction_description,
    {{ without_person_id("latest.payload #>> '{orgaoSancionador,nome}'") }}
        as sanctioning_body,
    latest.payload #>> '{orgaoSancionador,siglaUf}' as sanctioning_uf,
    {{ without_valid_person_id("latest.payload ->> 'numeroProcesso'") }}
        as process_number,
    {{ day_month_year("latest.payload ->> 'dataInicioSancao'") }} as starts_at,
    {{ day_month_year("latest.payload ->> 'dataFimSancao'") }} as ends_at,
    {{ day_month_year("latest.payload ->> 'dataPublicacaoSancao'") }}
        as published_at,
    {{ brazilian_number("latest.payload ->> 'valorMulta'") }} as fine_value,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
