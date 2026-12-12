with latest as (
    {{ latest_version('receita_cnpj__companies', "bronze.payload ->> 'cnpj_basico'") }}
)

select
    latest.payload ->> 'cnpj_basico' as cnpj_root,
    {{ without_person_id("latest.payload ->> 'razao_social'") }} as legal_name,
    latest.payload ->> 'natureza_juridica' as legal_nature_code,
    latest.payload ->> 'porte' as size_code,
    {{ brazilian_number("latest.payload ->> 'capital_social'") }} as share_capital,
    {{ without_person_id("latest.payload ->> 'ente_federativo_responsavel'") }}
        as responsible_federal_entity,
    latest.partition_key,
    latest.run_id,
    latest.loaded_at
from latest
