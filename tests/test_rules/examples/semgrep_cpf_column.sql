select
    supplier_cnpj,
    supplier_cpf, -- expect
    "cpfCnpj", -- expect
    numeroCpf -- expect
from silver.pncp__awards
