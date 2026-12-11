"""Violates cpf-identifier: no identifier, column or key named cpf."""

supplier_cpf = "00000000000"  # expect
row = {"cpf": supplier_cpf}  # expect
SUPPLIER_CPF = 1  # expect
