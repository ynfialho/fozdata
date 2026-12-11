"""Violates cpf-identifier with camelCase names, as upstream APIs send them."""

nrCpf = "00000000000"  # expect
payload = {"cpfCnpj": nrCpf}  # expect
numeroCpf = payload["numeroCpf"]  # expect
receipt = "not a cpf column"
cnpj = "00000000000191"
